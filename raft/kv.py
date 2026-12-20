"""Машина состояний поверх Raft: хэш-таблица ключ-значение, CAS и аренды (распределённые блокировки).

Команды в raft-логе:
- {"key", "value"} — безусловная запись (формат пункта 3, без поля "op");
- {"op": "cas", "key", "expected", "new"} — сравнение с заменой;
- {"op": "lock", "key", "owner_id", "ttl"} — захват или продление аренды;
- {"op": "release", "key", "owner_id", "gen"} — освобождение аренды поколения gen;
- {"op": "expire", "key", "gen"} — истечение аренды поколения gen (дописывает лидер).

apply() возвращает результат: {"ok": True} или {"error": <код>}. Решение зависит только
от предыдущих команд лога, поэтому на всех нодах результат одинаковый.

Пространства имён KV и аренд независимы: аренда "x" не связана с ключом "x".

Время. Истечение аренды не вычисляется из часов при применении (на разных нодах оно было бы
разным), а приходит в лог отдельной командой expire. Каждая нода лишь запоминает локальный
дедлайн аренды: свои монотонные часы в момент применения + ttl. Применение происходит не раньше,
чем клиент отправил запрос, поэтому дедлайн любой ноды не раньше дедлайна клиента
(время отправки + ttl). Новый лидер судит об истечении по своим дедлайнам и не отдаст аренду
раньше срока, а освобождение может лишь задержаться.
"""
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

# Коды отказов, которые возвращает apply()
NOT_FOUND = "not_found"
MISMATCH = "mismatch"
LEASE_HELD = "lease_held"
OWNER_RETIRED = "owner_retired"
LEASE_CHANGED = "lease_changed"


def make_put_command(key: str, value: Any) -> dict:
    """Команда записи в том виде, в каком она лежит в raft-логе."""
    return {"key": key, "value": value}


def make_cas_command(key: str, expected: Any, new: Any) -> dict:
    return {"op": "cas", "key": key, "expected": expected, "new": new}


def make_lock_command(key: str, owner_id: str, ttl: float) -> dict:
    return {"op": "lock", "key": key, "owner_id": owner_id, "ttl": ttl}


def make_release_command(key: str, owner_id: str, gen: Optional[int]) -> dict:
    return {"op": "release", "key": key, "owner_id": owner_id, "gen": gen}


def make_expire_command(key: str, gen: int) -> dict:
    return {"op": "expire", "key": key, "gen": gen}


def is_put_command(command: Any) -> bool:
    return (isinstance(command, dict) and "op" not in command
            and isinstance(command.get("key"), str) and "value" in command)


def json_equal(a: Any, b: Any) -> bool:
    """Равенство JSON-значений: порядок полей объекта не важен, порядок элементов массива важен,
    логические значения отличаются от чисел (в Python True == 1, здесь - нет)."""
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(json_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(json_equal(a[k], b[k]) for k in a)
    return type(a) is type(b) and a == b  # строки и null


@dataclass
class Lease:
    owner_id: str
    gen: int          # поколение: меняется при каждом захвате и продлении (версия ресурса)
    ttl: float
    deadline: float   # локальные монотонные часы этой ноды; в решениях apply() не участвует


_OK = {"ok": True}


class KeyValueStore:
    """Применяет закоммиченные команды строго в порядке лога.

    value = null - обычное значение: он хранится и отличается от отсутствия ключа.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._data: dict[str, Any] = {}
        self._leases: dict[str, Lease] = {}
        # Владельцы, чья аренда ключа истекла или освобождена: их токен больше не принимается
        self._retired: dict[str, set[str]] = {}
        self._gen = 0
        self._clock = clock

    def __len__(self) -> int:
        return len(self._data)

    # ---------- Применение команд ----------

    def apply(self, command: Any) -> dict:
        if is_put_command(command):
            self._data[command["key"]] = command["value"]
            return _OK
        op = command.get("op") if isinstance(command, dict) else None
        handler = self._handlers.get(op)
        if handler is None or not isinstance(command.get("key"), str):
            raise ValueError(f"not a key-value command: {command!r}")
        return handler(self, command)

    def _apply_cas(self, c: dict) -> dict:
        key = c["key"]
        if key not in self._data:
            return {"error": NOT_FOUND}  # отсутствующий ключ CAS не создаёт
        if not json_equal(self._data[key], c["expected"]):
            return {"error": MISMATCH}
        self._data[key] = c["new"]
        return _OK

    def _apply_lock(self, c: dict) -> dict:
        key, owner = c["key"], c["owner_id"]
        if owner in self._retired.get(key, ()):
            return {"error": OWNER_RETIRED}
        lease = self._leases.get(key)
        if lease is not None and lease.owner_id != owner:
            return {"error": LEASE_HELD}
        # Свободный ключ захватывается, своя действующая аренда продлевается на новый ttl
        self._gen += 1
        self._leases[key] = Lease(owner, self._gen, c["ttl"], self._clock() + c["ttl"])
        return _OK

    def _apply_release(self, c: dict) -> dict:
        key = c["key"]
        lease = self._leases.get(key)
        if lease is None or lease.owner_id != c["owner_id"]:
            return {"error": OWNER_RETIRED}
        if lease.gen != c["gen"]:
            # Между решением лидера и применением аренду продлили - это уже другая версия
            return {"error": LEASE_CHANGED}
        self._retire(key, lease)
        return _OK

    def _apply_expire(self, c: dict) -> dict:
        lease = self._leases.get(c["key"])
        if lease is not None and lease.gen == c["gen"]:
            self._retire(c["key"], lease)
        return _OK  # аренду уже продлили или освободили - истекать нечему

    def _retire(self, key: str, lease: Lease) -> None:
        del self._leases[key]
        self._retired.setdefault(key, set()).add(lease.owner_id)

    _handlers = {
        "cas": _apply_cas,
        "lock": _apply_lock,
        "release": _apply_release,
        "expire": _apply_expire,
    }

    # ---------- Чтение ----------

    def get(self, key: str) -> Any:
        return self._data.get(key)

    def lookup(self, key: str) -> tuple[bool, Any]:
        """(есть ли ключ, значение): сохранённый null отличается от отсутствия ключа."""
        return key in self._data, self._data.get(key)

    def snapshot(self) -> dict[str, Any]:
        return dict(self._data)

    def lease_gen(self, key: str, owner_id: str) -> Optional[int]:
        """Поколение действующей (в логе) аренды этого владельца или None."""
        lease = self._leases.get(key)
        return lease.gen if lease is not None and lease.owner_id == owner_id else None

    def expired_lease_gen(self, key: str) -> Optional[int]:
        """Поколение аренды, истёкшей по локальным часам, но ещё не снятой командой expire."""
        lease = self._leases.get(key)
        if lease is not None and lease.deadline <= self._clock():
            return lease.gen
        return None

    def leases_view(self) -> dict:
        now = self._clock()
        return {
            key: {"owner_id": l.owner_id, "gen": l.gen, "ttl": l.ttl,
                  "remaining": round(l.deadline - now, 3)}
            for key, l in self._leases.items()
        }
