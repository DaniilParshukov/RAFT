"""Машина состояний поверх Raft: хэш-таблица ключ-значение."""
from typing import Any


def make_put_command(key: str, value: Any) -> dict:
    """Команда записи в том виде, в каком она лежит в raft-логе."""
    return {"key": key, "value": value}


def is_put_command(command: Any) -> bool:
    return isinstance(command, dict) and isinstance(command.get("key"), str) and "value" in command


class KeyValueStore:
    """Применяет закоммиченные команды {"key": str, "value": JSON} строго в порядке лога.

    value = null - обычное значение: GET отсутствующего ключа тоже отдаёт null.
    """

    def __init__(self) -> None:
        self._data: dict[str, Any] = {}

    def __len__(self) -> int:
        return len(self._data)

    def apply(self, command: Any) -> None:
        if not is_put_command(command):
            raise ValueError(f"not a key-value command: {command!r}")
        self._data[command["key"]] = command["value"]

    def get(self, key: str) -> Any:
        return self._data.get(key)

    def snapshot(self) -> dict[str, Any]:
        return dict(self._data)
