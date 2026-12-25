"""Клиентский REST API ноды по контракту openapi_lock.json: KV, CAS и аренды поверх Raft.

- POST /query {"key", "value"} — безусловная запись.
- GET /query?key=... — чтение (ReadIndex на лидере); отсутствующий ключ -> 404 not_found.
- POST /cas {"key", "expected", "new"} — сравнение с заменой; 404 not_found, 412 mismatch.
- POST /lock {"key", "owner_id", "ttl"} — захват свободной аренды или продление своей;
  412 lease_held / owner_retired.
- POST /release {"key", "owner_id"} — освобождение своей аренды; 412 owner_retired / lease_changed.
- GET /log — пользовательские записи (POST /query) из raft-лога этой ноды, без no-op.
- GET /status, GET /health, GET /debug/log, GET /debug/leases — служебное.

200 на POST означает, что операция закоммичена и применена: {"leader_log_index": N}.
Общие ошибки: 422 — валидация (формат FastAPI); 409 entry_lost — запись затёрта сменой
лидера, операция не выполнена; 503 leader_unknown — запрос не принят (лидер неизвестен,
недоступен для чтения или сменился по дороге), 503 leader_not_ready — новый лидер ещё не
применил записи прошлых термов, 503 apply_timeout — исход неизвестен.

Запрос можно слать на любую ноду: фолловер пересылает его лидеру на RPC-порт (тот же путь
с префиксом FORWARD_PREFIX) и отдаёт ответ лидера как есть.
"""
import ipaddress
import json
import math
from typing import Any, Callable, Optional

from aiohttp import web
from yarl import URL

from . import kv
from .node import NotLeaderError

# FORWARD_PREFIX = "/raft/client"  # пересылка лидеру не используется: отвечаем 307
MAX_TTL = 86400.0

# Отказы машины состояний -> HTTP-статус
_RESULT_STATUS = {
    kv.NOT_FOUND: 404,
    kv.MISMATCH: 412,
    kv.LEASE_HELD: 412,
    kv.OWNER_RETIRED: 412,
    kv.LEASE_CHANGED: 412,
}


def build_client_app(node) -> web.Application:
    app = web.Application()
    _add_command_routes(app, node)

    async def status(request: web.Request) -> web.Response:
        return web.json_response(node.status())

    async def health(request: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def get_log(request: web.Request) -> web.Response:
        return web.json_response([
            {"key": c["key"], "value": c["value"]}
            for c in node.user_commands() if kv.is_put_command(c)
        ])

    async def debug_log(request: web.Request) -> web.Response:
        return web.json_response(node.log_view())

    async def debug_leases(request: web.Request) -> web.Response:
        return web.json_response(node.state_machine.leases_view())

    app.router.add_get("/log", get_log)
    app.router.add_get("/status", status)
    app.router.add_get("/health", health)
    app.router.add_get("/debug/log", debug_log)
    app.router.add_get("/debug/leases", debug_leases)
    return app


# Пересылка лидеру не используется (отвечаем 307). Маршруты на RPC-порту лидера, куда фолловер
# пересылал запросы; дальше они не пересылались - без циклов.
# def add_forwarded_routes(app: web.Application, node) -> None:
#     """Маршруты для запросов, пересланных фолловером. Дальше не пересылаются - без циклов."""
#     _add_command_routes(app, node, prefix=FORWARD_PREFIX, forward=False)


def _add_command_routes(app: web.Application, node, prefix: str = "") -> None:
    h = _Handlers(node)
    app.router.add_get(f"{prefix}/query", h.get_query)
    app.router.add_post(f"{prefix}/query", h.post_query)
    app.router.add_post(f"{prefix}/cas", h.cas)
    app.router.add_post(f"{prefix}/lock", h.lock)
    app.router.add_post(f"{prefix}/release", h.release)


def leader_location(config, leader_id: Optional[str], request: web.Request) -> Optional[str]:
    """URL того же запроса (путь и query) на клиентском API лидера, None - адрес неизвестен.

    Адрес API лидера: явный из config.peer_api_urls, иначе хост из PEERS и порт + 1000 (как
    API_PORT по умолчанию). Если в PEERS loopback (все ноды на одной машине), берём хост,
    по которому клиент пришёл к нам: 127.0.0.1 в Location увёл бы удалённого клиента к себе.
    """
    if leader_id is None:
        return None
    explicit = getattr(config, "peer_api_urls", {}).get(leader_id)
    if explicit is not None:
        base = URL(explicit)
    else:
        rpc_url = config.peers.get(leader_id)
        if rpc_url is None:
            return None
        rpc = URL(rpc_url)
        if rpc.port is None:
            return None
        base = rpc.with_port(rpc.port + 1000)
        if _is_loopback(rpc.host) and request.url.host and not _is_loopback(request.url.host):
            base = base.with_host(request.url.host)
    # Путь и query переносим как пришли, без перекодирования
    return f"{base.origin()}{request.raw_path}"


def _is_loopback(host: Optional[str]) -> bool:
    if host is None:
        return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class _Handlers:
    def __init__(self, node):
        self.node = node

    @property
    def timeout(self) -> float:
        return self.node.config.commit_timeout

    # ---------- KV ----------

    async def get_query(self, request: web.Request) -> web.Response:
        key = request.query.get("key")
        if key is None:
            return _validation_error(["query", "key"], "missing", "Field required", None)
        if key == "":
            return _validation_error(["query", "key"], "string_too_short",
                                     "String should have at least 1 character", key,
                                     ctx={"min_length": 1})
        try:
            await self.node.read_barrier(self.timeout)
        except NotLeaderError as e:
            return await self._not_leader(e, request)
        except TimeoutError:
            # Не смогли подтвердить лидерство у большинства - лидер нам по факту неизвестен
            return _error(503, "leader_unknown")
        found, value = self.node.state_machine.lookup(key)
        if not found:
            return _error(404, kv.NOT_FOUND)
        return web.json_response({"key": key, "value": value})

    async def post_query(self, request: web.Request) -> web.Response:
        body, error = await _read_body(request, PUT_FIELDS)
        if error is not None:
            return error
        return await self._submit(request, body, [kv.make_put_command(body["key"], body["value"])])

    async def cas(self, request: web.Request) -> web.Response:
        body, error = await _read_body(request, CAS_FIELDS)
        if error is not None:
            return error
        command = kv.make_cas_command(body["key"], body["expected"], body["new"])
        return await self._submit(request, body, [command])

    # ---------- Аренды ----------

    async def lock(self, request: web.Request) -> web.Response:
        return await self._lease_command(request, LOCK_FIELDS, lambda store, b: kv.make_lock_command(
            b["key"], b["owner_id"], float(b["ttl"])))

    async def release(self, request: web.Request) -> web.Response:
        # gen - версия аренды, которую видит лидер: освобождение не сработает, если её успели продлить
        return await self._lease_command(request, RELEASE_FIELDS, lambda store, b: kv.make_release_command(
            b["key"], b["owner_id"], store.lease_gen(b["key"], b["owner_id"])))

    async def _lease_command(self, request: web.Request, fields: dict,
                             make_command: Callable[[Any, dict], dict]) -> web.Response:
        body, error = await _read_body(request, fields)
        if error is not None:
            return error
        try:
            # Об истечении аренд лидер судит по своей машине состояний - она должна быть актуальна
            await self.node.wait_leader_ready(self.timeout)
        except NotLeaderError as e:
            return await self._not_leader(e, request)
        except TimeoutError:
            return _error(503, "leader_not_ready")

        store = self.node.state_machine
        commands = []
        expired_gen = store.expired_lease_gen(body["key"])
        if expired_gen is not None:
            # Аренда истекла по нашим часам: сначала фиксируем это в логе, потом сама команда
            commands.append(kv.make_expire_command(body["key"], expired_gen))
        commands.append(make_command(store, body))
        return await self._submit(request, body, commands)

    # ---------- Общее ----------

    async def _submit(self, request: web.Request, body: dict, commands: list[dict]) -> web.Response:
        """Дописывает команды в лог, ждёт коммита последней и отвечает по результату её применения."""
        try:
            for command in commands[:-1]:
                await self.node.append_command(command)
            index, term = await self.node.append_command(commands[-1], track_result=True)
        except NotLeaderError as e:
            return await self._not_leader(e, request)

        try:
            committed = await self.node.wait_for_commit(index, term, self.timeout)
        except TimeoutError:
            return _error(503, "apply_timeout")  # запись может закоммититься позже
        finally:
            result = self.node.take_result(index)
        if not committed:
            return _error(409, "entry_lost")

        if not isinstance(result, dict):
            return _error(500, "apply_failed")
        if "error" in result:
            return _error(_RESULT_STATUS.get(result["error"], 500), result["error"])
        return web.json_response({"leader_log_index": index})

    async def _not_leader(self, e: NotLeaderError, request: web.Request) -> web.Response:
        """Не лидер: 307 на тот же путь у лидера, запрос здесь не выполнялся."""
        location = leader_location(self.node.config, e.leader_id, request)
        if location is None:
            return _error(503, "leader_unknown")
        return web.Response(status=307, headers={"Location": location})

    # Пересылка запроса лидеру вместо 307 - не используется.
    # async def _not_leader(self, e: NotLeaderError, request: web.Request, **request_kwargs) -> web.Response:
    #     if not self.forward:
    #         return _error(503, "leader_unknown")  # лидер сменился по дороге, запрос не принят
    #     leader_url = self.node.config.peers.get(e.leader_id) if e.leader_id else None
    #     if leader_url is None:
    #         return _error(503, "leader_unknown")
    #
    #     result = await self.node.rpc_client.forward(
    #         request.method, f"{leader_url}{FORWARD_PREFIX}{request.path}",
    #         # Запас сверх ожидания на лидере, чтобы получить его ответ, а не свой обрыв
    #         timeout=2 * self.timeout + 1.0,
    #         **request_kwargs,
    #     )
    #     if result is None:
    #         # Для записи не знаем, дошла ли она до лидера, поэтому исход неизвестен
    #         return _error(503, "leader_unknown" if request.method == "GET" else "apply_timeout")
    #     status, response_body = result
    #     return web.json_response(response_body, status=status)


# ---------- Валидация (ошибки в формате FastAPI/pydantic) ----------

Check = Callable[[Any], Optional[tuple]]


def _any(value: Any) -> Optional[tuple]:
    return None


def _string(min_length: int = 0) -> Check:
    def check(value: Any) -> Optional[tuple]:
        if not isinstance(value, str):
            return "string_type", "Input should be a valid string", None
        if len(value) < min_length:
            return ("string_too_short", f"String should have at least {min_length} character",
                    {"min_length": min_length})
        return None
    return check


def _ttl(value: Any) -> Optional[tuple]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return "float_type", "Input should be a valid number", None
    if not math.isfinite(value):
        return "finite_number", "Input should be a finite number", None
    if value <= 0:
        return "greater_than", "Input should be greater than 0", {"gt": 0.0}
    if value > MAX_TTL:
        return "less_than_equal", f"Input should be less than or equal to {MAX_TTL:g}", {"le": MAX_TTL}
    return None


PUT_FIELDS = {"key": _string(), "value": _any}
CAS_FIELDS = {"key": _string(), "expected": _any, "new": _any}
LOCK_FIELDS = {"key": _string(1), "owner_id": _string(1), "ttl": _ttl}
RELEASE_FIELDS = {"key": _string(1), "owner_id": _string(1)}


async def _read_body(request: web.Request, fields: dict[str, Check]) -> tuple[Any, Optional[web.Response]]:
    try:
        body = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None, _validation_error(["body"], "json_invalid", "JSON decode error", None)
    if not isinstance(body, dict):
        return None, _validation_error(["body"], "model_attributes_type",
                                       "Input should be a valid dictionary or object to extract fields from",
                                       body)
    errors = []
    for name, check in fields.items():
        if name not in body:
            errors.append(_error_item(["body", name], "missing", "Field required", body))
            continue
        problem = check(body[name])
        if problem is not None:
            type_, msg, ctx = problem
            errors.append(_error_item(["body", name], type_, msg, body[name], ctx))
    if errors:
        return None, web.json_response({"detail": errors}, status=422)
    return body, None


def _error_item(loc: list, type_: str, msg: str, input_: Any, ctx: dict | None = None) -> dict:
    item = {"type": type_, "loc": loc, "msg": msg, "input": input_}
    if ctx is not None:
        item["ctx"] = ctx
    return item


def _validation_error(loc: list, type_: str, msg: str, input_: Any, ctx: dict | None = None) -> web.Response:
    return web.json_response({"detail": [_error_item(loc, type_, msg, input_, ctx)]}, status=422)


def _error(status: int, error: str) -> web.Response:
    return web.json_response({"error": error}, status=status)
