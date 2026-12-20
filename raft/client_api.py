"""Клиентский REST API ноды: key-value хранилище поверх Raft (см. client_openapi.json).

- POST /query {"key", "value"} — запись; ответ после коммита в большинстве.
- GET /query?key=... — линеаризуемое чтение (ReadIndex на лидере).
- GET /log — пользовательские команды из raft-лога этой ноды (без no-op).
- GET /status, GET /health, GET /debug/log — служебное.

Запрос на /query можно слать на любую ноду: фолловер пересылает его лидеру на RPC-порт
(маршрут FORWARDED_QUERY_PATH) и возвращает ответ лидера как есть. Ошибки:
422 — тело/параметры не прошли валидацию (формат FastAPI); 503 — лидер неизвестен или
недоступен, либо запись затёрта сменой лидера; 504 — не дождались коммита/кворума;
421 — пересланный запрос пришёл не на лидера (лидер сменился по дороге).
"""
import json
from typing import Any

from aiohttp import web

from .kv import is_put_command, make_put_command
from .node import NotLeaderError

FORWARDED_QUERY_PATH = "/raft/client/query"


def build_client_app(node) -> web.Application:
    app = web.Application()
    query = _QueryHandlers(node, forward=True)

    async def status(request: web.Request) -> web.Response:
        return web.json_response(node.status())

    async def health(request: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def get_log(request: web.Request) -> web.Response:
        return web.json_response([
            {"key": c["key"], "value": c["value"]}
            for c in node.user_commands() if is_put_command(c)
        ])

    async def debug_log(request: web.Request) -> web.Response:
        return web.json_response(node.log_view())

    app.router.add_get("/query", query.get)
    app.router.add_post("/query", query.post)
    app.router.add_get("/log", get_log)
    app.router.add_get("/status", status)
    app.router.add_get("/health", health)
    app.router.add_get("/debug/log", debug_log)
    return app


def add_forwarded_routes(app: web.Application, node) -> None:
    """Маршруты для запросов, пересланных фолловером. Дальше не пересылаются - без циклов."""
    query = _QueryHandlers(node, forward=False)
    app.router.add_get(FORWARDED_QUERY_PATH, query.get)
    app.router.add_post(FORWARDED_QUERY_PATH, query.post)


class _QueryHandlers:
    def __init__(self, node, forward: bool):
        self.node = node
        self.forward = forward

    async def get(self, request: web.Request) -> web.Response:
        key = request.query.get("key")
        if key is None:
            return _validation_error(["query", "key"], "missing", "Field required", None)
        if key == "":
            return _validation_error(["query", "key"], "string_too_short",
                                     "String should have at least 1 character", key,
                                     ctx={"min_length": 1})
        try:
            await self.node.read_barrier(self.node.config.commit_timeout)
        except NotLeaderError as e:
            return await self._not_leader(e, "GET", params={"key": key})
        except TimeoutError:
            return _error(504, "read_timeout")
        return web.json_response({"key": key, "value": self.node.state_machine.get(key)})

    async def post(self, request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return _validation_error(["body"], "json_invalid", "JSON decode error", None)
        error = _validate_put_body(body)
        if error is not None:
            return error

        key, value = body["key"], body["value"]
        try:
            index, term = await self.node.append_command(make_put_command(key, value))
        except NotLeaderError as e:
            return await self._not_leader(e, "POST", json={"key": key, "value": value})

        entry = {"index": index, "term": term}
        try:
            committed = await self.node.wait_for_commit(index, term, self.node.config.commit_timeout)
        except TimeoutError:
            return _error(504, "commit_timeout", **entry)
        if not committed:
            return _error(503, "entry_lost", **entry)
        return web.json_response({"key": key, "value": value, **entry})

    async def _not_leader(self, e: NotLeaderError, method: str, **request_kwargs) -> web.Response:
        leader_url = self.node.config.peers.get(e.leader_id) if e.leader_id else None
        if not self.forward:
            return _error(421, "not_leader", leader_id=e.leader_id)
        if leader_url is None:
            return _error(503, "no_leader")

        result = await self.node.rpc_client.forward(
            method, f"{leader_url}{FORWARDED_QUERY_PATH}",
            # Запас сверх ожидания на лидере, чтобы получить его 504, а не свой обрыв
            timeout=self.node.config.commit_timeout + 1.0,
            **request_kwargs,
        )
        if result is None:
            return _error(503, "leader_unavailable", leader_id=e.leader_id)
        status, body = result
        return web.json_response(body, status=status)


def _validate_put_body(body: Any) -> web.Response | None:
    """Проверка HashtablePostInput: {"key": str, "value": любой JSON}."""
    if not isinstance(body, dict):
        return _validation_error(["body"], "model_attributes_type",
                                 "Input should be a valid dictionary or object to extract fields from", body)
    errors = []
    for field in ("key", "value"):
        if field not in body:
            errors.append(_error_item(["body", field], "missing", "Field required", body))
    if "key" in body and not isinstance(body["key"], str):
        errors.append(_error_item(["body", "key"], "string_type", "Input should be a valid string", body["key"]))
    if errors:
        return web.json_response({"detail": errors}, status=422)
    return None


def _error_item(loc: list, type_: str, msg: str, input_: Any, ctx: dict | None = None) -> dict:
    item = {"type": type_, "loc": loc, "msg": msg, "input": input_}
    if ctx is not None:
        item["ctx"] = ctx
    return item


def _validation_error(loc: list, type_: str, msg: str, input_: Any, ctx: dict | None = None) -> web.Response:
    return web.json_response({"detail": [_error_item(loc, type_, msg, input_, ctx)]}, status=422)


def _error(status: int, error: str, **extra) -> web.Response:
    return web.json_response({"error": error, **extra}, status=status)
