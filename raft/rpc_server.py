import logging
import time
from aiohttp import web

log = logging.getLogger(__name__)


# В aiohttp по умолчанию 1 МиБ. Больше клиентского MAX_BODY_SIZE с запасом: при пересылке пиру
# символы экранируются (\uXXXX), и та же запись занимает в несколько раз больше места
MAX_RPC_SIZE = 160 * 1024 * 1024


LARGE_BODY = 64 * 1024


async def read_body(request: web.Request) -> bytes:
    """Читает тело; для крупных пишет в журнал размер и скорость приёма."""
    started = time.monotonic()
    try:
        body = await request.read()
    except ConnectionError:
        log.warning("NET receive %s from %s: connection lost after %.2fs (%s bytes expected)",
                    request.path, request.remote, time.monotonic() - started, request.content_length)
        raise
    if len(body) >= LARGE_BODY:
        seconds = max(time.monotonic() - started, 1e-6)
        wire = request.content_length or len(body)
        log.info("NET large receive %s from %s: %d bytes (%d on wire) in %.2fs, %.2f MB/s",
                 request.path, request.remote, len(body), wire, seconds, wire / seconds / 1e6)
    return body


def build_rpc_app(node) -> web.Application:
    app = web.Application(client_max_size=MAX_RPC_SIZE)
    add_rpc_routes(app, node)
    return app


def add_rpc_routes(app: web.Application, node) -> None:
    async def request_vote(request: web.Request) -> web.Response:
        data = await request.json()
        result = await node.handle_request_vote(
            term=data["term"],
            candidate_id=data["candidate_id"],
            last_log_index=data["last_log_index"],
            last_log_term=data["last_log_term"],
        )
        return web.json_response(result)

    async def append_entries(request: web.Request) -> web.Response:
        await read_body(request)
        data = await request.json()
        result = await node.handle_append_entries(
            term=data["term"],
            leader_id=data["leader_id"],
            prev_log_index=data["prev_log_index"],
            prev_log_term=data["prev_log_term"],
            entries=data["entries"],
            leader_commit=data["leader_commit"],
        )
        return web.json_response(result)

    app.router.add_post("/raft/request_vote", request_vote)
    app.router.add_post("/raft/append_entries", append_entries)
