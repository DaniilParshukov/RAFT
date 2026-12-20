"""HTTP-слой: RPC-сервер, клиентский API и RpcClient поверх настоящего aiohttp."""
import asyncio
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from raft.client_api import FORWARDED_QUERY_PATH, add_forwarded_routes, build_client_app
from raft.kv import KeyValueStore
from raft.node import NotLeaderError
from raft.rpc_client import RpcClient
from raft.rpc_server import build_rpc_app
from tests.helpers import free_ports


class StubForwarder:
    """Подменяет RpcClient.forward: записывает пересылки и отвечает заданным результатом."""

    def __init__(self):
        self.calls = []
        self.result = (200, {"forwarded": True})

    async def forward(self, method, url, *, timeout, params=None, json=None):
        self.calls.append((method, url, params, json))
        return self.result


class StubNode:
    """Нода-заглушка: записывает вызовы, поведение клиентских методов настраивается."""

    def __init__(self):
        self.calls = []
        self.config = SimpleNamespace(commit_timeout=1.0, peers={"n2": "http://n2-rpc"})
        self.leader = True
        self.leader_id = "n2"
        self.commit_result = True  # True / False / TimeoutError
        self.read_result = None    # None — успех; TimeoutError — нет кворума
        self.state_machine = KeyValueStore()
        self.rpc_client = StubForwarder()

    async def handle_request_vote(self, **kwargs):
        self.calls.append(("vote", kwargs))
        return {"term": kwargs["term"], "vote_granted": True}

    async def handle_append_entries(self, **kwargs):
        self.calls.append(("append", kwargs))
        return {"term": kwargs["term"], "success": True}

    async def append_command(self, command):
        if not self.leader:
            raise NotLeaderError(self.leader_id)
        self.calls.append(("command", command))
        return 7, 3

    async def wait_for_commit(self, index, term, timeout):
        self.calls.append(("wait", index, term, timeout))
        if self.commit_result is TimeoutError:
            raise TimeoutError
        return self.commit_result

    async def read_barrier(self, timeout):
        if not self.leader:
            raise NotLeaderError(self.leader_id)
        self.calls.append(("read_barrier", timeout))
        if self.read_result is TimeoutError:
            raise TimeoutError
        return 7

    def user_commands(self):
        return [{"key": "a", "value": 1}, {"key": "b", "value": None}, {"key": "a", "value": [1]}]

    def status(self):
        return {"id": "n1", "role": "follower"}

    def log_view(self):
        return {"commit_index": 1, "last_applied": 1,
                "entries": [{"index": 1, "term": 1, "command": "x", "committed": True}]}


@pytest.fixture
async def client_for():
    clients = []

    async def factory(app: web.Application) -> TestClient:
        client = TestClient(TestServer(app))
        await client.start_server()
        clients.append(client)
        return client

    yield factory
    for c in clients:
        await c.close()


# ---------- RPC-сервер ----------

async def test_rpc_request_vote_route(client_for):
    node = StubNode()
    client = await client_for(build_rpc_app(node))
    body = {"term": 3, "candidate_id": "n2", "last_log_index": 5, "last_log_term": 2}

    resp = await client.post("/raft/request_vote", json=body)

    assert resp.status == 200
    assert await resp.json() == {"term": 3, "vote_granted": True}
    assert node.calls == [("vote", body)]


async def test_rpc_append_entries_route(client_for):
    node = StubNode()
    client = await client_for(build_rpc_app(node))
    body = {"term": 4, "leader_id": "n3", "prev_log_index": 2, "prev_log_term": 1,
            "entries": [{"term": 4, "command": {"set": 1}}], "leader_commit": 2}

    resp = await client.post("/raft/append_entries", json=body)

    assert resp.status == 200
    assert await resp.json() == {"term": 4, "success": True}
    assert node.calls == [("append", body)]


async def test_rpc_routes_are_post_only(client_for):
    client = await client_for(build_rpc_app(StubNode()))

    resp = await client.get("/raft/request_vote")

    assert resp.status == 405


# ---------- Клиентский API ----------

async def test_status_endpoint(client_for):
    client = await client_for(build_client_app(StubNode()))

    resp = await client.get("/status")

    assert resp.status == 200
    assert await resp.json() == {"id": "n1", "role": "follower"}


async def test_health_endpoint(client_for):
    client = await client_for(build_client_app(StubNode()))

    resp = await client.get("/health")

    assert await resp.json() == {"ok": True}


async def test_get_log_lists_user_commands(client_for):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.get("/log")

    assert resp.status == 200
    assert await resp.json() == node.user_commands()


async def test_debug_log(client_for):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.get("/debug/log")

    assert await resp.json() == node.log_view()


async def test_post_query_waits_for_commit(client_for):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.post("/query", json={"key": "x", "value": {"a": 1}})

    assert resp.status == 200
    assert await resp.json() == {"key": "x", "value": {"a": 1}, "index": 7, "term": 3}
    assert node.calls == [("command", {"key": "x", "value": {"a": 1}}), ("wait", 7, 3, 1.0)]


@pytest.mark.parametrize("value", ["s", 1.5, [1, "a"], {"n": {"m": None}}, None])
async def test_post_query_accepts_any_json_value(client_for, value):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.post("/query", json={"key": "x", "value": value})

    assert resp.status == 200
    assert node.calls[0] == ("command", {"key": "x", "value": value})


@pytest.mark.parametrize("result, status, error", [
    (TimeoutError, 504, "commit_timeout"),
    (False, 503, "entry_lost"),
])
async def test_post_query_not_committed(client_for, result, status, error):
    node = StubNode()
    node.commit_result = result
    client = await client_for(build_client_app(node))

    resp = await client.post("/query", json={"key": "x", "value": 1})

    assert resp.status == status
    assert await resp.json() == {"error": error, "index": 7, "term": 3}


@pytest.mark.parametrize("kwargs, loc, type_", [
    ({"data": "not json"}, ["body"], "json_invalid"),
    ({"json": [1, 2]}, ["body"], "model_attributes_type"),
    ({"json": {"value": 1}}, ["body", "key"], "missing"),
    ({"json": {"key": "x"}}, ["body", "value"], "missing"),
    ({"json": {"key": 5, "value": 1}}, ["body", "key"], "string_type"),
])
async def test_post_query_validation(client_for, kwargs, loc, type_):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.post("/query", **kwargs)

    assert resp.status == 422
    detail = (await resp.json())["detail"]
    assert [(d["loc"], d["type"]) for d in detail] == [(loc, type_)]
    assert node.calls == []


async def test_get_query_reads_after_barrier(client_for):
    node = StubNode()
    node.state_machine.apply({"key": "x", "value": [1, 2]})
    client = await client_for(build_client_app(node))

    resp = await client.get("/query", params={"key": "x"})

    assert resp.status == 200
    assert await resp.json() == {"key": "x", "value": [1, 2]}
    assert node.calls == [("read_barrier", 1.0)]


async def test_get_query_missing_key_returns_null(client_for):
    client = await client_for(build_client_app(StubNode()))

    resp = await client.get("/query", params={"key": "nope"})

    assert await resp.json() == {"key": "nope", "value": None}


async def test_get_query_without_quorum(client_for):
    node = StubNode()
    node.read_result = TimeoutError
    client = await client_for(build_client_app(node))

    resp = await client.get("/query", params={"key": "x"})

    assert resp.status == 504
    assert await resp.json() == {"error": "read_timeout"}


@pytest.mark.parametrize("query, type_", [("", "missing"), ("?key=", "string_too_short")])
async def test_get_query_validation(client_for, query, type_):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.get(f"/query{query}")

    assert resp.status == 422
    detail = (await resp.json())["detail"]
    assert [(d["loc"], d["type"]) for d in detail] == [(["query", "key"], type_)]
    assert node.calls == []


# ---------- Пересылка запросов лидеру ----------

async def test_follower_forwards_post_to_leader(client_for):
    node = StubNode()
    node.leader = False
    node.rpc_client.result = (200, {"key": "x", "value": 1, "index": 9, "term": 4})
    client = await client_for(build_client_app(node))

    resp = await client.post("/query", json={"key": "x", "value": 1})

    assert resp.status == 200
    assert await resp.json() == {"key": "x", "value": 1, "index": 9, "term": 4}
    assert node.rpc_client.calls == [
        ("POST", f"http://n2-rpc{FORWARDED_QUERY_PATH}", None, {"key": "x", "value": 1})]


async def test_follower_forwards_get_and_passes_status_through(client_for):
    node = StubNode()
    node.leader = False
    node.rpc_client.result = (504, {"error": "read_timeout"})
    client = await client_for(build_client_app(node))

    resp = await client.get("/query", params={"key": "x"})

    assert resp.status == 504
    assert await resp.json() == {"error": "read_timeout"}
    assert node.rpc_client.calls == [("GET", f"http://n2-rpc{FORWARDED_QUERY_PATH}", {"key": "x"}, None)]


@pytest.mark.parametrize("leader_id, forward_result, status, body", [
    (None, None, 503, {"error": "no_leader"}),
    ("n2", None, 503, {"error": "leader_unavailable", "leader_id": "n2"}),
])
async def test_follower_cannot_forward(client_for, leader_id, forward_result, status, body):
    node = StubNode()
    node.leader = False
    node.leader_id = leader_id
    node.rpc_client.result = forward_result
    client = await client_for(build_client_app(node))

    resp = await client.post("/query", json={"key": "x", "value": 1})

    assert resp.status == status
    assert await resp.json() == body


async def test_forwarded_request_is_not_forwarded_again(client_for):
    node = StubNode()
    node.leader = False
    app = web.Application()
    add_forwarded_routes(app, node)
    client = await client_for(app)

    resp = await client.post(FORWARDED_QUERY_PATH, json={"key": "x", "value": 1})

    assert resp.status == 421
    assert await resp.json() == {"error": "not_leader", "leader_id": "n2"}
    assert node.rpc_client.calls == []


async def test_forwarded_route_serves_on_leader(client_for):
    node = StubNode()
    node.state_machine.apply({"key": "x", "value": "v"})
    app = web.Application()
    add_forwarded_routes(app, node)
    client = await client_for(app)

    resp = await client.get(FORWARDED_QUERY_PATH, params={"key": "x"})

    assert await resp.json() == {"key": "x", "value": "v"}


# ---------- RpcClient ----------

@pytest.fixture
async def rpc_client():
    client = RpcClient(timeout=0.1)
    await client.start()
    yield client
    await client.stop()


@pytest.fixture
async def peer(client_for):
    """Фейковый пир с разным поведением на разных путях."""
    app = web.Application()

    async def ok(request):
        return web.json_response({"echo": await request.json()})

    async def fail(request):
        return web.Response(status=500)

    async def slow(request):
        await asyncio.sleep(1)
        return web.json_response({})

    app.router.add_post("/raft/request_vote", ok)
    app.router.add_post("/raft/append_entries", ok)
    app.router.add_post("/fail/raft/request_vote", fail)
    app.router.add_post("/slow/raft/request_vote", slow)

    client = await client_for(app)
    return str(client.make_url("")).rstrip("/")


async def test_rpc_client_request_vote(rpc_client, peer):
    resp = await rpc_client.request_vote(peer, {"term": 1, "candidate_id": "n1"})

    assert resp == {"echo": {"term": 1, "candidate_id": "n1"}}


async def test_rpc_client_append_entries(rpc_client, peer):
    resp = await rpc_client.append_entries(peer, {"term": 1, "leader_id": "n1"})

    assert resp == {"echo": {"term": 1, "leader_id": "n1"}}


async def test_rpc_client_non_200_returns_none(rpc_client, peer):
    assert await rpc_client.request_vote(f"{peer}/fail", {"term": 1}) is None


async def test_rpc_client_timeout_returns_none(rpc_client, peer):
    loop = asyncio.get_running_loop()
    started = loop.time()

    assert await rpc_client.request_vote(f"{peer}/slow", {"term": 1}) is None
    assert loop.time() - started < 0.5


async def test_rpc_client_connection_refused_returns_none(rpc_client):
    (port,) = free_ports(1)  # порт свободен -> никто не слушает

    assert await rpc_client.request_vote(f"http://127.0.0.1:{port}", {"term": 1}) is None


async def test_rpc_client_forward_returns_status_and_body(rpc_client, peer):
    result = await rpc_client.forward("POST", f"{peer}/raft/append_entries", timeout=1.0, json={"k": 1})

    assert result == (200, {"echo": {"k": 1}})


async def test_rpc_client_forward_failure_returns_none(rpc_client):
    (port,) = free_ports(1)

    assert await rpc_client.forward("GET", f"http://127.0.0.1:{port}/x", timeout=0.5) is None
