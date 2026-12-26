"""HTTP-слой: RPC-сервер, клиентский API и RpcClient поверх настоящего aiohttp."""
import asyncio
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from raft.client_api import build_client_app, leader_location
from raft.kv import KeyValueStore, make_lock_command
from raft.node import NotLeaderError
from raft.rpc_client import RpcClient
from raft.rpc_server import build_rpc_app
from tests.helpers import free_ports


class StubNode:
    """Нода-заглушка: записывает вызовы, поведение клиентских методов настраивается."""

    def __init__(self):
        self.calls = []
        self.config = SimpleNamespace(commit_timeout=1.0, peers={"n2": "http://127.0.0.1:8002"},
                                      peer_api_urls={}, port=8001, api_port=9001)
        self.leader = True
        self.leader_id = "n2"
        self.commit_result = True  # True / False / TimeoutError
        self.read_result = None    # None — успех; TimeoutError — нет кворума
        self.ready_result = None   # wait_leader_ready: None — готов; TimeoutError — нет
        self.apply_result = {"ok": True}
        self.clock = 100.0
        self.state_machine = KeyValueStore(clock=lambda: self.clock)

    async def handle_request_vote(self, **kwargs):
        self.calls.append(("vote", kwargs))
        return {"term": kwargs["term"], "vote_granted": True}

    async def handle_append_entries(self, **kwargs):
        self.calls.append(("append", kwargs))
        return {"term": kwargs["term"], "success": True}

    async def append_command(self, command, track_result=False):
        if not self.leader:
            raise NotLeaderError(self.leader_id)
        self.calls.append(("command", command))
        return 7, 3

    def take_result(self, index):
        self.calls.append(("take_result", index))
        return self.apply_result

    async def wait_leader_ready(self, timeout):
        if not self.leader:
            raise NotLeaderError(self.leader_id)
        if self.ready_result is TimeoutError:
            raise TimeoutError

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
    assert await resp.json() == {"leader_log_index": 7}
    assert node.calls == [("command", {"key": "x", "value": {"a": 1}}), ("wait", 7, 3, pytest.approx(1.0, abs=0.01)),
                          ("take_result", 7)]


@pytest.mark.parametrize("value", ["s", 1.5, [1, "a"], {"n": {"m": None}}, None])
async def test_post_query_accepts_any_json_value(client_for, value):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.post("/query", json={"key": "x", "value": value})

    assert resp.status == 200
    assert node.calls[0] == ("command", {"key": "x", "value": value})


@pytest.mark.parametrize("result, status, error", [
    (TimeoutError, 503, "apply_timeout"),
    (False, 409, "entry_lost"),
])
async def test_post_query_not_committed(client_for, result, status, error):
    node = StubNode()
    node.commit_result = result
    client = await client_for(build_client_app(node))

    resp = await client.post("/query", json={"key": "x", "value": 1})

    assert resp.status == status
    assert await resp.json() == {"error": error}
    assert node.calls[-1] == ("take_result", 7)  # результат забран и после неудачи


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


async def test_get_query_missing_key_is_404(client_for):
    client = await client_for(build_client_app(StubNode()))

    resp = await client.get("/query", params={"key": "nope"})

    assert resp.status == 404
    assert await resp.json() == {"error": "not_found"}


async def test_get_query_stored_null_is_200(client_for):
    node = StubNode()
    node.state_machine.apply({"key": "x", "value": None})
    client = await client_for(build_client_app(node))

    resp = await client.get("/query", params={"key": "x"})

    assert resp.status == 200
    assert await resp.json() == {"key": "x", "value": None}


async def test_get_query_without_quorum(client_for):
    node = StubNode()
    node.read_result = TimeoutError
    client = await client_for(build_client_app(node))

    resp = await client.get("/query", params={"key": "x"})

    assert resp.status == 503
    assert await resp.json() == {"error": "leader_unknown"}


@pytest.mark.parametrize("query, type_", [("", "missing"), ("?key=", "string_too_short")])
async def test_get_query_validation(client_for, query, type_):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.get(f"/query{query}")

    assert resp.status == 422
    detail = (await resp.json())["detail"]
    assert [(d["loc"], d["type"]) for d in detail] == [(["query", "key"], type_)]
    assert node.calls == []


# ---------- Не лидер: 307 на лидера ----------

@pytest.mark.parametrize("method, path, body", [
    ("POST", "/query", {"key": "x", "value": 1}),
    ("POST", "/cas", {"key": "x", "expected": 1, "new": 2}),
    ("POST", "/lock", {"key": "l", "owner_id": "a", "ttl": 5}),
    ("POST", "/release", {"key": "l", "owner_id": "a"}),
    ("GET", "/query?key=x", None),
])
async def test_follower_redirects_to_leader(client_for, method, path, body):
    node = StubNode()
    node.leader = False
    client = await client_for(build_client_app(node))

    resp = await client.request(method, path, json=body, allow_redirects=False)

    assert resp.status == 307
    # Хост клиента сохраняется (в PEERS loopback), порт - API лидера = RPC-порт + 1000
    location = resp.headers["Location"]
    assert location == f"http://127.0.0.1:9002{path}"
    assert not [c for c in node.calls if c[0] == "command"]  # здесь ничего не выполнялось


async def test_follower_without_leader_is_unavailable(client_for):
    node = StubNode()
    node.leader = False
    node.leader_id = None
    client = await client_for(build_client_app(node))

    for resp in [await client.post("/query", json={"key": "x", "value": 1}, allow_redirects=False),
                 await client.get("/query", params={"key": "x"}, allow_redirects=False)]:
        assert resp.status == 503
        assert await resp.json() == {"error": "leader_unknown"}


def _request_to(url: str) -> web.Request:
    """Запрос, пришедший по url; путь и query передаются как есть, без перекодирования."""
    from aiohttp.test_utils import make_mocked_request
    authority, _, path = url.removeprefix("http://").partition("/")
    return make_mocked_request("GET", "/" + path, headers={"Host": authority})


@pytest.mark.parametrize("peers, api, request_url, expected", [
    # Ноды на одной машине, клиент пришёл по внешнему адресу - он и уходит в Location
    ({"n2": "http://127.0.0.1:8002"}, {}, "http://192.168.1.5:9001/query?key=a%3Ab",
     "http://192.168.1.5:9002/query?key=a%3Ab"),
    ({"n2": "http://localhost:8002"}, {}, "http://10.0.0.7:9001/lock", "http://10.0.0.7:9002/lock"),
    # Клиент локальный - адрес из PEERS как есть
    ({"n2": "http://127.0.0.1:8002"}, {}, "http://127.0.0.1:9001/cas", "http://127.0.0.1:9002/cas"),
    # Пиры на других машинах - их хост
    ({"n2": "http://10.0.0.2:8002"}, {}, "http://10.0.0.1:9001/query", "http://10.0.0.2:9002/query"),
    # Явный адрес API пира (PEER_API) важнее вычисленного
    ({"n2": "http://127.0.0.1:8002"}, {"n2": "http://raft2.local:7000"}, "http://10.0.0.1:9001/query",
     "http://raft2.local:7000/query"),
    # Лидер неизвестен или не в конфиге
    ({"n2": "http://127.0.0.1:8002"}, {}, None, None),
    ({}, {}, "http://127.0.0.1:9001/query", None),
])
async def test_leader_location(peers, api, request_url, expected):
    config = SimpleNamespace(peers=peers, peer_api_urls=api, port=8001, api_port=9001)
    leader_id = None if request_url is None else "n2"
    request = _request_to(request_url or "http://127.0.0.1:9001/query")

    assert leader_location(config, leader_id, request) == expected


async def test_leader_location_with_shared_port():
    """API и RPC на одном порту: порт лидера берётся из PEERS без сдвига."""
    config = SimpleNamespace(peers={"n2": "http://127.0.0.1:8002"}, peer_api_urls={}, port=8001, api_port=8001)

    location = leader_location(config, "n2", _request_to("http://192.168.1.5:8001/lock"))

    assert location == "http://192.168.1.5:8002/lock"


# ---------- CAS и аренды ----------

@pytest.mark.parametrize("apply_result, status, body", [
    ({"ok": True}, 200, {"leader_log_index": 7}),
    ({"error": "not_found"}, 404, {"error": "not_found"}),
    ({"error": "mismatch"}, 412, {"error": "mismatch"}),
])
async def test_cas_maps_apply_result(client_for, apply_result, status, body):
    node = StubNode()
    node.apply_result = apply_result
    client = await client_for(build_client_app(node))

    resp = await client.post("/cas", json={"key": "x", "expected": [1], "new": None})

    assert resp.status == status
    assert await resp.json() == body
    assert node.calls[0] == ("command", {"op": "cas", "key": "x", "expected": [1], "new": None})


@pytest.mark.parametrize("body, loc, type_", [
    ({"key": "x", "new": 1}, ["body", "expected"], "missing"),
    ({"key": "x", "expected": 1}, ["body", "new"], "missing"),
    ({"key": 1, "expected": 1, "new": 2}, ["body", "key"], "string_type"),
])
async def test_cas_validation(client_for, body, loc, type_):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.post("/cas", json=body)

    assert resp.status == 422
    assert [(d["loc"], d["type"]) for d in (await resp.json())["detail"]] == [(loc, type_)]
    assert node.calls == []


@pytest.mark.parametrize("path, body, loc, type_", [
    ("/lock", {"key": "", "owner_id": "a", "ttl": 1}, ["body", "key"], "string_too_short"),
    ("/lock", {"key": "l", "owner_id": "", "ttl": 1}, ["body", "owner_id"], "string_too_short"),
    ("/lock", {"key": "l", "owner_id": "a"}, ["body", "ttl"], "missing"),
    ("/lock", {"key": "l", "owner_id": "a", "ttl": "5"}, ["body", "ttl"], "float_type"),
    ("/lock", {"key": "l", "owner_id": "a", "ttl": True}, ["body", "ttl"], "float_type"),
    ("/lock", {"key": "l", "owner_id": "a", "ttl": 0}, ["body", "ttl"], "greater_than"),
    ("/lock", {"key": "l", "owner_id": "a", "ttl": 86400.5}, ["body", "ttl"], "less_than_equal"),
    ("/release", {"key": "l"}, ["body", "owner_id"], "missing"),
    ("/release", {"key": 5, "owner_id": "a"}, ["body", "key"], "string_type"),
])
async def test_lease_validation(client_for, path, body, loc, type_):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.post(path, json=body)

    assert resp.status == 422
    assert [(d["loc"], d["type"]) for d in (await resp.json())["detail"]] == [(loc, type_)]
    assert node.calls == []


async def test_lock_max_ttl_is_allowed(client_for):
    node = StubNode()
    client = await client_for(build_client_app(node))

    resp = await client.post("/lock", json={"key": "l", "owner_id": "a", "ttl": 86400})

    assert resp.status == 200
    assert node.calls[0] == ("command", make_lock_command("l", "a", 86400.0))


@pytest.mark.parametrize("error", ["lease_held", "owner_retired"])
async def test_lock_conflict_is_412(client_for, error):
    node = StubNode()
    node.apply_result = {"error": error}
    client = await client_for(build_client_app(node))

    resp = await client.post("/lock", json={"key": "l", "owner_id": "b", "ttl": 1})

    assert resp.status == 412
    assert await resp.json() == {"error": error}


async def test_lock_expires_lease_by_leader_clock_first(client_for):
    node = StubNode()
    node.state_machine.apply(make_lock_command("l", "a", 10))
    client = await client_for(build_client_app(node))

    await client.post("/lock", json={"key": "l", "owner_id": "b", "ttl": 1})
    assert [c for c in node.calls if c[0] == "command"] == [
        ("command", make_lock_command("l", "b", 1.0))]  # аренда a ещё действует

    node.calls.clear()
    node.clock += 10
    await client.post("/lock", json={"key": "l", "owner_id": "b", "ttl": 1})
    assert [c for c in node.calls if c[0] == "command"] == [
        ("command", {"op": "expire", "key": "l", "gen": 1}),
        ("command", make_lock_command("l", "b", 1.0))]


async def test_release_carries_lease_version(client_for):
    node = StubNode()
    node.state_machine.apply(make_lock_command("l", "a", 10))
    client = await client_for(build_client_app(node))

    resp = await client.post("/release", json={"key": "l", "owner_id": "a"})

    assert resp.status == 200
    assert node.calls[0] == ("command", {"op": "release", "key": "l", "owner_id": "a", "gen": 1})


async def test_lease_command_when_leader_not_ready(client_for):
    node = StubNode()
    node.ready_result = TimeoutError
    client = await client_for(build_client_app(node))

    resp = await client.post("/lock", json={"key": "l", "owner_id": "a", "ttl": 1})

    assert resp.status == 503
    assert await resp.json() == {"error": "leader_not_ready"}
    assert node.calls == []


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

    async def size(request):
        return web.json_response({"wire": request.content_length, "command": (await request.json())["command"]})

    async def fail(request):
        return web.Response(status=500)

    async def slow(request):
        await asyncio.sleep(1)
        return web.json_response({})

    app.router.add_post("/raft/request_vote", ok)
    app.router.add_post("/raft/append_entries", ok)
    app.router.add_post("/size/raft/append_entries", size)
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


@pytest.mark.parametrize("size, status", [(10 * 1024 * 1024, 200), (32 * 1024 * 1024, 413)])
async def test_body_size_limit(client_for, size, status):
    client = await client_for(build_client_app(StubNode()))

    resp = await client.post("/query", json={"key": "k", "value": "x" * size})

    assert resp.status == status


async def test_rpc_client_compresses_large_payload(rpc_client, peer):
    command = "abcdefgh" * 25_000

    resp = await rpc_client.append_entries(f"{peer}/size", {"command": command})

    assert resp["command"] == command  # сервер распаковал сам
    assert resp["wire"] < len(command) / 10


async def test_large_write_waits_longer_for_commit(client_for):
    node = StubNode()
    client = await client_for(build_client_app(node))

    await client.post("/query", json={"key": "k", "value": "x" * 1024 * 1024})

    timeout = next(c[3] for c in node.calls if c[0] == "wait")
    assert timeout == pytest.approx(1.0 + 4.0, abs=0.1)


@pytest.mark.parametrize("lifetime, refreshed", [(None, False), (0.05, True)])
async def test_rpc_client_connection_lifetime(client_for, lifetime, refreshed):
    connections = []

    async def handler(request):
        connections.append(request.transport.get_extra_info("peername"))
        return web.json_response({})

    app = web.Application()
    app.router.add_post("/raft/append_entries", handler)
    url = str((await client_for(app)).make_url("")).rstrip("/")
    client = RpcClient(timeout=1.0, connection_lifetime=lifetime)
    await client.start()
    try:
        for _ in range(8):
            assert await client.append_entries(url, {}) == {}
            await asyncio.sleep(0.02)
    finally:
        await client.stop()

    assert (len(set(connections)) > 1) is refreshed
    assert len(set(connections)) < len(connections)  # не новое соединение на каждый запрос
