"""Интеграционные тесты: настоящие ноды в одном процессе, общаются по HTTP через localhost."""
import asyncio
from collections import Counter

import aiohttp
import pytest

from raft.config import Config
from raft.server import NodeServer
from raft.state import Role
from tests.helpers import free_ports, wait_until

pytestmark = pytest.mark.integration

# Укороченные тайминги, чтобы тесты шли быстро; соотношения как в проде
FAST_TIMINGS = dict(
    election_timeout_min=0.15,
    election_timeout_max=0.30,
    heartbeat_interval=0.03,
    rpc_timeout=0.05,
)


class Cluster:
    def __init__(self, size: int, shared_port: bool = False):
        ports = free_ports(size * 2)
        self.ids = [f"node{i + 1}" for i in range(size)]
        self.rpc_ports = dict(zip(self.ids, ports[:size]))
        self.api_ports = self.rpc_ports if shared_port else dict(zip(self.ids, ports[size:]))
        self.servers: dict[str, NodeServer] = {}

    def config(self, node_id: str) -> Config:
        return Config(
            node_id=node_id,
            host="127.0.0.1",
            port=self.rpc_ports[node_id],
            api_port=self.api_ports[node_id],
            peers={pid: f"http://127.0.0.1:{self.rpc_ports[pid]}"
                   for pid in self.ids if pid != node_id},
            # Порты API случайные (не RPC + 1000) - для Location в 307 задаём явно
            peer_api_urls={pid: f"http://127.0.0.1:{self.api_ports[pid]}"
                           for pid in self.ids if pid != node_id},
            **FAST_TIMINGS,
        )

    async def start(self, node_id: str) -> None:
        server = NodeServer(self.config(node_id))
        await server.start()
        self.servers[node_id] = server

    async def start_all(self) -> None:
        for node_id in self.ids:
            await self.start(node_id)

    async def kill(self, node_id: str) -> None:
        await self.servers.pop(node_id).stop()

    async def stop_all(self) -> None:
        for node_id in list(self.servers):
            await self.kill(node_id)

    def nodes(self):
        return [s.node for s in self.servers.values()]

    def leaders(self):
        return [n for n in self.nodes() if n.role == Role.LEADER]

    def has_stable_leader(self) -> bool:
        """Ровно один лидер, и все живые ноды знают его и находятся в его терме."""
        leaders = self.leaders()
        if len(leaders) != 1:
            return False
        leader = leaders[0]
        return all(n.leader_id == leader.id and n.current_term == leader.current_term
                   for n in self.nodes())

    async def wait_for_leader(self, timeout: float = 5.0):
        await wait_until(self.has_stable_leader, timeout=timeout,
                         message=f"состояние: {[n.status() for n in self.nodes()]}")
        return self.leaders()[0]


@pytest.fixture
async def cluster_of():
    clusters = []

    async def factory(size: int, shared_port: bool = False) -> Cluster:
        cluster = Cluster(size, shared_port)
        clusters.append(cluster)
        await cluster.start_all()
        return cluster

    yield factory
    for c in clusters:
        await c.stop_all()


@pytest.mark.parametrize("size", [1, 3, 5])
async def test_cluster_elects_single_leader(cluster_of, size):
    cluster = await cluster_of(size)

    leader = await cluster.wait_for_leader()

    roles = Counter(n.role for n in cluster.nodes())
    assert roles == Counter({Role.LEADER: 1, Role.FOLLOWER: size - 1})
    assert leader.current_term >= 1


async def test_leader_is_stable_while_alive(cluster_of):
    cluster = await cluster_of(3)
    leader = await cluster.wait_for_leader()
    term = leader.current_term

    await asyncio.sleep(1.0)  # несколько election timeout'ов

    assert cluster.has_stable_leader()
    assert cluster.leaders()[0] is leader
    assert leader.current_term == term


async def test_new_leader_after_leader_failure(cluster_of):
    cluster = await cluster_of(3)
    old_leader = await cluster.wait_for_leader()
    old_term = old_leader.current_term

    await cluster.kill(old_leader.id)
    new_leader = await cluster.wait_for_leader()

    assert new_leader.id != old_leader.id
    assert new_leader.current_term > old_term


async def test_restarted_node_rejoins_as_follower(cluster_of):
    cluster = await cluster_of(3)
    old_leader = await cluster.wait_for_leader()
    await cluster.kill(old_leader.id)
    new_leader = await cluster.wait_for_leader()

    await cluster.start(old_leader.id)
    await cluster.wait_for_leader()

    rejoined = cluster.servers[old_leader.id].node
    assert rejoined.role == Role.FOLLOWER
    assert rejoined.leader_id == cluster.leaders()[0].id
    assert cluster.leaders()[0].current_term >= new_leader.current_term


async def test_no_leader_without_quorum(cluster_of):
    cluster = await cluster_of(3)
    leader = await cluster.wait_for_leader()
    survivor = next(n for n in cluster.nodes() if n is not leader)
    for node_id in [n.id for n in cluster.nodes() if n is not survivor]:
        await cluster.kill(node_id)

    await asyncio.sleep(1.0)

    assert survivor.role == Role.CANDIDATE
    assert survivor.leader_id is None


async def test_client_api_status_over_http(cluster_of):
    cluster = await cluster_of(3)
    leader = await cluster.wait_for_leader()

    async with aiohttp.ClientSession() as session:
        for node_id, port in cluster.api_ports.items():
            async with session.get(f"http://127.0.0.1:{port}/status") as resp:
                body = await resp.json()
            assert body["id"] == node_id
            assert body["leader_id"] == leader.id
            assert body["role"] == ("leader" if node_id == leader.id else "follower")


# ---------- Key-value через клиентский REST API ----------

def api_url(cluster: Cluster, node_id: str, path: str) -> str:
    return f"http://127.0.0.1:{cluster.api_ports[node_id]}{path}"


async def put(session, cluster, node_id, key, value) -> dict:
    async with session.post(api_url(cluster, node_id, "/query"), json={"key": key, "value": value}) as resp:
        assert resp.status == 200, await resp.text()
        return await resp.json()


MISSING = object()


async def get(session, cluster, node_id, key):
    """Значение ключа или MISSING, если ключа нет (404)."""
    async with session.get(api_url(cluster, node_id, "/query"), params={"key": key}) as resp:
        if resp.status == 404:
            assert await resp.json() == {"error": "not_found"}
            return MISSING
        assert resp.status == 200, await resp.text()
        body = await resp.json()
    assert body["key"] == key
    return body["value"]


async def post(session, cluster, node_id, path, body) -> tuple[int, dict]:
    async with session.post(api_url(cluster, node_id, path), json=body) as resp:
        return resp.status, await resp.json()


async def get_log(session, cluster, node_id) -> list:
    async with session.get(api_url(cluster, node_id, "/log")) as resp:
        assert resp.status == 200
        return await resp.json()


async def test_kv_write_is_replicated_and_readable_everywhere(cluster_of):
    cluster = await cluster_of(3)
    leader = await cluster.wait_for_leader()
    writes = [("a", 1), ("b", "text"), ("c", [1, {"x": None}]), ("a", {"nested": 2.5}), ("b", None)]

    async with aiohttp.ClientSession() as session:
        for key, value in writes:
            body = await put(session, cluster, leader.id, key, value)
            assert body == {"leader_log_index": leader.log.last_index}

        # Чтение с любой ноды линеаризуемо: фолловеры пересылают его лидеру
        for node_id in cluster.ids:
            assert await get(session, cluster, node_id, "a") == {"nested": 2.5}
            assert await get(session, cluster, node_id, "b") is None
            assert await get(session, cluster, node_id, "c") == [1, {"x": None}]
            assert await get(session, cluster, node_id, "missing") is MISSING

        def all_applied() -> bool:
            return all(n.last_applied == body["leader_log_index"] for n in cluster.nodes())
        await wait_until(all_applied)

        expected = [{"key": k, "value": v} for k, v in writes]
        for node_id in cluster.ids:
            assert await get_log(session, cluster, node_id) == expected
            assert cluster.servers[node_id].store.snapshot() == {
                "a": {"nested": 2.5}, "b": None, "c": [1, {"x": None}]}


async def test_kv_write_via_follower_is_redirected(cluster_of):
    cluster = await cluster_of(3)
    leader = await cluster.wait_for_leader()
    follower = next(n for n in cluster.nodes() if n is not leader)

    async with aiohttp.ClientSession() as session:
        async with session.post(api_url(cluster, follower.id, "/query"), json={"key": "k", "value": "v"},
                                allow_redirects=False) as resp:
            assert resp.status == 307
            assert resp.headers["Location"] == api_url(cluster, leader.id, "/query")
        assert follower.log.last_index == leader.log.last_index == 1  # фолловер запись не принимал

        # Клиент повторяет тот же метод и тело по Location (aiohttp делает это сам)
        body = await put(session, cluster, follower.id, "k", "v")

        assert leader.log.get(body["leader_log_index"]).command == {"key": "k", "value": "v"}
        assert leader.state_machine.get("k") == "v"  # ответ пришёл после коммита на лидере
        assert await get(session, cluster, follower.id, "k") == "v"


async def test_kv_validation_error(cluster_of):
    cluster = await cluster_of(1)
    await cluster.wait_for_leader()

    async with aiohttp.ClientSession() as session:
        async with session.post(api_url(cluster, "node1", "/query"), json={"key": "k"}) as resp:
            assert resp.status == 422
            assert (await resp.json())["detail"][0]["loc"] == ["body", "value"]
        async with session.get(api_url(cluster, "node1", "/query")) as resp:
            assert resp.status == 422


async def test_kv_without_quorum_times_out(cluster_of):
    cluster = await cluster_of(3)
    leader = await cluster.wait_for_leader()
    for node_id in [n.id for n in cluster.nodes() if n is not leader]:
        await cluster.kill(node_id)

    async with aiohttp.ClientSession() as session:
        assert await post(session, cluster, leader.id, "/query", {"key": "k", "value": 1}) == (
            503, {"error": "apply_timeout"})
        async with session.get(api_url(cluster, leader.id, "/query"), params={"key": "k"}) as resp:
            assert resp.status == 503
            assert await resp.json() == {"error": "leader_unknown"}


async def test_committed_writes_survive_leader_failure(cluster_of):
    cluster = await cluster_of(3)
    old = await cluster.wait_for_leader()

    async with aiohttp.ClientSession() as session:
        await put(session, cluster, old.id, "k", "before")

        await cluster.kill(old.id)
        new = await cluster.wait_for_leader()
        survivor = next(n for n in cluster.nodes() if n is not new)

        assert await get(session, cluster, survivor.id, "k") == "before"
        await put(session, cluster, survivor.id, "k2", "after")

        await cluster.start(old.id)  # вернулся с пустым логом — лидер дошлёт всё
        await cluster.wait_for_leader()
        leader = cluster.leaders()[0]

        def caught_up() -> bool:
            return all(n.last_applied == leader.log.last_index for n in cluster.nodes())
        await wait_until(caught_up)

        assert await get_log(session, cluster, old.id) == [
            {"key": "k", "value": "before"}, {"key": "k2", "value": "after"}]
        assert cluster.servers[old.id].store.snapshot() == {"k": "before", "k2": "after"}


# ---------- CAS и аренды через REST API ----------

async def test_cas_over_http(cluster_of):
    cluster = await cluster_of(3)
    leader = await cluster.wait_for_leader()
    follower = next(n for n in cluster.nodes() if n is not leader)

    async with aiohttp.ClientSession() as session:
        assert await post(session, cluster, follower.id, "/cas", {"key": "c", "expected": 0, "new": 1}) == (
            404, {"error": "not_found"})
        await put(session, cluster, leader.id, "c", {"v": [1, 2]})

        status, _ = await post(session, cluster, follower.id, "/cas",
                               {"key": "c", "expected": {"v": [2, 1]}, "new": "x"})
        assert status == 412
        status, body = await post(session, cluster, follower.id, "/cas",
                                  {"key": "c", "expected": {"v": [1, 2]}, "new": "x"})
        assert status == 200 and body["leader_log_index"] > 0
        assert await get(session, cluster, follower.id, "c") == "x"


async def test_concurrent_cas_exactly_one_wins(cluster_of):
    cluster = await cluster_of(3)
    await cluster.wait_for_leader()

    async with aiohttp.ClientSession() as session:
        await put(session, cluster, "node1", "counter", 0)
        results = await asyncio.gather(*(
            post(session, cluster, node_id, "/cas", {"key": "counter", "expected": 0, "new": node_id})
            for node_id in cluster.ids))

        assert sorted(status for status, _ in results) == [200, 412, 412]
        winner = cluster.ids[[status for status, _ in results].index(200)]
        assert await get(session, cluster, "node2", "counter") == winner


async def test_lock_lifecycle_over_http(cluster_of):
    cluster = await cluster_of(3)
    leader = await cluster.wait_for_leader()
    follower = next(n for n in cluster.nodes() if n is not leader)

    async with aiohttp.ClientSession() as session:
        alice = {"key": "my-lock", "owner_id": "alice-1", "ttl": 5}
        bob = {"key": "my-lock", "owner_id": "bob-1", "ttl": 5}

        assert (await post(session, cluster, follower.id, "/lock", alice))[0] == 200
        assert await post(session, cluster, leader.id, "/lock", bob) == (412, {"error": "lease_held"})
        assert (await post(session, cluster, follower.id, "/lock", alice))[0] == 200  # продление
        # Пространства имён независимы: ключ KV с тем же именем не занят арендой
        assert await get(session, cluster, leader.id, "my-lock") is MISSING

        assert (await post(session, cluster, leader.id, "/release", alice))[0] == 200
        assert await post(session, cluster, leader.id, "/release", alice) == (412, {"error": "owner_retired"})
        assert await post(session, cluster, leader.id, "/lock", alice) == (412, {"error": "owner_retired"})
        assert (await post(session, cluster, follower.id, "/lock", bob))[0] == 200


async def test_lease_expires_and_owner_is_retired(cluster_of):
    cluster = await cluster_of(3)
    leader = await cluster.wait_for_leader()

    async with aiohttp.ClientSession() as session:
        assert (await post(session, cluster, leader.id, "/lock",
                           {"key": "l", "owner_id": "a", "ttl": 0.3}))[0] == 200
        assert (await post(session, cluster, leader.id, "/lock",
                           {"key": "l", "owner_id": "b", "ttl": 5}))[0] == 412

        await asyncio.sleep(0.4)

        assert (await post(session, cluster, leader.id, "/lock",
                           {"key": "l", "owner_id": "b", "ttl": 5}))[0] == 200
        assert await post(session, cluster, leader.id, "/lock",
                          {"key": "l", "owner_id": "a", "ttl": 5}) == (412, {"error": "owner_retired"})


async def test_lease_survives_leader_failure(cluster_of):
    """Новый лидер не отдаёт действующую аренду другому владельцу раньше срока."""
    cluster = await cluster_of(3)
    old = await cluster.wait_for_leader()

    async with aiohttp.ClientSession() as session:
        loop = asyncio.get_running_loop()
        sent_at = loop.time()
        status, _ = await post(session, cluster, old.id, "/lock", {"key": "l", "owner_id": "a", "ttl": 1.5})
        assert status == 200

        await cluster.kill(old.id)
        new = await cluster.wait_for_leader()
        survivor = next(n for n in cluster.nodes() if n is not new)

        # Пока по часам клиента аренда действует, захватить её нельзя ни через какую ноду
        while loop.time() < sent_at + 1.5:
            assert await post(session, cluster, survivor.id, "/lock",
                              {"key": "l", "owner_id": "b", "ttl": 5}) == (412, {"error": "lease_held"})
            await asyncio.sleep(0.1)

        async def acquired() -> bool:
            status, _ = await post(session, cluster, survivor.id, "/lock", {"key": "l", "owner_id": "b", "ttl": 5})
            return status == 200
        deadline = loop.time() + 3.0
        while not await acquired():
            assert loop.time() < deadline, "аренда так и не освободилась"
            await asyncio.sleep(0.1)


# ---------- RPC и клиентский API на одном порту ----------

async def test_shared_port_serves_rpc_and_client_api(cluster_of, caplog):
    caplog.set_level("INFO", logger="aiohttp.access")
    cluster = await cluster_of(3, shared_port=True)
    leader = await cluster.wait_for_leader()
    follower = next(n for n in cluster.nodes() if n is not leader)

    async with aiohttp.ClientSession() as session:
        async with session.post(api_url(cluster, follower.id, "/query"), json={"key": "k", "value": 1},
                                allow_redirects=False) as resp:
            assert resp.status == 307
            assert resp.headers["Location"] == api_url(cluster, leader.id, "/query")
        await put(session, cluster, follower.id, "k", 1)

        await cluster.kill(leader.id)
        await cluster.wait_for_leader()
        async with session.get(api_url(cluster, follower.id, "/query"), params={"key": "k"}) as resp:
            assert resp.status == 200
            assert await resp.json() == {"key": "k", "value": 1}

    messages = [r.getMessage() for r in caplog.records if r.name == "aiohttp.access"]
    assert any("/query" in m for m in messages)
    assert not any("/raft/" in m for m in messages)  # heartbeat'ы не засоряют лог


@pytest.mark.parametrize("shared_port", [False, True])
async def test_large_values_are_replicated(cluster_of, shared_port):
    cluster = await cluster_of(3, shared_port=shared_port)
    leader = await cluster.wait_for_leader()
    values = {f"k{i}": "я" * (1024 * 1024 // 2) for i in range(3)}  # по 1 МиБ в UTF-8

    async with aiohttp.ClientSession() as session:
        for key, value in values.items():
            await put(session, cluster, leader.id, key, value)

    await wait_until(lambda: all(s.store.snapshot() == values for s in cluster.servers.values()), timeout=10)
