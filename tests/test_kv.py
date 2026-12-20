"""Key-value машина состояний и линеаризуемое чтение (ReadIndex)."""
import asyncio

import pytest

from raft.kv import (KeyValueStore, is_put_command, json_equal, make_cas_command,
                    make_expire_command, make_lock_command, make_put_command,
                    make_release_command)
from raft.node import NotLeaderError
from raft.state import Role
from tests.helpers import grant_votes_from, wait_until


def ack(url, payload):
    return {"term": payload["term"], "success": True}


async def become_leader(node) -> None:
    node.rpc_client.vote_handler = grant_votes_from(*node.config.peers)
    await node._start_election()
    assert node.role == Role.LEADER


# ---------- KeyValueStore ----------

def test_store_put_and_get():
    store = KeyValueStore()

    store.apply(make_put_command("a", 1))
    store.apply(make_put_command("b", {"x": [1, 2]}))
    store.apply(make_put_command("a", "new"))

    assert store.get("a") == "new"
    assert store.get("b") == {"x": [1, 2]}
    assert store.get("missing") is None
    assert len(store) == 2


def test_store_null_value_is_stored():
    store = KeyValueStore()
    store.apply(make_put_command("a", 1))

    store.apply(make_put_command("a", None))

    assert store.snapshot() == {"a": None}


@pytest.mark.parametrize("command", ["x", None, {"key": 1, "value": 2}, {"key": "a"}, [1]])
def test_store_rejects_malformed_commands(command):
    assert not is_put_command(command)
    with pytest.raises(ValueError):
        KeyValueStore().apply(command)


def test_store_lookup_distinguishes_null_from_missing():
    store = KeyValueStore()
    store.apply(make_put_command("a", None))

    assert store.lookup("a") == (True, None)
    assert store.lookup("b") == (False, None)


@pytest.mark.parametrize("command", [{"op": "nope", "key": "a"}, {"op": "cas", "key": 1}])
def test_store_rejects_unknown_ops(command):
    assert not is_put_command(command)
    with pytest.raises(ValueError):
        KeyValueStore().apply(command)


# ---------- CAS ----------

@pytest.mark.parametrize("a, b, equal", [
    ({"x": 1, "y": [1, 2]}, {"y": [1, 2], "x": 1}, True),   # порядок полей не важен
    ([1, 2], [2, 1], False),                                # порядок элементов важен
    (1, 1.0, True),
    (True, 1, False),                                       # bool - не число
    ([False], [0], False),
    ({"a": True}, {"a": 1}, False),
    (None, None, True),
    (None, 0, False),
    ("1", 1, False),
    ({"a": 1}, {"a": 1, "b": 2}, False),
])
def test_json_equal(a, b, equal):
    assert json_equal(a, b) is equal
    assert json_equal(b, a) is equal


def test_cas_swaps_on_match():
    store = KeyValueStore()
    store.apply(make_put_command("k", {"v": 1}))

    assert store.apply(make_cas_command("k", {"v": 1}, "new")) == {"ok": True}
    assert store.get("k") == "new"


def test_cas_mismatch_keeps_value():
    store = KeyValueStore()
    store.apply(make_put_command("k", 1))

    assert store.apply(make_cas_command("k", True, 2)) == {"error": "mismatch"}
    assert store.get("k") == 1


def test_cas_does_not_create_missing_key():
    store = KeyValueStore()

    assert store.apply(make_cas_command("k", None, 1)) == {"error": "not_found"}
    assert store.lookup("k") == (False, None)


def test_cas_expected_null_matches_only_stored_null():
    store = KeyValueStore()
    store.apply(make_put_command("k", None))

    assert store.apply(make_cas_command("k", None, 0)) == {"ok": True}
    assert store.apply(make_cas_command("k", None, 1)) == {"error": "mismatch"}


# ---------- Аренды ----------

class FakeClock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


def test_lock_acquire_renew_and_conflict():
    clock = FakeClock()
    store = KeyValueStore(clock=clock)

    assert store.apply(make_lock_command("l", "a", 10)) == {"ok": True}
    assert store.apply(make_lock_command("l", "b", 10)) == {"error": "lease_held"}
    gen = store.lease_gen("l", "a")
    clock.now += 5
    assert store.apply(make_lock_command("l", "a", 10)) == {"ok": True}  # продление

    assert store.lease_gen("l", "a") > gen
    assert store.lease_gen("l", "b") is None
    assert store.leases_view()["l"]["remaining"] == 10


def test_lock_namespace_is_independent_of_kv():
    store = KeyValueStore()
    store.apply(make_put_command("l", 1))

    assert store.apply(make_lock_command("l", "a", 1)) == {"ok": True}
    assert store.snapshot() == {"l": 1}


def test_release_retires_owner():
    store = KeyValueStore()
    store.apply(make_lock_command("l", "a", 10))

    gen = store.lease_gen("l", "a")
    assert store.apply(make_release_command("l", "a", gen)) == {"ok": True}

    assert store.apply(make_release_command("l", "a", gen)) == {"error": "owner_retired"}
    assert store.apply(make_lock_command("l", "a", 10)) == {"error": "owner_retired"}
    assert store.apply(make_lock_command("l", "b", 10)) == {"ok": True}


def test_release_of_foreign_or_missing_lease():
    store = KeyValueStore()
    assert store.apply(make_release_command("l", "a", None)) == {"error": "owner_retired"}

    store.apply(make_lock_command("l", "a", 10))
    assert store.apply(make_release_command("l", "b", None)) == {"error": "owner_retired"}


def test_release_after_renew_reports_changed_version():
    """Как unlock в книге: снимаем только ту версию аренды, которую видели."""
    store = KeyValueStore()
    store.apply(make_lock_command("l", "a", 10))
    stale_gen = store.lease_gen("l", "a")
    store.apply(make_lock_command("l", "a", 10))

    assert store.apply(make_release_command("l", "a", stale_gen)) == {"error": "lease_changed"}
    assert store.lease_gen("l", "a") is not None


def test_expiry_is_decided_by_log_not_by_clock():
    clock = FakeClock()
    store = KeyValueStore(clock=clock)
    store.apply(make_lock_command("l", "a", 10))
    gen = store.lease_gen("l", "a")

    assert store.expired_lease_gen("l") is None
    clock.now += 10
    assert store.expired_lease_gen("l") == gen
    # Пока expire не применён, аренда в логе действует
    assert store.apply(make_lock_command("l", "b", 10)) == {"error": "lease_held"}

    assert store.apply(make_expire_command("l", gen)) == {"ok": True}
    assert store.apply(make_lock_command("l", "a", 10)) == {"error": "owner_retired"}
    assert store.apply(make_lock_command("l", "b", 10)) == {"ok": True}


def test_stale_expire_is_ignored_after_renew():
    store = KeyValueStore()
    store.apply(make_lock_command("l", "a", 10))
    stale_gen = store.lease_gen("l", "a")
    store.apply(make_lock_command("l", "a", 10))

    store.apply(make_expire_command("l", stale_gen))

    assert store.lease_gen("l", "a") is not None


def test_lease_deadline_counts_from_apply_time():
    """Нода, применившая захват позже (фолловер, рестарт), считает дедлайн от своего применения."""
    clock = FakeClock()
    store = KeyValueStore(clock=clock)
    clock.now = 500.0
    store.apply(make_lock_command("l", "a", 10))

    clock.now = 509.0
    assert store.expired_lease_gen("l") is None
    clock.now = 510.0
    assert store.expired_lease_gen("l") is not None


# ---------- Применение закоммиченных записей ----------

async def test_follower_applies_only_committed_entries(make_node):
    node = make_node()
    node.state_machine = KeyValueStore()
    entries = [{"term": 1, "command": make_put_command("k", i)} for i in range(3)]

    await node.handle_append_entries(term=1, leader_id="n2", entries=entries, leader_commit=2)

    assert node.state_machine.get("k") == 1  # третья запись ещё не закоммичена
    await node.handle_append_entries(term=1, leader_id="n2", prev_log_index=3, prev_log_term=1,
                                     leader_commit=3)
    assert node.state_machine.get("k") == 2


async def test_bad_command_does_not_stop_applying(make_node):
    node = make_node()
    node.state_machine = KeyValueStore()
    entries = [{"term": 1, "command": "garbage"}, {"term": 1, "command": make_put_command("k", 1)}]

    await node.handle_append_entries(term=1, leader_id="n2", entries=entries, leader_commit=2)

    assert node.last_applied == 2
    assert node.state_machine.get("k") == 1


async def test_leader_applies_after_majority(make_node):
    node = make_node()
    node.state_machine = KeyValueStore()
    await become_leader(node)
    node.rpc_client.append_handler = ack

    index, term = await node.append_command(make_put_command("k", "v"))
    assert await node.wait_for_commit(index, term, timeout=1.0)

    assert node.state_machine.get("k") == "v"
    assert node.user_commands() == [make_put_command("k", "v")]  # no-op не попадает


# ---------- ReadIndex ----------

async def test_read_barrier_on_follower_raises(make_node):
    node = make_node()
    await node.handle_append_entries(term=1, leader_id="n2")

    with pytest.raises(NotLeaderError) as exc:
        await node.read_barrier(timeout=1.0)
    assert exc.value.leader_id == "n2"


async def test_read_barrier_confirms_leadership_with_majority(make_node):
    node = make_node()
    await become_leader(node)
    acked = set()

    def ack_from_n2(url, payload):
        if url.endswith("n2"):
            acked.add(url)
            return ack(url, payload)
        return None  # n3 недоступна — кворум 2 из 3 всё равно есть

    node.rpc_client.append_handler = ack_from_n2

    read_index = await node.read_barrier(timeout=1.0)

    assert read_index == node.commit_index == 1  # no-op лидера
    assert acked


async def test_read_barrier_waits_for_commit_in_current_term(make_node):
    node = make_node()
    await become_leader(node)  # no-op ещё не закоммичен: пиры молчат

    read = asyncio.create_task(node.read_barrier(timeout=2.0))
    await asyncio.sleep(0.1)
    assert not read.done()

    node.rpc_client.append_handler = ack
    assert await read == 1


async def test_read_barrier_ignores_acks_sent_before_read(make_node):
    """Подтверждения, полученные до начала чтения, не доказывают, что мы всё ещё лидер."""
    node = make_node()
    await become_leader(node)
    node.rpc_client.append_handler = ack
    await node.read_barrier(timeout=1.0)

    node.rpc_client.append_handler = lambda url, payload: None  # пиры пропали

    with pytest.raises(TimeoutError):
        await node.read_barrier(timeout=0.2)


async def test_read_barrier_fails_when_leader_steps_down(make_node):
    node = make_node()
    await become_leader(node)

    read = asyncio.create_task(node.read_barrier(timeout=2.0))
    await asyncio.sleep(0.05)
    await node.handle_append_entries(term=node.current_term + 1, leader_id="n3")

    with pytest.raises(NotLeaderError) as exc:
        await read
    assert exc.value.leader_id == "n3"


async def test_single_node_cluster_reads_immediately(make_node):
    node = make_node(peer_ids=())
    await node._start_election()

    assert await node.read_barrier(timeout=0.1) == 1


async def test_partitioned_old_leader_cannot_serve_reads(local_cluster):
    cluster = await local_cluster(3)
    old = await cluster.wait_for_leader()

    cluster.network.isolate(old.id)
    new = await cluster.wait_for_leader(among=cluster.others(old))
    index, term = await new.append_command(make_put_command("k", "fresh"))
    assert await new.wait_for_commit(index, term, timeout=2.0)

    # Старый лидер ещё считает себя лидером, но подтвердить это не может — устаревшего чтения нет
    assert old.role == Role.LEADER
    with pytest.raises(TimeoutError):
        await old.read_barrier(timeout=0.3)

    cluster.network.heal()
    await wait_until(lambda: old.role == Role.FOLLOWER)
    assert await new.read_barrier(timeout=1.0) >= index


# ---------- Результаты применения и готовность лидера ----------

async def test_take_result_returns_apply_result_of_tracked_entry(make_node):
    node = make_node()
    node.state_machine = KeyValueStore()
    await become_leader(node)
    node.rpc_client.append_handler = ack

    untracked, _ = await node.append_command(make_put_command("k", 1))
    index, term = await node.append_command(make_cas_command("k", 2, 3), track_result=True)
    assert await node.wait_for_commit(index, term, timeout=1.0)

    assert node.take_result(index) == {"error": "mismatch"}
    assert node.take_result(index) is None  # забирается один раз
    assert node.take_result(untracked) is None
    assert node._results == {}


async def test_take_result_before_commit_is_none(make_node):
    node = make_node()
    node.state_machine = KeyValueStore()
    await become_leader(node)  # пиры молчат - ничего не коммитится

    index, _ = await node.append_command(make_put_command("k", 1), track_result=True)

    assert node.take_result(index) is None
    assert node._results == {}


async def test_wait_leader_ready_waits_for_noop_commit(make_node):
    node = make_node()
    await become_leader(node)

    ready = asyncio.create_task(node.wait_leader_ready(timeout=2.0))
    await asyncio.sleep(0.1)
    assert not ready.done()

    node.rpc_client.append_handler = ack
    await ready


async def test_wait_leader_ready_on_follower_raises(make_node):
    node = make_node()
    await node.handle_append_entries(term=1, leader_id="n2")

    with pytest.raises(NotLeaderError):
        await node.wait_leader_ready(timeout=1.0)


async def test_lock_safety_across_leader_change(local_cluster):
    """Аренда, выданная старым лидером, действует и на новом: дедлайн считается от применения."""
    cluster = await local_cluster(3)
    old = await cluster.wait_for_leader()
    for n in cluster.nodes.values():
        n.state_machine = KeyValueStore()

    index, term = await old.append_command(make_lock_command("l", "a", 30), track_result=True)
    assert await old.wait_for_commit(index, term, timeout=2.0)
    assert old.take_result(index) == {"ok": True}

    cluster.network.isolate(old.id)
    new = await cluster.wait_for_leader(among=cluster.others(old))
    await new.wait_leader_ready(timeout=2.0)

    assert new.state_machine.lease_gen("l", "a") is not None
    assert new.state_machine.expired_lease_gen("l") is None
    index, term = await new.append_command(make_lock_command("l", "b", 30), track_result=True)
    assert await new.wait_for_commit(index, term, timeout=2.0)
    assert new.take_result(index) == {"error": "lease_held"}
