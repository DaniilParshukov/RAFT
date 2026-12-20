"""Key-value машина состояний и линеаризуемое чтение (ReadIndex)."""
import asyncio

import pytest

from raft.kv import KeyValueStore, is_put_command, make_put_command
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
