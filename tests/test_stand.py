"""Помощник для стенда: разбор сообщения бота и логов, настройки нод."""
from stand import (agreed_leader, blocked_python, links_complete, node_env, opened_ports, parse_access,
                   parse_instruction)

PORTS = [8001, 8002, 8003]
MESSAGE = """
Узел 1
Свой адрес: 10.0.0.97:8001 · ID 8001
Исходящие соединения:
  к ID 8002 → 10.0.0.104:22312
  к ID 8003 → 10.0.0.104:22313
Пример для reference_raft:
python main.py --self-ip 10.0.0.97 --self-port 8001 --peer-endpoints 8002=10.0.0.104:22312

Узел 2
Свой адрес: 10.0.0.97:8002 · ID 8002
  к ID 8001 → 10.0.0.104:22321
  к ID 8003 → 10.0.0.104:22323

Узел 3
Свой адрес: 10.0.0.97:8003 · ID 8003
  к ID 8001 → 10.0.0.104:22331
  к ID 8002 → 10.0.0.104:22332
"""


def test_parse_instruction():
    own, links = parse_instruction(MESSAGE)

    assert own == {"10.0.0.97"}
    assert links == {8001: {8002: "10.0.0.104:22312", 8003: "10.0.0.104:22313"},
                     8002: {8001: "10.0.0.104:22321", 8003: "10.0.0.104:22323"},
                     8003: {8001: "10.0.0.104:22331", 8002: "10.0.0.104:22332"}}
    assert links_complete(links, PORTS)


def test_partial_instruction_is_incomplete():
    for text in ("", "случайный текст", MESSAGE.split("Узел 3")[0]):
        assert not links_complete(parse_instruction(text)[1], PORTS)


def test_node_env():
    direct = node_env(8001, PORTS, "10.0.0.97", None)
    assert direct["PORT"] == direct["API_PORT"] == direct["NODE_ID"] == "8001"
    assert direct["PEERS"] == "8002=http://127.0.0.1:8002,8003=http://127.0.0.1:8003"
    assert direct["PEER_API"] == "8002=http://10.0.0.97:8002,8003=http://10.0.0.97:8003"

    proxied = node_env(8002, PORTS, "10.0.0.97", parse_instruction(MESSAGE)[1])
    assert proxied["PEERS"] == "8001=http://10.0.0.104:22321,8003=http://10.0.0.104:22323"
    assert "RPC_TIMEOUT" not in direct and float(proxied["RPC_TIMEOUT"]) < float(proxied["ELECTION_TIMEOUT_MIN"])
    assert proxied["PEER_API"] == "8001=http://10.0.0.97:8001,8003=http://10.0.0.97:8003"


def test_parse_access():
    line = '[INFO] 10.0.0.104 "GET /query?key=a HTTP/1.1" 307 0.001s'
    assert parse_access(line) == ("10.0.0.104", "GET", "/query?key=a", 307)
    assert parse_access("[INFO] became leader") is None


def test_agreed_leader():
    def view(id_, role, term=2):
        return {"id": id_, "role": role, "term": term, "leader_id": "8001"}

    good = {8001: view("8001", "leader"), 8002: view("8002", "follower")}
    assert agreed_leader(good, 2) == ("8001", 2)
    assert agreed_leader(good, 3) is None  # одна нода не отвечает
    assert agreed_leader({**good, 8002: view("8002", "candidate", 3)}, 2) is None


def test_firewall_rules_from_registry():
    allow = "v2.30|Action=Allow|Active=TRUE|Dir=In|Protocol=6|"
    assert opened_ports([allow + "LPort2_10=8001-8003|LPort2_10=9001-9003|Name=RAFT|"]) == {
        8001, 8002, 8003, 9001, 9002, 9003}
    assert opened_ports([allow + "LPort=8001|LPort=8002|Name=RAFT|"]) == {8001, 8002}
    # Чужое, выключенное и действующее только в одном профиле правила не считаются
    assert opened_ports([allow + "LPort=8001|Name=Other|", allow + "Profile=Private|LPort=8001|Name=RAFT|",
                         allow.replace("TRUE", "FALSE") + "LPort=8001|Name=RAFT|"]) == set()

    block = r"v2.30|Action=Block|Active=TRUE|Dir=In|Protocol=6|Profile=Public|App=C:\Python\python.exe|Name=python.exe|"
    assert blocked_python([block, allow + "LPort=8001|Name=RAFT|"]) == [r"C:\Python\python.exe"]
