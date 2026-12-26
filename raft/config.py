import os
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Config:
    node_id: str
    host: str
    port: int
    peers: dict[str, str]  # {node_id: "http://host:port"}

    election_timeout_min: float = 0.500
    election_timeout_max: float = 0.800
    heartbeat_interval: float = 0.050
    rpc_timeout: float = 0.100
    # Раз в сколько секунд обновлять соединение с пиром (None - держать открытым). Toxiproxy учитывает
    # байты при закрытии соединения: вечное соединение выглядит для него как отсутствие трафика
    rpc_connection_lifetime: Optional[float] = None

    # Сколько записей лидер шлёт пиру в одном AppendEntries
    max_entries_per_rpc: int = 64
    # И сколько байт: одна запись крупнее этого предела уходит отдельным запросом
    max_bytes_per_rpc: int = 1024 * 1024
    # Сколько клиентский запрос ждёт коммита записи (или подтверждения лидерства при чтении), прежде чем ответить 504
    commit_timeout: float = 2.0

    # Порт клиентского REST API (query/log/status); по умолчанию port + 1000.
    # Равен port - RPC и клиентский API работают на одном порту
    api_port: Optional[int] = None
    # Адреса клиентского API пиров для Location в 307: {node_id: "http://host:port"}.
    # Не задан - хост из peers и порт + 1000 (см. client_api.leader_location)
    peer_api_urls: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.api_port is None:
            self.api_port = self.port + 1000

    @classmethod
    def from_env(cls) -> "Config":
        node_id = os.environ["NODE_ID"]
        host = os.environ.get("HOST", "127.0.0.1")
        port = int(os.environ["PORT"])
        api_port_raw = os.environ.get("API_PORT")
        api_port = int(api_port_raw) if api_port_raw else None
        # Таймауты Raft в секундах: на сети с задержками (прокси, Wi-Fi) значения по умолчанию малы
        timings = {name: float(os.environ[name.upper()])
                   for name in ("election_timeout_min", "election_timeout_max", "heartbeat_interval", "rpc_timeout",
                                "rpc_connection_lifetime")
                   if os.environ.get(name.upper())}

        return cls(
            node_id=node_id,
            host=host,
            port=port,
            peers=parse_peers(os.environ.get("PEERS", "")),
            api_port=api_port,
            peer_api_urls=parse_peers(os.environ.get("PEER_API", "")),
            **timings,
        )


def parse_peers(raw: str) -> dict[str, str]:
    """PEERS="node2=http://127.0.0.1:8002,node3=http://127.0.0.1:8003" -> dict."""
    peers = {}
    for item in raw.split(","):
        if not item.strip():
            continue
        pid, addr = item.split("=", 1)
        peers[pid.strip()] = addr.strip()
    return peers
