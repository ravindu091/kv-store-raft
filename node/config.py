"""Node configuration loaded from environment variables (M3)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


DEFAULT_CLIENT_NODES: dict[str, str] = {
    "node1": "localhost:5001",
    "node2": "localhost:5002",
    "node3": "localhost:5003",
    "node4": "localhost:5004",
    "node5": "localhost:5005",
}


def parse_peers(raw: str) -> dict[str, str]:
    """Parse 'node1=host1:port,node2=host2:port' into {node_id: addr}."""
    peers: dict[str, str] = {}
    if not raw.strip():
        return peers
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"Invalid PEERS entry (expected id=host:port): {item!r}")
        node_id, addr = item.split("=", 1)
        peers[node_id.strip()] = addr.strip()
    return peers


@dataclass(frozen=True)
class NodeConfig:
    node_id: str
    listen_port: int = 5000
    peers: dict[str, str] = field(default_factory=dict)
    data_dir: str = "./data"
    heartbeat_ms: int = 100
    election_min_ms: int = 500
    election_max_ms: int = 1000
    rpc_timeout_ms: int = 200
    event_buffer_size: int = 5000

    @property
    def peer_ids(self) -> list[str]:
        """Return IDs of all other nodes in the cluster."""
        return [pid for pid in sorted(self.peers) if pid != self.node_id]

    @property
    def cluster_size(self) -> int:
        return len(self.peers) if self.node_id in self.peers else len(self.peers) + 1

    @property
    def majority(self) -> int:
        return self.cluster_size // 2 + 1

    @classmethod
    def from_env(cls) -> NodeConfig:
        node_id = os.environ.get("NODE_ID", "node1").strip()
        listen_port = int(os.environ.get("LISTEN_PORT", "5000"))
        peers = parse_peers(os.environ.get("PEERS", ""))
        if not peers:
            peers = {node_id: f"localhost:{listen_port}"}
        data_dir = os.environ.get("DATA_DIR", f"./data/{node_id}").strip()
        return cls(
            node_id=node_id,
            listen_port=listen_port,
            peers=peers,
            data_dir=data_dir,
            heartbeat_ms=int(os.environ.get("HEARTBEAT_MS", "100")),
            election_min_ms=int(os.environ.get("ELECTION_MIN_MS", "500")),
            election_max_ms=int(os.environ.get("ELECTION_MAX_MS", "1000")),
            rpc_timeout_ms=int(os.environ.get("RPC_TIMEOUT_MS", "200")),
            event_buffer_size=int(os.environ.get("EVENT_BUFFER_SIZE", "5000")),
        )
