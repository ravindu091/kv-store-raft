"""Atomic durable storage for Raft term, vote, and log (M3)."""

from __future__ import annotations

import base64
import json
import os
from pathlib import Path

from proto import kv_pb2


class Storage:
    """Persists (term, voted_for, log) atomically via temp file + fsync + replace."""

    def __init__(self, data_dir: str | Path, filename: str = "raft_state.json") -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.path = self.data_dir / filename

    def save(self, term: int, voted_for: str | None, log: list[kv_pb2.LogEntry]) -> None:
        payload = {
            "term": int(term),
            "voted_for": voted_for,
            "log": [
                {
                    "term": int(entry.term),
                    "entry_b64": base64.b64encode(entry.SerializeToString()).decode("ascii"),
                }
                for entry in log
            ],
        }
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")

        tmp_path = self.data_dir / f".{self.path.name}.{os.getpid()}.tmp"
        with tmp_path.open("wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())

        os.replace(tmp_path, self.path)
        self._fsync_dir()

    def load(self) -> tuple[int, str | None, list[kv_pb2.LogEntry]]:
        if not self.path.exists():
            return 0, None, []

        raw = self.path.read_text(encoding="utf-8")
        payload = json.loads(raw)
        term = int(payload.get("term", 0))
        voted_for = payload.get("voted_for")
        entries: list[kv_pb2.LogEntry] = []
        for item in payload.get("log", []):
            entry = kv_pb2.LogEntry()
            entry.ParseFromString(base64.b64decode(item["entry_b64"]))
            entries.append(entry)
        return term, voted_for, entries

    def _fsync_dir(self) -> None:
        if os.name == "nt":
            return
        try:
            dir_fd = os.open(str(self.data_dir), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass
