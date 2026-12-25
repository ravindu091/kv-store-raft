"""Unit tests for M3 atomic durable Storage."""

from __future__ import annotations

from pathlib import Path

from node.storage import Storage
from proto import kv_pb2


def test_load_missing_returns_empty_defaults(tmp_path: Path) -> None:
    storage = Storage(tmp_path)
    term, voted_for, log = storage.load()
    assert term == 0
    assert voted_for is None
    assert log == []


def test_save_and_reload_round_trip(tmp_path: Path) -> None:
    storage = Storage(tmp_path)
    entries = [
        kv_pb2.LogEntry(
            term=1,
            command=kv_pb2.Command(op="NOOP", lamport=2),
        ),
        kv_pb2.LogEntry(
            term=2,
            command=kv_pb2.Command(
                op="PUT",
                key="seat",
                value="A",
                client_id="c1",
                seq=7,
                lamport=9,
            ),
        ),
    ]
    storage.save(term=2, voted_for="node3", log=entries)

    reloaded = Storage(tmp_path)
    term, voted_for, log = reloaded.load()
    assert term == 2
    assert voted_for == "node3"
    assert len(log) == 2
    assert log[0].term == 1
    assert log[0].command.op == "NOOP"
    assert log[1].term == 2
    assert log[1].command.key == "seat"
    assert log[1].command.value == "A"
    assert log[1].command.client_id == "c1"
    assert log[1].command.seq == 7
    assert log[1].command.lamport == 9


def test_overwrite_leaves_no_temp_files(tmp_path: Path) -> None:
    storage = Storage(tmp_path)
    storage.save(1, "node1", [])
    storage.save(3, None, [kv_pb2.LogEntry(term=3, command=kv_pb2.Command(op="PUT", key="k", value="v"))])
    leftovers = [p.name for p in tmp_path.iterdir() if p.name.endswith(".tmp")]
    assert leftovers == []
    term, voted_for, log = storage.load()
    assert term == 3
    assert voted_for is None
    assert len(log) == 1
