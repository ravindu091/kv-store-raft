"""Unit tests for M1 LamportClock and EventLog."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from node.clock import LamportClock
from node.events import EventLog


def test_lamport_tick_and_update() -> None:
    a = LamportClock()
    b = LamportClock()

    assert a.value == 0
    assert a.tick() == 1
    assert a.tick() == 2

    # b receives message with timestamp 2 -> max(0, 2) + 1 = 3
    assert b.update(2) == 3
    # Local event on b -> 4
    assert b.tick() == 4
    # Receiving an older timestamp still advances strictly by +1
    assert b.update(1) == 5


def test_lamport_rejects_negative_initial() -> None:
    with pytest.raises(ValueError):
        LamportClock(-1)


def test_lamport_total_order_tie_break() -> None:
    c1 = LamportClock(5)
    c2 = LamportClock(5)
    assert c1.key("node1") < c2.key("node2")


def test_event_log_since_and_total_order(tmp_path: Path) -> None:
    clock = LamportClock()
    offset = {"val": 5.0}
    log_file = tmp_path / "events.jsonl"
    log = EventLog(
        node_id="node1",
        clock=clock,
        time_fn=lambda: 100.0 + offset["val"],
        offset_fn=lambda: offset["val"],
        max_events=10,
        log_path=log_file,
    )

    e1 = log.emit("send", tick=True, to="node2")
    assert e1["seq"] == 1
    assert e1["lamport"] == 1
    assert e1["clock_offset_s"] == 5.0
    assert e1["wall_time"] == 105.0

    offset["val"] = -2.0
    e2 = log.emit("recv", lamport=clock.update(7), from_node="node2")
    assert e2["seq"] == 2
    assert e2["lamport"] == 8
    assert e2["wall_time"] == 98.0

    lines, last = log.since(0)
    assert last == 2
    assert len(lines) == 2

    lines_after, last_after = log.since(1)
    assert last_after == 2
    assert len(lines_after) == 1
    parsed = json.loads(lines_after[0])
    assert parsed["kind"] == "recv"

    assert log_file.exists()
    assert len(log_file.read_text(encoding="utf-8").splitlines()) == 2

    ordered = EventLog.sort_total_order([
        {"node_id": "node2", "lamport": 3, "seq": 1},
        {"node_id": "node1", "lamport": 3, "seq": 2},
        {"node_id": "node3", "lamport": 1, "seq": 1},
    ])
    assert [(e["lamport"], e["node_id"]) for e in ordered] == [
        (1, "node3"),
        (3, "node1"),
        (3, "node2"),
    ]


def test_event_log_bounded_buffer() -> None:
    log = EventLog("node1", LamportClock(), max_events=3)
    for i in range(5):
        log.emit("ev", tick=True, i=i)
    lines, last = log.since(0)
    assert last == 5
    assert len(lines) == 3
    assert [json.loads(line)["seq"] for line in lines] == [3, 4, 5]
