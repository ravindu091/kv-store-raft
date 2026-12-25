"""Unit tests for M4 KVStore state machine and duplicate suppression."""

from __future__ import annotations

from node.kvstore import KVStore
from proto import kv_pb2


def test_put_get_and_not_found() -> None:
    store = KVStore()
    r = store.apply(kv_pb2.Command(op="GET", key="missing", client_id="c1", seq=1))
    assert not r.ok
    assert r.error == "NOT_FOUND"

    r_put = store.apply(kv_pb2.Command(op="PUT", key="seat", value="A", client_id="c1", seq=2))
    assert r_put.ok
    assert r_put.value == "A"

    r_get = store.apply(kv_pb2.Command(op="GET", key="seat", client_id="c1", seq=3))
    assert r_get.ok
    assert r_get.value == "A"

    r_stale = store.read("seat")
    assert r_stale.ok
    assert r_stale.value == "A"


def test_cas_semantics_and_conflict() -> None:
    store = KVStore()
    # Create-if-absent when expected is empty
    c1 = store.apply(kv_pb2.Command(op="CAS", key="seat", expected="", value="c1", client_id="c1", seq=1))
    assert c1.ok
    assert c1.value == "c1"

    # Competing CAS with stale expected value fails
    c2 = store.apply(kv_pb2.Command(op="CAS", key="seat", expected="", value="c2", client_id="c2", seq=1))
    assert not c2.ok
    assert c2.error == "CAS_MISMATCH"
    assert c2.value == "c1"

    # Matching CAS succeeds
    c3 = store.apply(kv_pb2.Command(op="CAS", key="seat", expected="c1", value="c2", client_id="c2", seq=2))
    assert c3.ok
    assert c3.value == "c2"


def test_duplicate_suppression_returns_saved_result() -> None:
    store = KVStore()
    cmd1 = kv_pb2.Command(op="CAS", key="seat", expected="", value="A", client_id="c1", seq=1)
    first = store.apply(cmd1)
    assert first.ok
    assert first.value == "A"

    # Modify key via another client
    store.apply(kv_pb2.Command(op="PUT", key="seat", value="B", client_id="c2", seq=1))

    # Retry of (c1, seq=1) must return saved result (ok=True, value="A"), not overwrite with A or fail
    retry = store.apply(cmd1)
    assert retry.ok
    assert retry.value == "A"
    assert store.read("seat").value == "B"


def test_noop_does_not_change_state() -> None:
    store = KVStore()
    r = store.apply(kv_pb2.Command(op="NOOP"))
    assert r.ok
    assert store.snapshot() == {}
