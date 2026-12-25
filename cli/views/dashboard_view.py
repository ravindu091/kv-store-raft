"""Live flicker-free CMD dashboard showing every node's status (all 4 roles)."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import sys
from typing import Any, Mapping

import grpc

from proto import kv_pb2, kv_pb2_grpc


# ANSI codes (enabled cleanly on Windows cmd.exe via VT100 console mode).
RESET = "\x1b[0m"
BOLD = "\x1b[1m"
DIM = "\x1b[2m"
RED = "\x1b[91m"
GREEN = "\x1b[92m"
YELLOW = "\x1b[93m"
BLUE = "\x1b[94m"
MAGENTA = "\x1b[95m"
CYAN = "\x1b[96m"
WHITE = "\x1b[97m"


def _enable_windows_ansi() -> bool:
    """Enable ANSI escape processing in Windows cmd.exe / PowerShell."""
    if os.name != "nt":
        return sys.stdout.isatty()
    try:
        import ctypes

        kernel32 = ctypes.windll.kernel32
        handle = kernel32.GetStdHandle(-11)  # STD_OUTPUT_HANDLE
        mode = ctypes.c_uint32()
        if not kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            return False
        ENABLE_VIRTUAL_TERMINAL_PROCESSING = 0x0004
        return bool(kernel32.SetConsoleMode(handle, mode.value | ENABLE_VIRTUAL_TERMINAL_PROCESSING))
    except Exception:
        return False


def _color(text: str, code: str, use_color: bool) -> str:
    return f"{code}{text}{RESET}" if use_color else text


def _progress_bar(value: int, total: int, width: int = 12) -> str:
    if total <= 0:
        return "[" + "." * width + "]"
    filled = max(0, min(width, int(round((value / total) * width))))
    return "[" + "#" * filled + "." * (width - filled) + "]"


def _format_faults(ev: dict[str, Any]) -> str:
    parts: list[str] = []
    blocked = ev.get("blocked_peers") or []
    if blocked:
        parts.append(f"block={','.join(blocked)}")
    if ev.get("delay_ms", 0):
        parts.append(f"delay={ev['delay_ms']}ms")
    if ev.get("drop_rate", 0.0):
        parts.append(f"drop={ev['drop_rate']:.2f}")
    if ev.get("clock_offset_s", 0.0):
        parts.append(f"skew={ev['clock_offset_s']:+.1f}s")
    return " ".join(parts) if parts else "-"


def _event_color(kind: str) -> str:
    if kind in ("became_leader", "election_start", "vote_granted"):
        return YELLOW
    if kind in ("step_down", "vote_denied"):
        return MAGENTA
    if kind in ("rpc_blocked", "rpc_dropped", "fault_set", "node_stop"):
        return RED
    if kind in ("node_start", "storage_restored", "recovery_complete"):
        return GREEN
    if kind in ("kv_req", "kv_res", "kv_stale_read", "commit", "apply"):
        return CYAN
    return DIM


async def _poll_node(
    node_id: str,
    addr: str,
    after: int,
    timeout_s: float = 0.35,
) -> tuple[dict[str, Any], list[dict[str, Any]], int]:
    try:
        async with grpc.aio.insecure_channel(addr) as ch:
            stub = kv_pb2_grpc.AdminStub(ch)
            st, ev_rep = await asyncio.gather(
                stub.GetStatus(kv_pb2.Empty(), timeout=timeout_s),
                stub.GetEvents(kv_pb2.EventsRequest(after=after), timeout=timeout_s),
            )
            status = {
                "up": True,
                "node_id": st.node_id,
                "role": st.role,
                "term": int(st.term),
                "leader_id": st.leader_id,
                "lamport": int(st.lamport),
                "last_log_index": int(st.last_log_index),
                "commit_index": int(st.commit_index),
                "last_applied": int(st.last_applied),
                "peers": dict(st.peers),
            }
            events = [json.loads(line) for line in ev_rep.json_lines]
            return status, events, int(ev_rep.last)
    except Exception:
        return {"up": False, "node_id": node_id, "role": "DOWN"}, [], after


def render_dashboard(
    statuses: list[dict[str, Any]],
    active_faults: dict[str, str],
    recent_events: list[dict[str, Any]],
    interval_s: float,
    use_color: bool,
    width: int = 96,
) -> str:
    """Render one full frame of the live CMD dashboard as plain ASCII (optionally colored)."""
    lines: list[str] = []
    node_ids = [s["node_id"] for s in statuses]
    up_nodes = [s for s in statuses if s["up"]]
    total = len(statuses)
    up_count = len(up_nodes)
    majority = total // 2 + 1
    has_quorum = up_count >= majority

    leaders_by_term: dict[int, list[str]] = {}
    for s in up_nodes:
        if s["role"] == "leader":
            leaders_by_term.setdefault(s["term"], []).append(s["node_id"])
    split_terms = {t: ns for t, ns in leaders_by_term.items() if len(ns) > 1}

    cur_leader = "-"
    cur_term = max((s["term"] for s in up_nodes), default=0)
    if leaders_by_term:
        top_term = max(leaders_by_term)
        cur_leader = ",".join(leaders_by_term[top_term])
        cur_term = top_term

    max_commit = max((s["commit_index"] for s in up_nodes), default=0)
    now_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    rule = "=" * width
    sep = "-" * width

    # --- Header ---
    lines.append(_color(rule, DIM, use_color))
    title = f"  SCS2314 RAFT KV-STORE LIVE MONITOR   |   {now_str}   |   refresh {interval_s:.1f}s"
    lines.append(_color(title, BOLD + WHITE, use_color))

    up_badge = _color(
        f"{up_count}/{total} UP",
        GREEN + BOLD if up_count == total else (YELLOW + BOLD if has_quorum else RED + BOLD),
        use_color,
    )
    quorum_badge = _color(
        "QUORUM OK" if has_quorum else "NO QUORUM",
        GREEN + BOLD if has_quorum else RED + BOLD,
        use_color,
    )
    leader_badge = _color(
        f"{cur_leader} (term {cur_term})",
        YELLOW + BOLD if cur_leader != "-" else RED + BOLD,
        use_color,
    )
    inv_badge = _color(
        "OK" if not split_terms else f"SPLIT {split_terms}",
        GREEN if not split_terms else RED + BOLD,
        use_color,
    )
    lines.append(
        f"  Nodes: {up_badge}   |   {quorum_badge}   |   Leader: {leader_badge}   |   1-Leader/Term: {inv_badge}"
    )
    lines.append(_color(rule, DIM, use_color))

    # --- Node Table ---
    header = (
        f"  {'NODE':<7} {'STATE':<6} {'ROLE':<10} {'TERM':<5} {'LEADER':<7} "
        f"{'LAMPORT':<8} {'LOG/CMT/APP':<13} {'PROGRESS':<15} {'LAG':<4} {'FAULTS'}"
    )
    lines.append(_color(header, BOLD, use_color))
    lines.append(_color(sep, DIM, use_color))

    for s in statuses:
        nid = s["node_id"]
        faults = active_faults.get(nid, "-")
        if not s["up"]:
            row = (
                f"  {nid:<7} "
                f"{_color('DOWN', RED + BOLD, use_color):<6} "
                f"{_color('OFFLINE', RED, use_color):<10} "
                f"{'-':<5} {'-':<7} {'-':<8} {'-/-/-':<13} "
                f"{_color('[............]', DIM, use_color):<15} {'-':<4} "
                f"{_color('unreachable', RED, use_color)}"
            )
            lines.append(row)
            continue

        role = s["role"].upper()
        if role == "LEADER":
            role_txt = _color(f"{role:<10}", YELLOW + BOLD, use_color)
        elif role == "CANDIDATE":
            role_txt = _color(f"{role:<10}", CYAN + BOLD, use_color)
        else:
            role_txt = _color(f"{role:<10}", BLUE, use_color)

        lag = max(0, max_commit - s["last_applied"])
        lag_txt = _color(f"{lag:<4}", GREEN if lag == 0 else YELLOW + BOLD, use_color)
        lca = f"{s['last_log_index']}/{s['commit_index']}/{s['last_applied']}"
        bar_raw = _progress_bar(s["last_applied"], max_commit, width=12)
        bar_txt = _color(bar_raw, GREEN if lag == 0 else YELLOW, use_color)
        fault_txt = _color(faults, RED + BOLD if faults != "-" else DIM, use_color)
        state_txt = _color(f"{'UP':<6}", GREEN + BOLD, use_color)

        lines.append(
            f"  {nid:<7} {state_txt} {role_txt} {s['term']:<5} "
            f"{(s['leader_id'] or '-'):<7} {s['lamport']:<8} {lca:<13} "
            f"{bar_txt}  {lag_txt} {fault_txt}"
        )

    lines.append(_color(sep, DIM, use_color))

    # --- Compact Peer Matrix (leader->follower heartbeat view) ---
    col_hdr = "  PEER MATRIX   " + " ".join(f"{nid:<6}" for nid in node_ids)
    lines.append(_color(col_hdr, BOLD, use_color) + _color("   (+ alive, x no-hb/suspected, ? init, . self)", DIM, use_color))
    for s in statuses:
        nid = s["node_id"]
        cells: list[str] = []
        if not s["up"]:
            cells = [_color(f"{'-':<6}", RED, use_color) for _ in node_ids]
        else:
            for pid in node_ids:
                if pid == nid:
                    cells.append(_color(f"{'.':<6}", DIM, use_color))
                else:
                    pstate = s["peers"].get(pid, "unknown")
                    if pstate == "alive":
                        cells.append(_color(f"{'+':<6}", GREEN + BOLD, use_color))
                    elif pstate == "suspected":
                        cells.append(_color(f"{'x':<6}", YELLOW, use_color))
                    else:
                        cells.append(_color(f"{'?':<6}", DIM, use_color))
        lines.append(f"  {nid:<13} " + " ".join(cells))

    lines.append(_color(sep, DIM, use_color))

    # --- Recent Events (Lamport Total Order) ---
    lines.append(_color("  RECENT EVENTS (sorted by Lamport clock):", BOLD, use_color))
    if not recent_events:
        lines.append(_color("    (waiting for events...)", DIM, use_color))
    else:
        for ev in recent_events:
            kind = str(ev.get("kind", ""))
            wall = dt.datetime.fromtimestamp(float(ev.get("wall_time", 0.0))).strftime("%H:%M:%S.%f")[:-3]
            skip = {"seq", "node_id", "kind", "lamport", "wall_time", "mono_time", "clock_offset_s"}
            detail_items = [f"{k}={v}" for k, v in ev.items() if k not in skip]
            details = " ".join(detail_items)
            if len(details) > 46:
                details = details[:43] + "..."
            ev_line = (
                f"    L={int(ev['lamport']):<5} {ev['node_id']:<6} {wall}  "
                f"{kind:<17} {details}"
            )
            lines.append(_color(ev_line, _event_color(kind), use_color))

    lines.append(_color(rule, DIM, use_color))
    lines.append(_color("  Ctrl+C to exit  |  Use `docker compose stop/start nodeX` or `python -m cli.main fault ...` to test live", DIM, use_color))
    return "\n".join(lines)


async def watch_dashboard(
    nodes: Mapping[str, str],
    interval_s: float = 0.4,
    no_color: bool = False,
    max_ticks: int | None = None,
) -> None:
    """Poll all nodes continuously and render a flicker-free live CMD dashboard."""
    ansi_ok = (not no_color) and _enable_windows_ansi()
    cursors: dict[str, int] = {nid: 0 for nid in sorted(nodes)}
    active_faults: dict[str, str] = {nid: "-" for nid in sorted(nodes)}
    recent_events: list[dict[str, Any]] = []
    ticks = 0

    try:
        while True:
            items = sorted(nodes.items())
            results = await asyncio.gather(
                *[_poll_node(nid, addr, cursors[nid]) for nid, addr in items]
            )

            statuses: list[dict[str, Any]] = []
            for (nid, _), (st, evs, last) in zip(items, results):
                statuses.append(st)
                cursors[nid] = last
                for ev in evs:
                    if ev.get("kind") == "fault_set":
                        active_faults[nid] = _format_faults(ev)
                    recent_events.append(ev)

            # Deduplicate only noisy empty heartbeats (keep meaningful transitions).
            recent_events.sort(
                key=lambda e: (int(e["lamport"]), str(e["node_id"]), int(e.get("seq", 0)))
            )
            recent_events = recent_events[-10:]

            frame = render_dashboard(
                statuses=statuses,
                active_faults=active_faults,
                recent_events=recent_events,
                interval_s=interval_s,
                use_color=ansi_ok,
            )

            if max_ticks is None:
                if ansi_ok:
                    sys.stdout.write("\x1b[H\x1b[J" + frame + "\n")
                else:
                    os.system("cls" if os.name == "nt" else "clear")
                    sys.stdout.write(frame + "\n")
                sys.stdout.flush()
            else:
                print(frame)

            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                break
            await asyncio.sleep(interval_s)
    except KeyboardInterrupt:
        print("\nMonitor stopped.")
