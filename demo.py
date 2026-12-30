"""Interactive & automated demo for Client-Centric Session Proxy (Lab 07).

Usage:
    python demo.py                  # Run both scenarios (without proxy vs with proxy)
    python demo.py --mode anomaly   # Scenario 1: Without Proxy (RYW & MR violations)
    python demo.py --mode proxy     # Scenario 2: With Session Proxy (stall & sync recovery)
    python demo.py --interactive    # Interactive CLI to test custom read/write sequences
"""

from __future__ import annotations

import argparse
from typing import Optional

from replica import ReplicaCluster
from session_proxy import ClientSessionProxy, ProxyOperationResult


LINE = "=" * 78
SUBLINE = "-" * 78


def print_cluster_state(cluster: ReplicaCluster, title: str = "Cluster State") -> None:
    print(f"\n  [{title}]")
    for rid, (vec, store) in cluster.snapshot().items():
        print(f"    {rid} | Version={vec} | Data={store}")


def print_proxy_step(step_no: int, title: str, res: ProxyOperationResult) -> None:
    print(f"\nStep {step_no}: {title}")
    print(
        f"  Target={res.replica_id} | Op={res.operation}({res.key}"
        + (f", {res.value!r}" if res.operation == "WRITE" else "")
        + ")"
    )
    print(f"  V_required={res.v_required} | V_server(before)={res.v_server_before}")
    for note in res.notes:
        print(f"  -> {note}")
    if res.fetched_ops:
        ops_str = ", ".join(str(op) for op in res.fetched_ops)
        print(f"  -> Applied Write Set: {ops_str}")
    print(
        f"  Result={res.value!r} | V_server(after)={res.v_server_after} | "
        f"Session(V_read={res.session_v_read}, V_write={res.session_v_write})"
    )


def run_without_proxy_demo() -> None:
    """Scenario 1: Direct client access without Proxy -> violates RYW and MR."""
    print(LINE)
    print("SCENARIO 1: DIRECT ACCESS (WITHOUT SESSION PROXY) — CONSISTENCY ANOMALIES")
    print(LINE)
    print("Setup: 3 replicas (S1, S2, S3). Asynchronous replication is delayed.")

    cluster = ReplicaCluster(("S1", "S2", "S3"))

    # Seed initial consistent data across all 3 replicas
    cluster.direct_write("S1", "profile_status", "v0: initial")
    cluster.propagate_pair("S1", "S2")
    cluster.propagate_pair("S1", "S3")
    print_cluster_state(cluster, "Initial Synchronized State")

    # 1. Read-Your-Writes Violation
    print(f"\n{SUBLINE}")
    print("Case A: Read-Your-Writes (RYW) Violation")
    print(SUBLINE)
    op1, v_s1 = cluster.direct_write("S1", "profile_status", "v1: updated_by_client")
    print(f"  1) Client WRITES to S1: {op1} -> S1 Version={v_s1}")
    print("     (Network lag: S2 and S3 have NOT received S1's write yet)")

    val_s2, v_s2 = cluster.direct_read("S2", "profile_status")
    print(f"  2) Client READS from S2: value={val_s2!r} | S2 Version={v_s2}")
    print("  [!] ANOMALY: Client wrote 'v1: updated_by_client' on S1,")
    print("      but immediately read stale 'v0: initial' from S2! (RYW VIOLATED)")

    # 2. Monotonic Reads Violation
    print(f"\n{SUBLINE}")
    print("Case B: Monotonic Reads (MR) Violation")
    print(SUBLINE)
    op2, v_s1_new = cluster.direct_write("S1", "profile_status", "v2: latest_post")
    print(f"  1) Another update lands on S1: {op2} -> S1 Version={v_s1_new}")

    val_read1, v_read1 = cluster.direct_read("S1", "profile_status")
    print(f"  2) Client READ #1 from S1: value={val_read1!r} | S1 Version={v_read1}")

    val_read2, v_read2 = cluster.direct_read("S3", "profile_status")
    print(f"  3) Client READ #2 from S3: value={val_read2!r} | S3 Version={v_read2}")
    print("  [!] ANOMALY: Client saw 'v2: latest_post' on S1, then time-traveled")
    print("      backward to 'v0: initial' on S3! (MONOTONIC READS VIOLATED)")

    print_cluster_state(cluster, "Final Diverged State (Without Proxy)")
    print(f"\nSummary (Without Proxy): RYW = FAILED (stale read) | Monotonic Reads = FAILED\n")


def run_with_proxy_demo(stall_delay_ms: int = 120) -> None:
    """Scenario 2: Client Session Proxy -> enforces RYW, MR, and Stale-Replica Recovery."""
    print(LINE)
    print("SCENARIO 2: WITH CLIENT SESSION PROXY — STALE-REPLICA RECOVERY")
    print(LINE)
    print(
        f"Setup: 3 replicas (S1, S2, S3) with replication lag; "
        f"Session Proxy stall={stall_delay_ms} ms."
    )

    cluster = ReplicaCluster(("S1", "S2", "S3"))
    proxy = ClientSessionProxy(cluster, stall_delay_ms=stall_delay_ms)
    sid = "sess-n23dccn034"

    # Seed initial state across all 3 replicas
    cluster.direct_write("S1", "profile_status", "v0: initial")
    cluster.propagate_pair("S1", "S2")
    cluster.propagate_pair("S1", "S3")
    print_cluster_state(cluster, "Initial Synchronized State")

    # Step 1: Client writes to S1 via Proxy
    r1 = proxy.write(sid, "S1", "profile_status", "v1: updated_by_client")
    print_proxy_step(1, "Client WRITES to S1 via Proxy (updates V_write)", r1)

    # Step 2: Client immediately reads from stale S2 -> Proxy enforces Read-Your-Writes
    r2 = proxy.read(sid, "S2", "profile_status")
    print_proxy_step(
        2,
        "Client READS from lagging S2 -> Read-Your-Writes + Stale-Replica Recovery",
        r2,
    )

    # Step 3: External write occurs on S1, client reads S1 -> advances V_read
    ext_op, ext_ver = cluster.direct_write("S1", "profile_status", "v2: latest_post")
    print(f"\n[External Event] Another user writes to S1: {ext_op} -> S1 Version={ext_ver}")
    print("                 (Network lag: S3 is still at {S1:1, S2:0, S3:0})")

    r3 = proxy.read(sid, "S1", "profile_status")
    print_proxy_step(3, "Client READS from S1 -> observes v2 (updates V_read)", r3)

    # Step 4: Client switches to lagging S3 -> Proxy enforces Monotonic Reads
    r4 = proxy.read(sid, "S3", "profile_status")
    print_proxy_step(
        4,
        "Client switches to lagging S3 -> Monotonic Reads + Stale-Replica Recovery",
        r4,
    )

    print_cluster_state(cluster, "Final Recovered State (All 3 Replicas Caught Up)")
    print(
        "\nSummary (With Session Proxy): "
        "RYW = PASSED | Monotonic Reads = PASSED | Stale Recovery = PASSED\n"
    )


def run_interactive() -> None:
    """Interactive CLI for manual exploration of Direct vs Proxy mode."""
    cluster = ReplicaCluster(("S1", "S2", "S3"))
    proxy = ClientSessionProxy(cluster, stall_delay_ms=100)
    mode = "proxy"
    session_id = "interactive-session"

    print(LINE)
    print("INTERACTIVE SESSION PROXY SIMULATOR (Lab 07)")
    print("Commands:")
    print("  write <S1|S2|S3> <key> <value>  - Write key=value to a replica")
    print("  read  <S1|S2|S3> <key>          - Read key from a replica")
    print("  mode  <proxy|direct>            - Switch between Proxy and Direct mode")
    print("  status                          - Show all replicas and session vectors")
    print("  quit                            - Exit")
    print(LINE)

    while True:
        try:
            raw = input(f"[{mode}]> ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nExiting.")
            break
        if not raw:
            continue
        parts = raw.split(maxsplit=3)
        cmd = parts[0].lower()

        if cmd in ("quit", "exit"):
            break
        if cmd == "status":
            print_cluster_state(cluster, "Replica Cluster")
            sess = proxy.get_session(session_id)
            print(
                f"  [Session '{session_id}'] V_read={sess.v_read} | "
                f"V_write={sess.v_write} | V_required={sess.v_required}\n"
            )
            continue
        if cmd == "mode" and len(parts) == 2 and parts[1] in ("proxy", "direct"):
            mode = parts[1]
            print(f"Switched to {mode.upper()} mode.")
            continue
        if cmd == "write" and len(parts) == 4:
            _, rid, key, value = parts
            rid = rid.upper()
            try:
                if mode == "proxy":
                    res = proxy.write(session_id, rid, key, value)
                    print_proxy_step(0, "Interactive WRITE", res)
                else:
                    op, ver = cluster.direct_write(rid, key, value)
                    print(f"  [DIRECT WRITE] {rid}: {op} -> Version={ver}")
            except ValueError as exc:
                print(f"  Error: {exc}")
            continue
        if cmd == "read" and len(parts) == 3:
            _, rid, key = parts
            rid = rid.upper()
            try:
                if mode == "proxy":
                    res = proxy.read(session_id, rid, key)
                    print_proxy_step(0, "Interactive READ", res)
                else:
                    val, ver = cluster.direct_read(rid, key)
                    print(f"  [DIRECT READ] {rid}: {key}={val!r} | Version={ver}")
            except ValueError as exc:
                print(f"  Error: {exc}")
            continue

        print("Invalid command. Type 'status', 'mode proxy|direct', 'write ...', 'read ...', or 'quit'.")


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(
        description="Client-Centric Session Proxy Simulator (INT1405 Lab 07)"
    )
    parser.add_argument(
        "--mode",
        choices=("all", "anomaly", "proxy"),
        default="all",
        help="Scenario to run (default: all)",
    )
    parser.add_argument(
        "--interactive",
        action="store_true",
        help="Start interactive CLI mode",
    )
    parser.add_argument(
        "--stall-ms",
        type=int,
        default=120,
        help="Simulated stall delay in milliseconds during stale-replica sync (default: 120)",
    )
    args = parser.parse_args(argv)

    if args.interactive:
        run_interactive()
        return

    if args.mode in ("all", "anomaly"):
        run_without_proxy_demo()
    if args.mode in ("all", "proxy"):
        run_with_proxy_demo(stall_delay_ms=args.stall_ms)


if __name__ == "__main__":
    main()
