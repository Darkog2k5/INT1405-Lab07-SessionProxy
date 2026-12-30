"""Client-Centric Session Proxy enforcing Monotonic Reads & Read-Your-Writes.

Sits between clients and the 3-replica cluster (S1, S2, S3). For each client
session, the proxy maintains:
  - V_read  : highest version vector observed by previous reads in the session
  - V_write : highest version vector produced by previous writes in the session

Before serving a read from replica S_k, the proxy computes:
    V_required = merge(V_read, V_write)
If V_server(S_k) < V_required, the proxy detects a stale replica, stalls the
request, fetches missing write sets from fresher peers, applies them to S_k,
and only then returns the up-to-date value to the client.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import time
from typing import Dict, List, Optional

from replica import ReplicaCluster
from version_vector import VersionVector, WriteOp


@dataclass
class SessionState:
    """Per-client session metadata tracked by the Session Proxy."""

    session_id: str
    v_read: VersionVector
    v_write: VersionVector

    @property
    def v_required(self) -> VersionVector:
        """Combined causal requirement for Monotonic Reads + Read-Your-Writes."""
        return self.v_read.merge(self.v_write)


@dataclass
class ProxyOperationResult:
    """Detailed result and trace of a proxy-mediated read or write."""

    operation: str
    session_id: str
    replica_id: str
    key: str
    value: Optional[str]
    v_required: VersionVector
    v_server_before: VersionVector
    v_server_after: VersionVector
    session_v_read: VersionVector
    session_v_write: VersionVector
    stalled: bool = False
    stall_ms: float = 0.0
    fetched_ops: List[WriteOp] = field(default_factory=list)
    sync_sources: List[str] = field(default_factory=list)
    notes: List[str] = field(default_factory=list)


class StaleReplicaError(RuntimeError):
    """Raised if a stale replica cannot be caught up from any peer."""


class ClientSessionProxy:
    """Session Proxy guaranteeing Monotonic Reads and Read-Your-Writes."""

    def __init__(
        self,
        cluster: ReplicaCluster,
        stall_delay_ms: int = 120,
    ) -> None:
        self.cluster = cluster
        self.stall_delay_ms = stall_delay_ms
        self._sessions: Dict[str, SessionState] = {}

    def get_session(self, session_id: str) -> SessionState:
        if session_id not in self._sessions:
            empty = VersionVector(replicas=self.cluster.replica_ids)
            self._sessions[session_id] = SessionState(
                session_id=session_id,
                v_read=empty.copy(),
                v_write=empty.copy(),
            )
        return self._sessions[session_id]

    def write(
        self,
        session_id: str,
        replica_id: str,
        key: str,
        value: str,
    ) -> ProxyOperationResult:
        """Execute a client write on `replica_id` and advance session V_write."""
        session = self.get_session(session_id)
        node = self.cluster.get_replica(replica_id)
        v_before = node.version.copy()

        op = node.local_write(key, value)
        v_after = node.version.copy()

        # Advance V_write so subsequent reads in this session must see this write.
        session.v_write = session.v_write.merge(v_after)

        return ProxyOperationResult(
            operation="WRITE",
            session_id=session_id,
            replica_id=replica_id,
            key=key,
            value=value,
            v_required=session.v_required,
            v_server_before=v_before,
            v_server_after=v_after,
            session_v_read=session.v_read.copy(),
            session_v_write=session.v_write.copy(),
            notes=[f"Applied {op} on {replica_id}; updated V_write -> {session.v_write}"],
        )

    def read(
        self,
        session_id: str,
        replica_id: str,
        key: str,
    ) -> ProxyOperationResult:
        """Execute a client read with Monotonic Reads & Read-Your-Writes enforcement."""
        session = self.get_session(session_id)
        node = self.cluster.get_replica(replica_id)

        v_required = session.v_required
        v_before = node.version.copy()
        stalled = False
        actual_stall_ms = 0.0
        fetched_ops: List[WriteOp] = []
        sync_sources: List[str] = []
        notes: List[str] = []

        if v_before.is_stale_for(v_required):
            stalled = True
            gaps = v_before.missing_from(v_required)
            gap_desc = ", ".join(
                f"{r}:seq {lo}..{hi}" for r, (lo, hi) in sorted(gaps.items())
            )
            notes.append(
                f"STALE REPLICA DETECTED on {replica_id}: "
                f"V_server={v_before} < V_required={v_required} (missing {gap_desc})"
            )

            start = time.perf_counter()
            if self.stall_delay_ms > 0:
                time.sleep(self.stall_delay_ms / 1000.0)

            ops, sync_sources = self.cluster.fetch_missing_writes(replica_id, v_required)
            fetched_ops = node.apply_write_set(ops)
            actual_stall_ms = (time.perf_counter() - start) * 1000.0

            if node.version.is_stale_for(v_required):
                raise StaleReplicaError(
                    f"Replica {replica_id} remained stale after sync: "
                    f"V_server={node.version}, V_required={v_required}"
                )

            notes.append(
                f"STALL & SYNC COMPLETE ({actual_stall_ms:.1f} ms): "
                f"fetched {len(fetched_ops)} write(s) from {sync_sources} -> "
                f"V_server={node.version}"
            )
        else:
            notes.append(
                f"FRESH REPLICA on {replica_id}: V_server={v_before} >= V_required={v_required}"
            )

        value, v_after = node.local_read(key)

        # Advance V_read so future reads never regress (Monotonic Reads).
        session.v_read = session.v_read.merge(v_after)

        return ProxyOperationResult(
            operation="READ",
            session_id=session_id,
            replica_id=replica_id,
            key=key,
            value=value,
            v_required=v_required,
            v_server_before=v_before,
            v_server_after=v_after,
            session_v_read=session.v_read.copy(),
            session_v_write=session.v_write.copy(),
            stalled=stalled,
            stall_ms=actual_stall_ms,
            fetched_ops=fetched_ops,
            sync_sources=sync_sources,
            notes=notes,
        )
