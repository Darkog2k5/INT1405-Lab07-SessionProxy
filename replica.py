"""Simulated 3-Replica Key-Value Cluster (S1, S2, S3) with propagation lag.

Each replica maintains its own key-value store, VersionVector, and append-only
write log so peers can fetch missing write sets during anti-entropy or
proxy-triggered stale-replica recovery.
"""

from __future__ import annotations

from typing import Dict, Iterable, List, Optional, Set, Tuple

from version_vector import DEFAULT_REPLICAS, VersionVector, WriteOp


class ReplicaNode:
    """A single data store replica with local state and write-set log."""

    def __init__(
        self,
        replica_id: str,
        all_replicas: Iterable[str] = DEFAULT_REPLICAS,
    ) -> None:
        self.replica_id = replica_id
        self.all_replicas = tuple(all_replicas)
        self.store: Dict[str, str] = {}
        self.version: VersionVector = VersionVector(replicas=self.all_replicas)
        self.write_log: List[WriteOp] = []
        self._applied_ids: Set[str] = set()

    def local_write(self, key: str, value: str) -> WriteOp:
        """Apply a client write locally without immediate synchronous replication."""
        next_version = self.version.increment(self.replica_id)
        seq = next_version[self.replica_id]
        op = WriteOp(origin=self.replica_id, seq=seq, key=key, value=value)
        self.version = next_version
        self.store[key] = value
        self.write_log.append(op)
        self._applied_ids.add(op.op_id)
        return op

    def local_read(self, key: str) -> Tuple[Optional[str], VersionVector]:
        """Read current value and replica version vector."""
        return self.store.get(key), self.version.copy()

    def get_write_set_since(self, target_version: VersionVector) -> List[WriteOp]:
        """Return all write ops known by this replica that `target_version` lacks."""
        missing: List[WriteOp] = []
        for op in self.write_log:
            if op.seq > target_version[op.origin]:
                missing.append(op)
        missing.sort(key=lambda item: (item.timestamp, item.origin, item.seq))
        return missing

    def apply_write_set(self, ops: Iterable[WriteOp]) -> List[WriteOp]:
        """Idempotently apply fetched write ops and advance this replica's version vector."""
        applied: List[WriteOp] = []
        ordered = sorted(ops, key=lambda item: (item.timestamp, item.origin, item.seq))
        for op in ordered:
            if op.op_id in self._applied_ids:
                continue
            self.store[op.key] = op.value
            self.write_log.append(op)
            self._applied_ids.add(op.op_id)
            updated_dict = self.version.to_dict()
            updated_dict[op.origin] = max(updated_dict.get(op.origin, 0), op.seq)
            self.version = VersionVector(updated_dict, replicas=self.all_replicas)
            applied.append(op)
        return applied


class ReplicaCluster:
    """Manages 3 replicas (S1, S2, S3) with configurable asynchronous lag."""

    def __init__(self, replica_ids: Iterable[str] = DEFAULT_REPLICAS) -> None:
        self.replica_ids = tuple(replica_ids)
        self.replicas: Dict[str, ReplicaNode] = {
            rid: ReplicaNode(rid, all_replicas=self.replica_ids)
            for rid in self.replica_ids
        }

    def get_replica(self, replica_id: str) -> ReplicaNode:
        if replica_id not in self.replicas:
            raise ValueError(f"Unknown replica '{replica_id}'. Available: {self.replica_ids}")
        return self.replicas[replica_id]

    def direct_write(self, replica_id: str, key: str, value: str) -> Tuple[WriteOp, VersionVector]:
        """Write directly to a single replica (peers lag behind until synced)."""
        node = self.get_replica(replica_id)
        op = node.local_write(key, value)
        return op, node.version.copy()

    def direct_read(self, replica_id: str, key: str) -> Tuple[Optional[str], VersionVector]:
        """Read directly from a replica without any Session Proxy protection."""
        node = self.get_replica(replica_id)
        return node.local_read(key)

    def propagate_pair(self, source_id: str, target_id: str) -> List[WriteOp]:
        """Simulate asynchronous anti-entropy propagation from source to target."""
        src = self.get_replica(source_id)
        dst = self.get_replica(target_id)
        ops = src.get_write_set_since(dst.version)
        return dst.apply_write_set(ops)

    def fetch_missing_writes(
        self,
        target_replica_id: str,
        required_version: VersionVector,
    ) -> Tuple[List[WriteOp], List[str]]:
        """Fetch missing write sets from fresher peer replicas to satisfy `required_version`."""
        target = self.get_replica(target_replica_id)
        collected: Dict[str, WriteOp] = {}
        sources: List[str] = []

        for peer_id, peer in self.replicas.items():
            if peer_id == target_replica_id:
                continue
            ops = peer.get_write_set_since(target.version)
            relevant = [op for op in ops if op.seq <= required_version[op.origin] or op.seq > target.version[op.origin]]
            if relevant:
                sources.append(peer_id)
                for op in relevant:
                    collected[op.op_id] = op

        ordered_ops = sorted(
            collected.values(),
            key=lambda item: (item.timestamp, item.origin, item.seq),
        )
        return ordered_ops, sources

    def snapshot(self) -> Dict[str, Tuple[VersionVector, Dict[str, str]]]:
        """Return current version vector and store contents of every replica."""
        return {
            rid: (node.version.copy(), dict(node.store))
            for rid, node in self.replicas.items()
        }
