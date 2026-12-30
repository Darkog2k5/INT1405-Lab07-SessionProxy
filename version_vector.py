"""Version Vector and Write Operation primitives for Client-Centric Consistency.

Used by both Replica nodes and the Client Session Proxy to track causal
dependencies (V_read, V_write, V_server) across replicas S1, S2, and S3.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import time
from typing import Dict, Iterable, Tuple


DEFAULT_REPLICAS: Tuple[str, ...] = ("S1", "S2", "S3")


@dataclass(frozen=True)
class WriteOp:
    """Represents a single versioned write operation originated at a replica."""

    origin: str
    seq: int
    key: str
    value: str
    timestamp: float = field(default_factory=time.time)

    @property
    def op_id(self) -> str:
        return f"{self.origin}:{self.seq}"

    def __str__(self) -> str:
        return f"[{self.op_id}] {self.key}={self.value!r}"


class VersionVector:
    """Immutable-style Version Vector mapping each replica ID to its sequence number."""

    def __init__(
        self,
        vector: Dict[str, int] | None = None,
        replicas: Iterable[str] = DEFAULT_REPLICAS,
    ) -> None:
        self._vector: Dict[str, int] = {r: 0 for r in replicas}
        if vector:
            for replica_id, seq in vector.items():
                self._vector[replica_id] = int(seq)

    def copy(self) -> VersionVector:
        return VersionVector(self._vector, replicas=self._vector.keys())

    def get(self, replica_id: str) -> int:
        return self._vector.get(replica_id, 0)

    def __getitem__(self, replica_id: str) -> int:
        return self.get(replica_id)

    def increment(self, replica_id: str) -> VersionVector:
        updated = dict(self._vector)
        updated[replica_id] = updated.get(replica_id, 0) + 1
        return VersionVector(updated, replicas=updated.keys())

    def merge(self, other: VersionVector) -> VersionVector:
        all_keys = list(dict.fromkeys(list(self._vector.keys()) + list(other._vector.keys())))
        merged = {r: max(self.get(r), other.get(r)) for r in all_keys}
        return VersionVector(merged, replicas=all_keys)

    def dominates(self, other: VersionVector) -> bool:
        """Return True iff self[r] >= other[r] for every replica r."""
        all_keys = set(self._vector.keys()) | set(other._vector.keys())
        return all(self.get(r) >= other.get(r) for r in all_keys)

    def is_stale_for(self, required: VersionVector) -> bool:
        """Return True iff this vector is behind `required` on at least one replica."""
        return not self.dominates(required)

    def missing_from(self, required: VersionVector) -> Dict[str, Tuple[int, int]]:
        """Return {replica_id: (from_seq, to_seq)} for entries where self < required."""
        gaps: Dict[str, Tuple[int, int]] = {}
        all_keys = list(dict.fromkeys(list(self._vector.keys()) + list(required._vector.keys())))
        for r in all_keys:
            if self.get(r) < required.get(r):
                gaps[r] = (self.get(r) + 1, required.get(r))
        return gaps

    def to_dict(self) -> Dict[str, int]:
        return dict(self._vector)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, VersionVector):
            return NotImplemented
        all_keys = set(self._vector.keys()) | set(other._vector.keys())
        return all(self.get(r) == other.get(r) for r in all_keys)

    def __str__(self) -> str:
        items = ", ".join(f"{r}:{self._vector[r]}" for r in sorted(self._vector.keys()))
        return "{" + items + "}"

    def __repr__(self) -> str:
        return f"VersionVector({self._vector!r})"
