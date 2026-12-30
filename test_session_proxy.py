"""Automated unit tests for Client-Centric Session Proxy (INT1405 Lab 07).

Run with:
    python -m unittest test_session_proxy.py -v
"""

import unittest

from replica import ReplicaCluster
from session_proxy import ClientSessionProxy
from version_vector import VersionVector


class TestVersionVector(unittest.TestCase):
    def test_increment_merge_and_dominance(self) -> None:
        v0 = VersionVector()
        v1 = v0.increment("S1")
        v2 = v0.increment("S2").increment("S2")

        merged = v1.merge(v2)
        self.assertEqual(merged.to_dict(), {"S1": 1, "S2": 2, "S3": 0})
        self.assertTrue(merged.dominates(v1))
        self.assertTrue(merged.dominates(v2))
        self.assertFalse(v1.dominates(v2))
        self.assertTrue(v1.is_stale_for(merged))
        self.assertEqual(v1.missing_from(merged), {"S2": (1, 2)})


class TestSessionProxyConsistency(unittest.TestCase):
    def setUp(self) -> None:
        self.cluster = ReplicaCluster(("S1", "S2", "S3"))
        self.proxy = ClientSessionProxy(self.cluster, stall_delay_ms=0)

    def test_without_proxy_exposes_stale_reads(self) -> None:
        """Without Proxy, writing to S1 and reading lagging S2 returns stale data."""
        self.cluster.direct_write("S1", "k", "v0")
        self.cluster.propagate_pair("S1", "S2")
        self.cluster.direct_write("S1", "k", "v1")

        val_s1, _ = self.cluster.direct_read("S1", "k")
        val_s2, _ = self.cluster.direct_read("S2", "k")
        self.assertEqual(val_s1, "v1")
        self.assertEqual(val_s2, "v0")  # Stale read anomaly

    def test_read_your_writes_and_stale_recovery(self) -> None:
        """After writing to S1, reading from lagging S2 must stall, sync, and return new value."""
        self.proxy.write("client-A", "S1", "email", "kiet@ptithcm.edu.vn")

        # S2 has not received S1's write yet
        raw_val, _ = self.cluster.direct_read("S2", "email")
        self.assertIsNone(raw_val)

        res = self.proxy.read("client-A", "S2", "email")
        self.assertTrue(res.stalled)
        self.assertEqual(res.value, "kiet@ptithcm.edu.vn")
        self.assertEqual(res.sync_sources, ["S1"])
        self.assertEqual(len(res.fetched_ops), 1)
        self.assertEqual(res.v_server_after["S1"], 1)

    def test_monotonic_reads_across_replicas(self) -> None:
        """Reading v2 on S1 then switching to lagging S3 must not regress to v1."""
        self.cluster.direct_write("S1", "status", "v1")
        self.cluster.propagate_pair("S1", "S3")
        self.cluster.direct_write("S1", "status", "v2")

        first = self.proxy.read("client-B", "S1", "status")
        self.assertEqual(first.value, "v2")
        self.assertFalse(first.stalled)

        second = self.proxy.read("client-B", "S3", "status")
        self.assertTrue(second.stalled)
        self.assertEqual(second.value, "v2")
        self.assertIn("S1", second.sync_sources)

    def test_chained_writes_across_multiple_replicas(self) -> None:
        """Writes on S1 then S2 must both be visible when reading from S3."""
        self.proxy.write("client-C", "S1", "a", "from_s1")
        self.proxy.write("client-C", "S2", "b", "from_s2")

        res_a = self.proxy.read("client-C", "S3", "a")
        self.assertTrue(res_a.stalled)
        self.assertEqual(res_a.value, "from_s1")

        # S3 is now caught up for both S1 and S2; next read needs no stall
        res_b = self.proxy.read("client-C", "S3", "b")
        self.assertFalse(res_b.stalled)
        self.assertEqual(res_b.value, "from_s2")

    def test_session_isolation(self) -> None:
        """Independent sessions track separate V_read and V_write vectors."""
        self.proxy.write("sess-1", "S1", "x", "100")

        # sess-2 has V_required={S1:0, S2:0, S3:0}, so S3 is fresh for sess-2
        res_s2 = self.proxy.read("sess-2", "S3", "x")
        self.assertFalse(res_s2.stalled)
        self.assertIsNone(res_s2.value)

        # sess-1 requires S1:1, so S3 must stall & sync for sess-1
        res_s1 = self.proxy.read("sess-1", "S3", "x")
        self.assertTrue(res_s1.stalled)
        self.assertEqual(res_s1.value, "100")


if __name__ == "__main__":
    unittest.main()
