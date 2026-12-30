"""
Unit and Integration Tests for Lab 8
Validates:
1. Gifford Quorum Voting Rules (Pass/Fail criteria)
2. Quorum Write and Version Increments
3. Quorum Read highest-version selection
4. Tombstone Deletion and Erasure Paradox Prevention
5. Push-Pull Anti-Entropy Gossip Convergence
"""

import time
import unittest
from client import ClientProxy
from config import DEFAULT_NR, DEFAULT_NW, N, NODES, validate_gifford_rules
from server import ReplicaServer


class TestLab8System(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Start 5 servers with auto-gossip disabled for deterministic testing
        cls.servers = []
        for nid, cfg in NODES.items():
            peers = {p_id: p_cfg for p_id, p_cfg in NODES.items() if p_id != nid}
            srv = ReplicaServer(nid, cfg["host"], cfg["port"], peers, auto_gossip=False)
            srv.start()
            cls.servers.append(srv)
        time.sleep(1.0)
        cls.client = ClientProxy()

    @classmethod
    def tearDownClass(cls):
        for srv in cls.servers:
            srv.stop()
        time.sleep(0.5)

    def test_01_gifford_quorum_rules_math(self):
        """Test Gifford Quorum mathematical rules for various N, NR, NW configurations."""
        # Case 1: Standard N=5, NR=3, NW=3 -> PASS
        valid, _ = validate_gifford_rules(3, 3, 5)
        self.assertTrue(valid)

        # Case 2: Read-heavy N=5, NR=1, NW=5 -> PASS
        valid, _ = validate_gifford_rules(1, 5, 5)
        self.assertTrue(valid)

        # Case 3: Violation Rule 1: NR=1, NW=2, N=5 (NR + NW = 3 <= 5) -> FAIL
        valid, reason = validate_gifford_rules(1, 2, 5)
        self.assertFalse(valid)
        self.assertIn("Rule 1", reason)

        # Case 4: Violation Rule 2: NR=4, NW=2, N=5 (NW = 2 <= 2.5) -> FAIL
        valid, reason = validate_gifford_rules(4, 2, 5)
        self.assertFalse(valid)
        self.assertIn("Rule 2", reason)

    def test_02_quorum_write_and_stale_detection(self):
        """Test Quorum Write updating only NW nodes while leaving other nodes stale."""
        key = "test_key_write"
        val = "Alpha"
        success, ver, msg = self.client.write(key, val, nw=3, target_nodes=["S1", "S2", "S3"])
        self.assertTrue(success)
        self.assertEqual(ver, 1)

        states = self.client.get_cluster_state()
        self.assertEqual(states["S1"][key]["value"], "Alpha")
        self.assertEqual(states["S2"][key]["value"], "Alpha")
        self.assertEqual(states["S3"][key]["value"], "Alpha")
        self.assertNotIn(key, states["S4"])
        self.assertNotIn(key, states["S5"])

    def test_03_push_pull_anti_entropy_gossip(self):
        """Test Push-Pull Anti-Entropy synchronizing stale node S4 from updated node S3."""
        key = "test_key_write"
        # Trigger gossip from S3 to S4
        success = self.client.trigger_gossip("S3", "S4")
        self.assertTrue(success)
        time.sleep(0.5)

        states = self.client.get_cluster_state()
        self.assertIn(key, states["S4"])
        self.assertEqual(states["S4"][key]["value"], "Alpha")
        self.assertEqual(states["S4"][key]["version"], 1)

    def test_04_quorum_read_highest_version(self):
        """Test Quorum Read selecting the highest version even when querying stale node."""
        key = "test_key_write"
        # Query S1 (Ver 1), S4 (Ver 1), and S5 (Ver 0 / empty)
        val, ver, is_del = self.client.read(key, nr=3, target_nodes=["S1", "S4", "S5"])
        self.assertEqual(val, "Alpha")
        self.assertEqual(ver, 1)
        self.assertFalse(is_del)

    def test_05_tombstone_deletion(self):
        """Test Tombstone deletion recording is_tombstone=True and higher version."""
        key = "test_key_write"
        success, del_ver = self.client.delete(key, nw=3, target_nodes=["S1", "S2", "S3"])
        self.assertTrue(success)
        self.assertEqual(del_ver, 2)

        states = self.client.get_cluster_state()
        self.assertTrue(states["S1"][key]["is_tombstone"])
        self.assertEqual(states["S1"][key]["version"], 2)

        # Quorum read should report key is deleted
        val, ver, is_del = self.client.read(key, nr=3, target_nodes=["S1", "S2", "S3"])
        self.assertTrue(is_del)
        self.assertEqual(ver, 2)

    def test_06_tombstone_gossip_convergence(self):
        """Test Tombstone propagating to stale nodes without resurrection."""
        key = "test_key_write"
        # S4 still had version 1 with value Alpha.
        # Now S1 gossips with S4:
        self.client.trigger_gossip("S1", "S4")
        time.sleep(0.5)

        states = self.client.get_cluster_state()
        # S4 must adopt tombstone Ver 2, NOT resurrect older value
        self.assertTrue(states["S4"][key]["is_tombstone"])
        self.assertEqual(states["S4"][key]["version"], 2)


if __name__ == "__main__":
    unittest.main()

