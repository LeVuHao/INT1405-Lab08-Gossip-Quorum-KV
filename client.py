"""
Distributed Systems - Lab 8: Consistency Protocols & Quorum Systems
Client Proxy Implementation

Features:
1. Configurable Gifford Quorum Voting (NR, NW)
2. Quorum Write with version generation and stale node tracking
3. Quorum Read with version inspection (picks highest version)
4. Tombstone Deletion (Death Certificates)
5. Cluster status inspection and manual gossip trigger
"""

import argparse
import random
import sys
from typing import Any, Dict, List, Optional, Tuple

from config import DEFAULT_NR, DEFAULT_NW, N, NODES, send_message, validate_gifford_rules


class ClientProxy:
    def __init__(self, nodes: Dict[str, Dict[str, Any]] = NODES, default_nr: int = DEFAULT_NR, default_nw: int = DEFAULT_NW, client_id: str = "C1"):
        self.nodes = nodes
        self.nr = default_nr
        self.nw = default_nw
        self.client_id = client_id
        self._op_seq = 0

    def get_max_version_across_nodes(self, key: str) -> int:
        """Queries all reachable nodes to discover the current maximum version for a key."""
        max_ver = 0
        for nid, info in self.nodes.items():
            resp = send_message(info["host"], info["port"], {"action": "GET_VERSION", "key": key}, timeout=1.0)
            if resp and resp.get("status") == "OK":
                ver = resp.get("version", 0)
                if ver > max_ver:
                    max_ver = ver
        return max_ver

    def _validate_quorum(self, nr_val: int, nw_val: int, enforce_quorum: bool):
        n_total = len(self.nodes)
        valid, reason = validate_gifford_rules(nr_val, nw_val, n_total)
        if enforce_quorum and not valid:
            raise ValueError(f"Gifford Quorum Violation: {reason}")
        if nr_val < 1 or nw_val < 1:
            raise ValueError("NR and NW must be >= 1")

    def write(
        self,
        key: str,
        value: Any,
        nw: Optional[int] = None,
        target_nodes: Optional[List[str]] = None,
        enforce_quorum: bool = True,
    ) -> Tuple[bool, int, str]:
        """
        Executes a Quorum Write:
        1. Validates Gifford Quorum bounds (NR + NW > N and NW > N/2).
        2. Determines next version number (max_version + 1).
        3. Sends write to reachable replicas until NW ACKs are obtained (tolerating N - NW crashes).
        """
        nw_val = nw if nw is not None else self.nw
        self._validate_quorum(self.nr, nw_val, enforce_quorum)

        candidates = list(target_nodes) if target_nodes is not None else list(self.nodes.keys())

        print(f"[CLIENT] Write key='{key}' val='{value}' (NW={nw_val})")

        current_max = self.get_max_version_across_nodes(key)
        new_version = current_max + 1
        self._op_seq += 1
        writer_tag = f"{self.client_id}#{self._op_seq}"

        ack_msgs = []
        successful_nodes = []

        req = {
            "action": "WRITE",
            "key": key,
            "value": value,
            "version": new_version,
            "is_tombstone": False,
            "writer_id": writer_tag,
        }

        for nid in candidates:
            info = self.nodes[nid]
            resp = send_message(info["host"], info["port"], req, timeout=2.0)
            if resp and resp.get("status") == "ACK":
                ack_msgs.append(f"[{nid}] Write ACK Ver {resp.get('version')}")
                successful_nodes.append(nid)
                if target_nodes is None and len(successful_nodes) >= nw_val:
                    break

        ack_output = " | ".join(ack_msgs)
        if ack_output:
            print(ack_output)

        if len(successful_nodes) >= nw_val:
            stale_nodes = [nid for nid in self.nodes if nid not in successful_nodes]
            if stale_nodes:
                stale_str = " and ".join(stale_nodes)
                print(f"[SYSTEM] Write Committed. {stale_str} are stale (Ver {current_max}).")
            else:
                print(f"[SYSTEM] Write Committed to all replicas (Ver {new_version}).")
            return True, new_version, "Write Committed"
        else:
            print(f"[SYSTEM] Write FAILED: Quorum NW={nw_val} not reached (Only {len(successful_nodes)} ACKs).")
            return False, current_max, "Quorum not reached"

    def read(
        self,
        key: str,
        nr: Optional[int] = None,
        target_nodes: Optional[List[str]] = None,
        enforce_quorum: bool = True,
    ) -> Tuple[Optional[Any], int, bool]:
        """
        Executes a Quorum Read:
        1. Validates Gifford Quorum bounds.
        2. Queries reachable replicas until NR responses arrive (tolerating N - NR crashes).
        3. Compares version numbers across responding replicas and returns highest version.
        4. If highest version is a Tombstone, reports as Deleted.
        """
        nr_val = nr if nr is not None else self.nr
        self._validate_quorum(nr_val, self.nw, enforce_quorum)

        candidates = list(target_nodes) if target_nodes is not None else list(self.nodes.keys())

        print(f"[CLIENT] Read key='{key}' (NR={nr_val})")

        responses = []
        for nid in candidates:
            info = self.nodes[nid]
            resp = send_message(info["host"], info["port"], {"action": "READ", "key": key}, timeout=2.0)
            if resp and resp.get("status") == "OK":
                record = resp.get("record", {})
                responses.append((nid, record))
                tomb_flag = " [Tombstone]" if record.get("is_tombstone") else ""
                print(f"  -> [{nid}] returned: val='{record.get('value')}', Ver={record.get('version')}{tomb_flag}")
                if target_nodes is None and len(responses) >= nr_val:
                    break

        if len(responses) < nr_val:
            print(f"[CLIENT] Read FAILED: Quorum NR={nr_val} not reached (Only {len(responses)} nodes responded).")
            return None, -1, False

        # Gifford Quorum Rule: select the record with the maximum (version, writer_id)
        best_nid, best_record = max(
            responses,
            key=lambda item: (item[1].get("version", 0), item[1].get("writer_id", "")),
        )
        ver = best_record.get("version", 0)
        is_tombstone = best_record.get("is_tombstone", False)
        val = best_record.get("value")

        if is_tombstone:
            print(f"[CLIENT] Quorum Consensus: Key '{key}' was DELETED (Tombstone at Ver {ver} via [{best_nid}]).")
            return None, ver, True
        else:
            print(f"[CLIENT] Quorum Consensus: key='{key}' val='{val}' (Highest Ver {ver} via [{best_nid}]).")
            return val, ver, False

    def delete(
        self,
        key: str,
        nw: Optional[int] = None,
        target_nodes: Optional[List[str]] = None,
        enforce_quorum: bool = True,
    ) -> Tuple[bool, int]:
        """
        Executes a Quorum Delete using Death Certificates (Tombstones):
        1. Validates Gifford Quorum bounds.
        2. Determines next version number (current_max + 1).
        3. Writes a Tombstone record {value: None, version: V+1, is_tombstone: True} until NW ACKs arrive.
        """
        nw_val = nw if nw is not None else self.nw
        self._validate_quorum(self.nr, nw_val, enforce_quorum)

        candidates = list(target_nodes) if target_nodes is not None else list(self.nodes.keys())

        current_max = self.get_max_version_across_nodes(key)
        tombstone_version = current_max + 1
        self._op_seq += 1
        writer_tag = f"{self.client_id}#{self._op_seq}"

        print(f"[CLIENT] Delete key='{key}' -> Written as Tombstone (Ver {tombstone_version})")

        ack_msgs = []
        successful_nodes = []

        req = {
            "action": "WRITE",
            "key": key,
            "value": None,
            "version": tombstone_version,
            "is_tombstone": True,
            "writer_id": writer_tag,
        }

        for nid in candidates:
            info = self.nodes[nid]
            resp = send_message(info["host"], info["port"], req, timeout=2.0)
            if resp and resp.get("status") == "ACK":
                ack_msgs.append(f"[{nid}] Write ACK Ver {resp.get('version')} (Tombstone)")
                successful_nodes.append(nid)
                if target_nodes is None and len(successful_nodes) >= nw_val:
                    break

        ack_output = " | ".join(ack_msgs)
        if ack_output:
            print(ack_output)

        if len(successful_nodes) >= nw_val:
            stale_nodes = [nid for nid in self.nodes if nid not in successful_nodes]
            if stale_nodes:
                stale_str = " and ".join(stale_nodes)
                print(f"[SYSTEM] Delete Committed. {stale_str} are stale (have older version {current_max}).")
            else:
                print(f"[SYSTEM] Delete Committed to all replicas.")
            return True, tombstone_version
        else:
            print(f"[SYSTEM] Delete FAILED: Quorum NW={nw_val} not reached.")
            return False, current_max

    def trigger_gossip(self, initiator: str, peer: str) -> bool:
        """Instructs initiator node to perform Push-Pull anti-entropy exchange with peer."""
        if initiator not in self.nodes or peer not in self.nodes:
            print(f"Error: Invalid nodes {initiator} -> {peer}")
            return False

        info = self.nodes[initiator]
        resp = send_message(info["host"], info["port"], {"action": "TRIGGER_GOSSIP", "target_peer": peer}, timeout=3.0)
        return resp is not None and resp.get("status") == "OK"

    def set_auto_gossip_all(self, enabled: bool):
        """Enables or disables periodic background gossip on all nodes."""
        for nid, info in self.nodes.items():
            send_message(info["host"], info["port"], {"action": "SET_AUTO_GOSSIP", "enabled": enabled}, timeout=1.0)
        state_str = "ENABLED" if enabled else "DISABLED"
        print(f"[SYSTEM] Background 2-second gossip {state_str} on all nodes.")

    def get_cluster_state(self) -> Dict[str, Dict[str, Any]]:
        """Collects full in-memory store from all nodes."""
        states = {}
        for nid, info in self.nodes.items():
            resp = send_message(info["host"], info["port"], {"action": "GET_STATE"}, timeout=1.0)
            if resp and resp.get("status") == "OK":
                states[nid] = resp.get("store", {})
            else:
                states[nid] = {"__ERROR__": "Unreachable"}
        return states

    def print_cluster_table(self):
        """Displays a clean ASCII comparison table of all keys across all replicas."""
        states = self.get_cluster_state()
        all_keys = set()
        for nid, store in states.items():
            if isinstance(store, dict):
                all_keys.update(k for k in store.keys() if not k.startswith("__"))

        print("\n" + "=" * 70)
        print(f"{'Key':<12} | " + " | ".join(f"{nid:^10}" for nid in self.nodes.keys()))
        print("-" * 70)

        if not all_keys:
            print("  (Store is currently empty on all nodes)")
        else:
            for k in sorted(all_keys):
                cells = []
                for nid in self.nodes.keys():
                    store = states.get(nid, {})
                    rec = store.get(k)
                    if not rec:
                        cells.append(f"{'-':^10}")
                    elif rec.get("is_tombstone"):
                        cells.append(f"{'[DEL] V' + str(rec.get('version')):^10}")
                    else:
                        v_str = f"{rec.get('value')}:V{rec.get('version')}"
                        cells.append(f"{v_str:^10}")
                print(f"{k:<12} | " + " | ".join(cells))
        print("=" * 70 + "\n")


def run_client_cli():
    """CLI for testing client operations."""
    parser = argparse.ArgumentParser(description="Lab 8 Quorum Client Proxy")
    subparsers = parser.add_subparsers(dest="command")

    # Write
    p_write = subparsers.add_parser("write", help="Write a key-value pair")
    p_write.add_argument("key", help="Key name")
    p_write.add_argument("value", help="Value")
    p_write.add_argument("--nw", type=int, default=DEFAULT_NW, help=f"Write Quorum (default {DEFAULT_NW})")

    # Read
    p_read = subparsers.add_parser("read", help="Read a key")
    p_read.add_argument("key", help="Key name")
    p_read.add_argument("--nr", type=int, default=DEFAULT_NR, help=f"Read Quorum (default {DEFAULT_NR})")

    # Delete
    p_del = subparsers.add_parser("delete", help="Delete a key (Tombstone)")
    p_del.add_argument("key", help="Key name")
    p_del.add_argument("--nw", type=int, default=DEFAULT_NW, help=f"Write Quorum (default {DEFAULT_NW})")

    # Status
    subparsers.add_parser("status", help="Print table of all replicas")

    # Gossip trigger
    p_gossip = subparsers.add_parser("gossip", help="Trigger gossip between two nodes")
    p_gossip.add_argument("from_node", help="Initiator node (e.g. S3)")
    p_gossip.add_argument("to_node", help="Target node (e.g. S4)")

    args = parser.parse_args()
    client = ClientProxy()

    if args.command == "write":
        client.write(args.key, args.value, nw=args.nw)
    elif args.command == "read":
        client.read(args.key, nr=args.nr)
    elif args.command == "delete":
        client.delete(args.key, nw=args.nw)
    elif args.command == "status":
        client.print_cluster_table()
    elif args.command == "gossip":
        client.trigger_gossip(args.from_node.upper(), args.to_node.upper())
    else:
        parser.print_help()


if __name__ == "__main__":
    run_client_cli()

