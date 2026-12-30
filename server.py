"""
Distributed Systems - Lab 8: Consistency Protocols & Quorum Systems
Replica Server Implementation (S1 .. S5)

Features:
1. In-memory Key-Value store: key -> {value, version_number, is_tombstone}
2. TCP Socket Server handling concurrent client requests and peer gossip
3. Periodic Push-Pull Anti-Entropy Gossip thread (default 2s interval)
4. Tombstone (Death Certificate) handling for deleted keys
"""

import argparse
import copy
import json
import random
import socket
import sys
import threading
import time
from typing import Any, Dict, Optional, Tuple

from config import BUFFER_SIZE, GOSSIP_INTERVAL, NODES, send_message


class ReplicaServer:
    def __init__(self, node_id: str, host: str, port: int, peers: Dict[str, Dict[str, Any]], auto_gossip: bool = True):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = peers  # Dictionary of peer nodes: { "S2": {"host": ..., "port": ...}, ... }
        
        # Memory structure: key -> {"value": Any, "version": int, "is_tombstone": bool}
        self.store: Dict[str, Dict[str, Any]] = {}
        self.lock = threading.Lock()
        
        self.running = False
        self.auto_gossip = auto_gossip
        self.server_sock: Optional[socket.socket] = None
        
        self.server_thread: Optional[threading.Thread] = None
        self.gossip_thread: Optional[threading.Thread] = None

    def start(self):
        """Starts TCP socket listener and periodic gossip thread."""
        self.running = True
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.bind((self.host, self.port))
        self.server_sock.listen(20)
        self.server_sock.settimeout(1.0)

        # Thread to accept incoming TCP connections
        self.server_thread = threading.Thread(target=self._listen_loop, daemon=True, name=f"Server-{self.node_id}")
        self.server_thread.start()

        # Thread for periodic Push-Pull Anti-Entropy gossip (Every 2 seconds)
        self.gossip_thread = threading.Thread(target=self._gossip_loop, daemon=True, name=f"Gossip-{self.node_id}")
        self.gossip_thread.start()

        print(f"[{self.node_id}] Server started on {self.host}:{self.port} (Auto-gossip={self.auto_gossip})")

    def stop(self):
        """Stops the replica server cleanly."""
        self.running = False
        if self.server_sock:
            try:
                self.server_sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                self.server_sock.close()
            except Exception:
                pass
        for t in (self.server_thread, self.gossip_thread):
            if t and t.is_alive() and t is not threading.current_thread():
                t.join(timeout=0.3)
        print(f"[{self.node_id}] Server stopped.")

    def _listen_loop(self):
        """Accepts and dispatches client / peer connections."""
        while self.running:
            try:
                client_sock, addr = self.server_sock.accept()
                t = threading.Thread(target=self._handle_client, args=(client_sock,), daemon=True)
                t.start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _handle_client(self, client_sock: socket.socket):
        """Handles a single TCP request."""
        try:
            client_sock.settimeout(3.0)
            data_bytes = bytearray()
            while True:
                chunk = client_sock.recv(BUFFER_SIZE)
                if not chunk:
                    break
                data_bytes.extend(chunk)
                if b"\n" in chunk:
                    break

            if not data_bytes:
                return

            line = data_bytes.split(b"\n")[0].decode("utf-8")
            request = json.loads(line)
            response = self._process_request(request)

            payload = (json.dumps(response) + "\n").encode("utf-8")
            client_sock.sendall(payload)
        except Exception as e:
            # Silently close broken connections
            pass
        finally:
            try:
                client_sock.close()
            except Exception:
                pass

    def _process_request(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """Dispatches RPC requests."""
        action = req.get("action")

        if action == "WRITE":
            return self._handle_write(req)
        elif action == "READ":
            return self._handle_read(req)
        elif action == "GET_VERSION":
            return self._handle_get_version(req)
        elif action == "GOSSIP_PUSH_PULL":
            return self._handle_gossip_push_pull(req)
        elif action == "TRIGGER_GOSSIP":
            target_peer = req.get("target_peer")
            success, msg = self.initiate_anti_entropy(target_peer)
            return {"status": "OK" if success else "ERROR", "message": msg}
        elif action == "SET_AUTO_GOSSIP":
            enabled = bool(req.get("enabled", True))
            self.auto_gossip = enabled
            return {"status": "OK", "auto_gossip": self.auto_gossip}
        elif action == "GET_STATE":
            with self.lock:
                return {"status": "OK", "node_id": self.node_id, "store": copy.deepcopy(self.store)}
        else:
            return {"status": "ERROR", "message": f"Unknown action: {action}"}

    def _handle_write(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """
        Processes a Quorum WRITE request.
        Updates memory if incoming (version, writer_id) >= local (version, writer_id).
        """
        key = req["key"]
        val = req.get("value")
        ver = req["version"]
        is_tombstone = req.get("is_tombstone", False)
        writer_id = req.get("writer_id", "")

        with self.lock:
            current = self.store.get(key)
            current_ver = current["version"] if current else 0
            current_writer = current.get("writer_id", "") if current else ""

            # Last-Write-Wins based on version number, deterministic tie-breaker on writer_id
            if (ver, writer_id) >= (current_ver, current_writer):
                self.store[key] = {
                    "value": val,
                    "version": ver,
                    "is_tombstone": is_tombstone,
                    "writer_id": writer_id,
                }
                return {"status": "ACK", "node_id": self.node_id, "key": key, "version": ver, "is_tombstone": is_tombstone}
            else:
                return {"status": "REJECT", "node_id": self.node_id, "key": key, "current_version": current_ver, "reason": "Older version"}

    def _handle_read(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """
        Processes a Quorum READ request.
        Returns the local entry {value, version, is_tombstone}.
        """
        key = req["key"]
        with self.lock:
            record = self.store.get(key, {"value": None, "version": 0, "is_tombstone": False})
            return {"status": "OK", "node_id": self.node_id, "key": key, "record": copy.deepcopy(record)}

    def _handle_get_version(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """Returns the current version of a key."""
        key = req["key"]
        with self.lock:
            record = self.store.get(key)
            ver = record["version"] if record else 0
            return {"status": "OK", "node_id": self.node_id, "key": key, "version": ver}

    def _handle_gossip_push_pull(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """
        Peer side of Push-Pull Anti-Entropy Exchange:
        1. Peer receives incoming store state from Initiator (Push from initiator).
        2. Peer updates local keys if Initiator has higher versions.
        3. Peer identifies any local keys where Peer has higher versions (Pull for initiator).
        4. Peer returns those newer records to the Initiator.
        """
        initiator_id = req.get("initiator_id", "UNKNOWN")
        incoming_store = req.get("store", {})
        
        updates_for_initiator = {}

        with self.lock:
            # 1. Inspect incoming keys from initiator (Push into local store)
            for k, inc_rec in incoming_store.items():
                local_rec = self.store.get(k)
                local_ver = local_rec["version"] if local_rec else 0
                local_writer = local_rec.get("writer_id", "") if local_rec else ""
                inc_ver = inc_rec.get("version", 0)
                inc_writer = inc_rec.get("writer_id", "")

                if (inc_ver, inc_writer) > (local_ver, local_writer):
                    # Update local state
                    self.store[k] = {
                        "value": inc_rec.get("value"),
                        "version": inc_ver,
                        "is_tombstone": inc_rec.get("is_tombstone", False),
                        "writer_id": inc_writer,
                    }
                    if inc_rec.get("is_tombstone"):
                        print(f"[{self.node_id}] Memory State Updated -> key='{k}' DELETED (Tombstone Ver {inc_ver})")
                    else:
                        print(f"[{self.node_id}] Memory State Updated -> key='{k}' val='{inc_rec.get('value')}' (Ver {inc_ver})")

            # 2. Check if local store has newer records to send back to initiator (Pull)
            for k, local_rec in self.store.items():
                inc_rec = incoming_store.get(k)
                inc_ver = inc_rec.get("version", 0) if inc_rec else 0
                inc_writer = inc_rec.get("writer_id", "") if inc_rec else ""
                local_ver = local_rec["version"]
                local_writer = local_rec.get("writer_id", "")

                if (local_ver, local_writer) > (inc_ver, inc_writer):
                    updates_for_initiator[k] = copy.deepcopy(local_rec)

        return {
            "status": "GOSSIP_ACK",
            "peer_id": self.node_id,
            "updates_for_initiator": updates_for_initiator,
        }

    def initiate_anti_entropy(self, target_peer_id: Optional[str] = None) -> Tuple[bool, str]:
        """
        Initiates a Push-Pull Anti-Entropy gossip round with a chosen peer.
        If target_peer_id is None, a random peer is selected.
        """
        if not self.peers:
            return False, "No peers configured"

        if target_peer_id and target_peer_id in self.peers:
            peer_id = target_peer_id
        else:
            peer_id = random.choice(list(self.peers.keys()))

        peer_info = self.peers[peer_id]
        
        # Prepare snapshot of local store to push
        with self.lock:
            store_snapshot = copy.deepcopy(self.store)

        print(f"[GOSSIP] {self.node_id} initiates Push-Pull Anti-Entropy with {peer_id}...")

        req = {
            "action": "GOSSIP_PUSH_PULL",
            "initiator_id": self.node_id,
            "store": store_snapshot,
        }

        resp = send_message(peer_info["host"], peer_info["port"], req, timeout=2.0)
        if not resp or resp.get("status") != "GOSSIP_ACK":
            return False, f"Failed to contact {peer_id}"

        # Process Pull updates returned by peer
        updates = resp.get("updates_for_initiator", {})
        if updates:
            with self.lock:
                for k, peer_rec in updates.items():
                    local_rec = self.store.get(k)
                    local_ver = local_rec["version"] if local_rec else 0
                    local_writer = local_rec.get("writer_id", "") if local_rec else ""
                    peer_ver = peer_rec.get("version", 0)
                    peer_writer = peer_rec.get("writer_id", "")

                    if (peer_ver, peer_writer) > (local_ver, local_writer):
                        self.store[k] = {
                            "value": peer_rec.get("value"),
                            "version": peer_ver,
                            "is_tombstone": peer_rec.get("is_tombstone", False),
                            "writer_id": peer_writer,
                        }
                        if peer_rec.get("is_tombstone"):
                            print(f"[{self.node_id}] Memory State Updated -> key='{k}' DELETED (Tombstone Ver {peer_ver})")
                        else:
                            print(f"[{self.node_id}] Memory State Updated -> key='{k}' val='{peer_rec.get('value')}' (Ver {peer_ver})")

        return True, f"Anti-entropy with {peer_id} completed successfully"

    def _gossip_loop(self):
        """Periodic background thread executing Push-Pull gossip every GOSSIP_INTERVAL seconds."""
        # Add slight random jitter to prevent lock-step synchronization
        time.sleep(random.uniform(0.5, 1.5))
        while self.running:
            if self.auto_gossip:
                try:
                    self.initiate_anti_entropy()
                except Exception as e:
                    pass
            time.sleep(GOSSIP_INTERVAL)


def run_node_cli():
    """CLI entrypoint to run a single replica server process."""
    parser = argparse.ArgumentParser(description="Replica Server Node (Lab 8)")
    parser.add_argument("node_id", nargs="?", default="S1", help="Node identifier (S1..S5)")
    parser.add_argument("--host", default=None, help="Host IP")
    parser.add_argument("--port", type=int, default=None, help="TCP Port")
    parser.add_argument("--no-auto-gossip", action="store_true", help="Disable periodic background gossip")
    args = parser.parse_args()

    node_id = args.node_id.upper()
    if node_id not in NODES:
        print(f"Error: Node {node_id} is not in cluster configuration {list(NODES.keys())}")
        sys.exit(1)

    host = args.host or NODES[node_id]["host"]
    port = args.port or NODES[node_id]["port"]
    peers = {nid: cfg for nid, cfg in NODES.items() if nid != node_id}

    server = ReplicaServer(node_id, host, port, peers, auto_gossip=not args.no_auto_gossip)
    server.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print(f"\nTerminating node {node_id}...")
        server.stop()


if __name__ == "__main__":
    run_node_cli()
