"""
Distributed Systems - Lab 8: Consistency Protocols & Quorum Systems
Configuration & Shared Network Utilities
"""

import json
import socket
import time
from typing import Any, Dict, Optional, Tuple

# Cluster Topology (5 Replicas: S1 .. S5)
NODES: Dict[str, Dict[str, Any]] = {
    "S1": {"host": "127.0.0.1", "port": 5001},
    "S2": {"host": "127.0.0.1", "port": 5002},
    "S3": {"host": "127.0.0.1", "port": 5003},
    "S4": {"host": "127.0.0.1", "port": 5004},
    "S5": {"host": "127.0.0.1", "port": 5005},
}

N = len(NODES)  # Total number of replicas (5)

# Gifford's Quorum Default Thresholds
DEFAULT_NR = 3  # Read Quorum threshold
DEFAULT_NW = 3  # Write Quorum threshold

# Epidemic Anti-Entropy Gossip Settings (Slide 42: every 2 seconds)
GOSSIP_INTERVAL = 2.0  # seconds

# Network Communication Helpers
BUFFER_SIZE = 8192
SOCKET_TIMEOUT = 3.0  # seconds


def send_message(host: str, port: int, message: Dict[str, Any], timeout: float = SOCKET_TIMEOUT) -> Optional[Dict[str, Any]]:
    """
    Sends a JSON-formatted request to a node over TCP socket and returns the JSON response.
    Uses newline delimiter for reliable TCP framing.
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect((host, port))
        payload = (json.dumps(message) + "\n").encode("utf-8")
        sock.sendall(payload)

        # Read response until newline
        data_bytes = bytearray()
        while True:
            chunk = sock.recv(BUFFER_SIZE)
            if not chunk:
                break
            data_bytes.extend(chunk)
            if b"\n" in chunk:
                break

        if not data_bytes:
            return None

        line = data_bytes.split(b"\n")[0].decode("utf-8")
        return json.loads(line)
    except (socket.timeout, ConnectionRefusedError, OSError, ValueError, json.JSONDecodeError):
        return None
    finally:
        try:
            sock.close()
        except Exception:
            pass


def validate_gifford_rules(nr: int, nw: int, n: int = N) -> Tuple[bool, str]:
    """
    Validates Gifford's Quorum voting rules:
    Rule 0: 1 <= NR <= N and 1 <= NW <= N
    Rule 1: NR + NW > N  (Read-Write overlap: ensures reading latest written version)
    Rule 2: NW > N / 2   (Write-Write overlap: prevents split-brain concurrent writes)
    """
    if nr < 1 or nw < 1 or nr > n or nw > n:
        return False, f"VIOLATION Bounds: NR={nr}, NW={nw} must satisfy 1 <= NR, NW <= N ({n})."

    rule1_pass = (nr + nw) > n
    rule2_pass = nw > (n / 2.0)

    reasons = []
    if not rule1_pass:
        reasons.append(f"VIOLATION Rule 1 (NR + NW > N): {nr} + {nw} = {nr + nw} <= {n} (Stale reads possible!)")
    if not rule2_pass:
        reasons.append(f"VIOLATION Rule 2 (NW > N/2): {nw} <= {n/2.0} (Concurrent write split-brain possible!)")

    if rule1_pass and rule2_pass:
        return True, f"VALID Gifford Quorum: NR={nr}, NW={nw}, N={n} (NR+NW={nr+nw} > {n}, NW={nw} > {n/2.0})"
    else:
        return False, " | ".join(reasons)

