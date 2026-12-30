"""
Distributed Systems - Lab 8: Consistency Protocols & Quorum Systems
All-In-One Simulator & Evaluation Testbed

Executes the complete scenario specified in Slides 41-43:
1. Spawns 5 Replica Server processes (S1..S5) with TCP sockets
2. Executes Gifford Quorum voting (configurable NR, NW)
3. Demonstrates Push-Pull Anti-Entropy gossip synchronization
4. Demonstrates Death Certificates (Tombstones) & convergence
5. Validates Gifford Quorum mathematical rules and fault tolerance
"""

import argparse
import sys
import time
from typing import List

from client import ClientProxy
from config import DEFAULT_NR, DEFAULT_NW, N, NODES, validate_gifford_rules
from server import ReplicaServer


def run_full_slide_scenario():
    """
    Executes the exact scenario and expected console trace log from Slide 43:
    [CLIENT] Write key='user1' val='Bob' (NW=3)
    [S1] Write ACK Ver 1 | [S2] Write ACK Ver 1 | [S3] Write ACK Ver 1
    [SYSTEM] Write Committed. S4 and S5 are stale (Ver 0).
    [GOSSIP] S3 initiates Push-Pull Anti-Entropy with S4...
    [S4] Memory State Updated -> key='user1' val='Bob' (Ver 1)
    [CLIENT] Delete key='user1' -> Written as Tombstone (Ver 2)
    [SYSTEM] All nodes successfully converged via Tombstone gossip.
    """
    print("\n" + "#" * 78)
    print("#  HỆ THỐNG PHÂN TÁN - LAB 8: CONSISTENCY PROTOCOLS & QUORUM SYSTEMS")
    print("#  SIMULATOR: GIFFORD QUORUM + PUSH-PULL ANTI-ENTROPY + TOMBSTONES")
    print("#" * 78 + "\n")

    # Step 0: Quorum Validation Check (Slide 38 math)
    print(">>> BƯỚC 0: KIỂM TRA QUY TẮC GIFFORD QUORUM (Cluster N = 5, NR = 3, NW = 3)")
    is_valid, validation_msg = validate_gifford_rules(DEFAULT_NR, DEFAULT_NW, N)
    print(f"[*] Quorum Validation: {validation_msg}")
    print(f"[*] Write Crash Tolerance = N - NW = {N} - {DEFAULT_NW} = {N - DEFAULT_NW} nodes")
    print(f"[*] Read Crash Tolerance  = N - NR = {N} - {DEFAULT_NR} = {N - DEFAULT_NR} nodes\n")

    # Step 1: Start 5 Replica Servers
    print(">>> BƯỚC 1: KHỞI TẠO VÀ BẬT 5 TIẾN TRÌNH SERVER REPLICA (S1 .. S5)")
    servers: List[ReplicaServer] = []
    for nid, cfg in NODES.items():
        peers = {p_id: p_cfg for p_id, p_cfg in NODES.items() if p_id != nid}
        # Start with auto-gossip paused so we can cleanly demonstrate the exact step-by-step trace
        srv = ReplicaServer(nid, cfg["host"], cfg["port"], peers, auto_gossip=False)
        srv.start()
        servers.append(srv)

    time.sleep(1.0)  # Wait for sockets to bind
    print("\n[OK] All 5 replica servers (S1, S2, S3, S4, S5) are active and listening on TCP sockets.")

    client = ClientProxy(NODES, default_nr=DEFAULT_NR, default_nw=DEFAULT_NW)

    try:
        # Step 2: Quorum Write (NW = 3) to S1, S2, S3
        print("\n" + "=" * 78)
        print(">>> BƯỚC 2: CLIENT GHI DỮ LIỆU VỚI QUORUM NW = 3")
        print("=" * 78)
        client.write("user1", "Bob", nw=3, target_nodes=["S1", "S2", "S3"])

        print("\nTrạng thái bộ nhớ của các Node sau Quorum Write:")
        client.print_cluster_table()

        # Step 3: Anti-Entropy Push-Pull Gossip S3 -> S4
        print("=" * 78)
        print(">>> BƯỚC 3: S3 KHỞI XƯỚNG PUSH-PULL ANTI-ENTROPY GOSSIP VỚI S4")
        print("=" * 78)
        client.trigger_gossip("S3", "S4")
        time.sleep(0.5)

        print("\nTrạng thái bộ nhớ sau khi S3 gossip với S4:")
        client.print_cluster_table()

        # Step 4: Quorum Read (NR = 3)
        print("=" * 78)
        print(">>> BƯỚC 4: CLIENT ĐỌC DỮ LIỆU VỚI QUORUM NR = 3 (Đọc tập hợp {S1, S4, S5})")
        print("    (Trong đó S5 vẫn đang Stale Ver 0, nhưng Quorum sẽ chọn bản ghi có Version cao nhất)")
        print("=" * 78)
        val, ver, is_deleted = client.read("user1", nr=3, target_nodes=["S1", "S4", "S5"])
        print(f"-> Kết quả Quorum Read: user1 = '{val}' (Version {ver})")

        # Step 5: Quorum Delete via Tombstone (NW = 3)
        print("\n" + "=" * 78)
        print(">>> BƯỚC 5: CLIENT XÓA KEY 'user1' DÙNG TOMBSTONE (DEATH CERTIFICATE, NW = 3)")
        print("=" * 78)
        client.delete("user1", nw=3, target_nodes=["S1", "S2", "S3"])

        print("\nTrạng thái bộ nhớ sau Quorum Delete (S4 và S5 vẫn giữ Ver 1 cũ):")
        client.print_cluster_table()

        # Step 6: Full Convergence via Background Gossip
        print("=" * 78)
        print(">>> BƯỚC 6: BẬT GOSSIP NỀN ĐỊNH KỲ (2 GIÂY) ĐỂ TOÀN BỘ CỤM HỘI TỤ")
        print("=" * 78)
        client.set_auto_gossip_all(True)
        print("[SYSTEM] Dang cho cac node trao doi Push-Pull Anti-Entropy trong 5 giay...")
        time.sleep(5.0)

        # Inspect final state
        states = client.get_cluster_state()
        all_converged = True
        for nid, store in states.items():
            u1 = store.get("user1", {})
            if not (u1.get("is_tombstone") and u1.get("version") == 2):
                all_converged = False
                break

        if all_converged:
            print("[SYSTEM] All nodes successfully converged via Tombstone gossip.")
        else:
            print("[SYSTEM] Nodes converging...")

        print("\nTrạng thái hội tụ cuối cùng của toàn bộ cụm 5 Node:")
        client.print_cluster_table()

        # Step 7: Gifford Quorum Rule Violation Demonstration
        print("=" * 78)
        print(">>> BƯỚC 7: MINH HỌA VI PHẠM NGUYÊN LÝ GIFFORD QUORUM (STALE READS)")
        print("=" * 78)
        print("Giả sử cấu hình sai: NR = 1, NW = 2 (Tổng NR + NW = 3 <= 5).")
        valid, msg = validate_gifford_rules(1, 2, 5)
        print(f"Cảnh báo hệ thống: {msg}")
        print("Nếu Client chỉ đọc từ Node S5 (chưa nhận được update mới nhất), nó sẽ đọc phải dữ liệu cũ (Stale Read)!")

        print("\n" + "#" * 78)
        print("#  HOÀN THÀNH KỊCH BẢN MẪU LAB 8 XUẤT SẮC!")
        print("#" * 78 + "\n")

    finally:
        print("[*] Đang dừng tất cả các server node...")
        for srv in servers:
            srv.stop()
        time.sleep(1.0)
        print("[*] Hoàn tất tắt hệ thống.")


def interactive_mode():
    """Runs interactive CLI allowing user to test any operation."""
    print("\n" + "=" * 65)
    print("  LAB 8 INTERACTIVE CLI MODE")
    print("  Lệnh hỗ trợ:")
    print("    write <key> <val> [nw]      : Quorum Write")
    print("    read <key> [nr]             : Quorum Read")
    print("    delete <key> [nw]           : Quorum Delete (Tombstone)")
    print("    gossip <from> <to>          : Kích hoạt Anti-Entropy Gossip")
    print("    auto-gossip <on|off>        : Bật/tắt gossip định kỳ 2s")
    print("    status                      : Xem bảng trạng thái 5 node")
    print("    exit                        : Thoát chương trình")
    print("=" * 65 + "\n")

    servers: List[ReplicaServer] = []
    for nid, cfg in NODES.items():
        peers = {p_id: p_cfg for p_id, p_cfg in NODES.items() if p_id != nid}
        srv = ReplicaServer(nid, cfg["host"], cfg["port"], peers, auto_gossip=True)
        srv.start()
        servers.append(srv)

    time.sleep(1.0)
    client = ClientProxy()

    try:
        while True:
            cmd_line = input("lab8> ").strip()
            if not cmd_line:
                continue
            parts = cmd_line.split()
            cmd = parts[0].lower()

            if cmd == "exit":
                break
            elif cmd == "status":
                client.print_cluster_table()
            elif cmd == "write" and len(parts) >= 3:
                key = parts[1]
                val = parts[2]
                nw = int(parts[3]) if len(parts) > 3 else DEFAULT_NW
                client.write(key, val, nw=nw)
            elif cmd == "read" and len(parts) >= 2:
                key = parts[1]
                nr = int(parts[2]) if len(parts) > 2 else DEFAULT_NR
                client.read(key, nr=nr)
            elif cmd == "delete" and len(parts) >= 2:
                key = parts[1]
                nw = int(parts[2]) if len(parts) > 2 else DEFAULT_NW
                client.delete(key, nw=nw)
            elif cmd == "gossip" and len(parts) >= 3:
                client.trigger_gossip(parts[1].upper(), parts[2].upper())
            elif cmd == "auto-gossip" and len(parts) >= 2:
                client.set_auto_gossip_all(parts[1].lower() in ["on", "true", "1"])
            else:
                print("Lệnh không hợp lệ. Gõ 'write', 'read', 'delete', 'gossip', 'status', hoặc 'exit'.")
    finally:
        for srv in servers:
            srv.stop()


def main():
    parser = argparse.ArgumentParser(description="Lab 8 Consistency & Quorum Simulator")
    parser.add_argument("--interactive", action="store_true", help="Start interactive CLI shell")
    args = parser.parse_args()

    if args.interactive:
        interactive_mode()
    else:
        run_full_slide_scenario()


if __name__ == "__main__":
    main()

