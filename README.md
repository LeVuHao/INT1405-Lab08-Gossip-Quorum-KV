# Distributed Gossip & Quorum Key-Value Store Simulator

## (A) Thông tin Trường, Môn học & Sinh viên

| Thông tin | Chi tiết |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2 — Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| **Môn học phần** | `INT1405` — Các Hệ thống Phân tán (Distributed Systems) |
| **Nhóm bài tập** | Nhóm 2 — Bài giữa kỳ (Midterm Exam Labs) |
| **Chương / Bài giảng** | Lecture 08 — Consistency Protocols and Quorum Systems (Slides 41–43) |
| **Sinh viên thực hiện** | **Lê Vũ Hảo** |
| **Mã sinh viên** | `N23DCCN154` |
| **Email trường** | `n23dccn154@student.ptithcm.edu.vn` |
| **Giảng viên hướng dẫn** | TS. Lê Hà Thanh (`lehathanh@ptithcm.edu.vn`) |

---

## (B) Mô tả bài tập, Hướng dẫn cài đặt & Minh chứng thực thi

### 1. Mô tả bài tập theo yêu cầu môn học
Xây dựng kho lưu trữ Key-Value phân tán gồm 5 tiến trình máy chủ bản sao (`S1`..`S5`) giao tiếp qua **TCP Sockets**, kết hợp **Gifford Weighted Quorums**, **Push-Pull Anti-Entropy Gossip** và **Tombstones**:
- Kiểm định và thực thi cấu hình Quorum (`NR`, `NW`) với dung sai chịu lỗi (`N - NW`) và chọn phiên bản cao nhất khi đọc.
- Luồng Gossip nền định kỳ mỗi **2 giây** trao đổi hai chiều **Push-Pull Anti-Entropy** với một peer ngẫu nhiên để toàn cụm hội tụ.
- Xử lý xóa phân tán bằng *Death Certificates* (`is_tombstone = True`, version tăng dần) để triệt tiêu lỗi hồi sinh dữ liệu đã xóa (*Erasure Paradox*).

**Tiêu chí đánh giá (Rubric):**
- Gifford Quorum Voting Implementation (35%)
- Anti-Entropy Sync Logic (30%)
- Tombstone Handling (25%)
- Documentation (10%)

### 2. Cấu trúc thư mục dự án
- `config.py`: Topology cụm 5 node (`S1`..`S5`), hàm gửi TCP framed JSON và `validate_gifford_rules`.
- `server.py`: `ReplicaServer` lắng nghe TCP, xử lý `WRITE`/`READ`/`GET_VERSION` và luồng nền 2s Push-Pull Gossip.
- `client.py`: `ClientProxy` thực thi Quorum Read/Write/Delete với kiểm tra ngưỡng Gifford và chọn bản sao còn sống.
- `main.py`: Bộ chạy mô phỏng đầy đủ 7 bước theo Slide 43 và chế độ tương tác CLI.
- `test_lab8.py`: Bộ 6 unit/integration tests tự động.
- `output/run_output.txt`: Log chạy thực tế.
- `screenshots/demo_output.png`: Ảnh chụp màn hình kết quả.
- `docs/Bao_Cao_Lab8_Quorum_Gossip_Consistency.docx`: Báo cáo thiết kế kiến trúc và thực nghiệm.

### 3. Môi trường & Hướng dẫn cài đặt
- **Công nghệ sử dụng:** Python 3.8+ (thư viện chuẩn `socket`, `threading`, `json`, `unittest`).
- **Cài đặt phụ thuộc:**
Không cần cài đặt thư viện ngoài (chỉ cần Python 3.8+).

### 4. Cách thực thi (chạy) chương trình
```bash
# 1. Chạy kịch bản mô phỏng hoàn chỉnh 5 replica + Quorum + 2s Gossip + Tombstone (Slide 43)
python main.py

# 2. Chạy bộ unit & integration test (6/6 OK)
python test_lab8.py -v

# (Tùy chọn) Chế độ CLI tương tác
python main.py --interactive
```

### 5. Ảnh chụp màn hình kết quả chạy chương trình
![Kết quả chạy chương trình Lab 08](screenshots/demo_output.png)

- Log đầy đủ của lần chạy kiểm thử gần nhất được lưu tại: [`output/run_output.txt`](output/run_output.txt)
- Báo cáo chi tiết định dạng Word đính kèm tại: [`docs/Bao_Cao_Lab8_Quorum_Gossip_Consistency.docx`](docs/Bao_Cao_Lab8_Quorum_Gossip_Consistency.docx)
