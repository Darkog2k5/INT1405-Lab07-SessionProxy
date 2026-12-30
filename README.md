# INT1405 — Bài tập Chương 07: Client-Centric Session Proxy Simulator

## Thông tin chung (Nhóm A)
- **Trường:** Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh
- **Môn học phần:** INT1405 — Hệ thống Phân tán (Distributed Systems)
- **Họ và tên sinh viên:** Phạm Tuấn Kiệt
- **Mã sinh viên:** N23DCCN034
- **Email trường cung cấp:** n23dccn034@student.ptithcm.edu.vn
- **Lưu ý tài khoản Git:** Repo được tạo bằng email cá nhân; mọi liên lạc học vụ sử dụng email trường nêu trên theo đúng quy định.

---

## Mô tả bài tập (Nhóm B)
- **Chương học:** Lecture 07 — Consistency & Replication (Client-Centric Consistency)
- **Đề bài chính thức:** *Client-Centric Session Proxy Simulator* — Xây dựng lớp **Client Session Proxy** nằm giữa Client và **3 replica ($S_1, S_2, S_3$)** có mô phỏng độ trễ lan truyền / phân kỳ trạng thái.
- **Các yêu cầu kỹ thuật cốt lõi:**
  1. **Monotonic Reads guarantee (35%):** Proxy theo dõi vector phiên $(V_{read}, V_{write})$; đảm bảo lần đọc sau không bao giờ thấy phiên bản cũ hơn lần đọc trước của cùng phiên.
  2. **Read-Your-Writes enforcement (35%):** Sau khi client ghi dữ liệu vào một replica, mọi lần đọc tiếp theo trong phiên đó (dù bị định tuyến sang replica khác) đều phải thấy bản ghi vừa tạo.
  3. **Stale-replica recovery demo (30%):** Mô phỏng mạng trễ khiến $S_2, S_3$ bị cũ hơn $S_1$; khi client chuyển sang $S_2$ hoặc $S_3$, Proxy phát hiện $V_{server} < V_{required}$, tự động **stall** và **fetch write sets (đồng bộ bù)** từ replica mới hơn rồi mới trả kết quả; so sánh trực tiếp với chế độ **không có Proxy** (bị đọc dữ liệu cũ).

---

## Cấu trúc thư mục & Kiến trúc hệ thống

```text
INT1405-Lab07-SessionProxy/
├── README.md                  # Tài liệu chính, hướng dẫn chạy & minh chứng kết quả
├── DESIGN_REPORT.md           # Báo cáo thiết kế ngắn về Session Proxy & giao thức đồng bộ bù
├── version_vector.py          # Kiểu VersionVector & WriteOp (so sánh dominates, merge, missing_from)
├── replica.py                 # Mô phỏng 3 replica (S1, S2, S3) và ReplicaCluster có độ trễ lan truyền
├── session_proxy.py           # Lớp ClientSessionProxy đảm bảo Monotonic Reads & Read-Your-Writes
├── demo.py                    # Chương trình demo 2 kịch bản (không Proxy vs có Proxy) và chế độ CLI tương tác
├── test_session_proxy.py      # Bộ kiểm thử tự động (unittest) xác minh các tính chất nhất quán
└── screenshots/               # Ảnh chụp màn hình kết quả chạy thực tế
    ├── 01_without_proxy_anomaly.png
    └── 02_with_proxy_recovery.png
```

### Luồng kiến trúc tổng quan

```mermaid
flowchart LR
    C["Client (Session ID)"] --> P["ClientSessionProxy<br/>(V_read, V_write)"]
    P -->|"V_server >= V_required (Fresh)"| S1["Replica S1"]
    P -->|"V_server < V_required (Stale -> Stall)"| S2["Replica S2"]
    P -->|"V_server < V_required (Stale -> Stall)"| S3["Replica S3"]
    S1 -.->|"Fetch Write Sets (Sync)"| S2
    S1 -.->|"Fetch Write Sets (Sync)"| S3
```

Chi tiết thiết kế giao thức và đánh đổi kiến trúc được trình bày tại [DESIGN_REPORT.md](DESIGN_REPORT.md).

---

## Hướng dẫn cài đặt & Kịch bản demo thủ công từng bước

### Yêu cầu môi trường
- **Python 3.10+** (chỉ sử dụng thư viện chuẩn của Python, không cần cài thêm thư viện ngoài).

### 1. Chạy bộ kiểm thử tự động (Unit Tests)
```powershell
python -m unittest test_session_proxy.py -v
```
Kết quả kỳ vọng: Tất cả 6 test case (`test_increment_merge_and_dominance`, `test_without_proxy_exposes_stale_reads`, `test_read_your_writes_and_stale_recovery`, `test_monotonic_reads_across_replicas`, `test_chained_writes_across_multiple_replicas`, `test_session_isolation`) đều **OK**.

### 2. Chạy kịch bản so sánh tự động
- Chạy riêng kịch bản **không có Proxy** (chứng minh vi phạm RYW & Monotonic Reads):
  ```powershell
  python demo.py --mode anomaly
  ```
- Chạy riêng kịch bản **có Session Proxy** (chứng minh stall, fetch write sets và phục hồi stale replica):
  ```powershell
  python demo.py --mode proxy
  ```
- Hoặc chạy cả hai kịch bản liên tiếp:
  ```powershell
  python demo.py --mode all
  ```

### 3. Kịch bản demo thủ công từng bước (Interactive CLI)
Chạy chế độ tương tác để tự tay kiểm chứng sự khác biệt giữa `direct` và `proxy`:
```powershell
python demo.py --interactive
```
Thực hiện lần lượt các lệnh sau:
1. Chuyển sang chế độ không Proxy: `mode direct`
2. Ghi dữ liệu lên $S_1$: `write S1 profile v1`
3. Đọc ngay từ $S_2$: `read S2 profile` → Trả về `None` (vi phạm **Read-Your-Writes** do $S_2$ bị trễ).
4. Chuyển sang chế độ có Proxy: `mode proxy`
5. Ghi dữ liệu mới lên $S_1$: `write S1 profile v2`
6. Đọc từ $S_2$: `read S2 profile` → Proxy phát hiện `STALE REPLICA DETECTED`, tự động **stall & sync** từ $S_1$ và trả về `'v2'`.
7. Kiểm tra trạng thái cụm & vector phiên: `status`
8. Thoát: `quit`

---

## Ảnh chụp màn hình minh chứng

### 1. Kịch bản không dùng Proxy — Vi phạm Read-Your-Writes & Monotonic Reads
![Kịch bản không dùng Proxy bị lỗi vi phạm Monotonic Reads & Read-Your-Writes](screenshots/01_without_proxy_anomaly.png)

### 2. Kịch bản dùng Session Proxy — Phát hiện Stale Replica, Stall & Đồng bộ bù thành công
![Kịch bản dùng Session Proxy phát hiện stale replica, stall và đồng bộ bù thành công](screenshots/02_with_proxy_recovery.png)
