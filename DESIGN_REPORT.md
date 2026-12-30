# Báo cáo thiết kế (Design Report) — Client-Centric Session Proxy

## 1. Bối cảnh & Vấn đề
Trong hệ thống lưu trữ phân tán nhân bản bất đồng bộ (asynchronous replication) gồm 3 replica $S_1, S_2, S_3$, độ trễ mạng khiến trạng thái giữa các replica bị phân kỳ tạm thời. Nếu Client gửi request trực tiếp đến các replica khác nhau (do load balancing hoặc failover), hai bất thường nhất quán phía Client (Client-Centric Consistency anomalies) sẽ xảy ra:
- **Vi phạm Read-Your-Writes (RYW):** Client ghi giá trị mới vào $S_1$, ngay sau đó đọc từ $S_2$ (chưa kịp đồng bộ) và nhận lại dữ liệu cũ.
- **Vi phạm Monotonic Reads (MR):** Client đọc được phiên bản mới $v_2$ từ $S_1$, sau đó đọc từ $S_3$ (bị trễ) và thấy dữ liệu "quay ngược thời gian" về $v_0$.

## 2. Kiến trúc Session Proxy
Lớp `ClientSessionProxy` được đặt giữa Client và cụm 3 replica (`ReplicaCluster`). Proxy không thay đổi giao thức lưu trữ của replica mà duy trì trạng thái phiên (session state) theo từng `session_id`:

- **$V_{read}$:** Version Vector lớn nhất mà Client đã từng quan sát qua các thao tác `READ` trong phiên.
- **$V_{write}$:** Version Vector lớn nhất được tạo ra bởi các thao tác `WRITE` của chính Client trong phiên.
- **$V_{required} = \text{merge}(V_{read}, V_{write})$:** Ngưỡng phiên bản tối thiểu mà bất kỳ replica nào phục vụ lệnh `READ` tiếp theo phải đạt được (lấy `max` theo từng thành phần $S_1, S_2, S_3$).

```mermaid
sequenceDiagram
    participant C as Client (Session)
    participant P as ClientSessionProxy
    participant S2 as Replica S2 (Stale)
    participant S1 as Replica S1 (Fresh)

    C->>P: WRITE(k, v1) -> S1
    P->>S1: local_write(k, v1)
    S1-->>P: V_server={S1:1, S2:0, S3:0}
    P-->>C: OK (V_write={S1:1, S2:0, S3:0})

    C->>P: READ(k) -> S2
    P->>S2: Check V_server ({S1:0, S2:0, S3:0}) < V_required ({S1:1, S2:0, S3:0})
    Note over P,S2: Stale Replica Detected -> STALL
    P->>S1: fetch_missing_writes(since S2.version)
    S1-->>P: WriteSet [S1:1 k=v1]
    P->>S2: apply_write_set([S1:1 k=v1])
    S2-->>P: V_server={S1:1, S2:0, S3:0}, value=v1
    P-->>C: Return v1 (V_read={S1:1, S2:0, S3:0})
```

## 3. Giao thức xử lý & Phục hồi Stale Replica
1. **Khi `WRITE(session, replica, key, value)`:**
   - Ghi cục bộ lên `replica`, tăng thành phần sequence của `replica` trong `V_server`, lưu `WriteOp(origin, seq, key, value)` vào `write_log`.
   - Cập nhật $V_{write} \leftarrow \text{merge}(V_{write}, V_{server})$.
2. **Khi `READ(session, replica, key)`:**
   - Tính $V_{required} = \text{merge}(V_{read}, V_{write})$.
   - Kiểm tra điều kiện $V_{server} \ge V_{required}$ (`dominates`):
     - **Nếu thỏa mãn (Fresh):** Đọc ngay không cần chờ.
     - **Nếu không thỏa mãn (Stale):** Proxy **stall** request, truy vấn các peer có phiên bản mới hơn để lấy tập ghi thiếu (**fetch write sets**), áp dụng bất biến (idempotent `apply_write_set`) lên replica đang bị cũ, kiểm chứng lại $V_{server} \ge V_{required}$ rồi mới trả kết quả.
   - Cập nhật $V_{read} \leftarrow \text{merge}(V_{read}, V_{server})$.

## 4. Đánh đổi thiết kế (Trade-offs)
- **Ưu điểm:** Đảm bảo chặt chẽ **Monotonic Reads** và **Read-Your-Writes** ngay cả khi mạng trễ mà không cần khóa toàn cục (global lock) hay đồng bộ đồng thời mọi replica khi ghi.
- **Chi phí:** Tăng độ trễ cục bộ (**stall latency**) ở các lần đọc rơi vào stale replica, và cần lưu `write_log` ở mỗi replica để phục vụ đồng bộ bù.
