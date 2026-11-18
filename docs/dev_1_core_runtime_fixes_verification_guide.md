# BkiTevSim — Core Runtime Fixes, Integration Interface & Verification Guide

Tài liệu này tổng hợp toàn bộ phần triển khai, sửa lỗi và kiểm thử ở tầng điều phối lõi (**Core Runtime Framework**) của **Dev 1** trong đồ án môn *System Performance Evaluation (CO3007)*, đồng thời cung cấp chuẩn giao tiếp (`ManagedCoLP`) bàn giao cho các nhóm mô hình hóa (**Dev 2 — Queuing Systems** và **Dev 3 — Network API**).

## 1. Danh sách các file đã chỉnh sửa & bổ sung

| Đường dẫn file (`spe-assignment/src/...`) | Trạng thái | Mô tả chức năng | 
| ----- | ----- | ----- | 
| `bkitevsim/queues/ladder_queue.py` | Chỉnh sửa | Khắc phục lỗi tràn vòng chỉ số bucket (*Bucket Wrap-around*) khi thời gian mô phỏng vượt ngưỡng $t = 1024.0$. | 
| `bkitevsim/core/logical_coProcess.py` | Chỉnh sửa | Sửa 5 lỗi cốt lõi trong `BkSysCoEventLoop` và `BkSysCoLogicalProcess` (timeout theo *Simulation Time*, `NameError`, *Race Condition*, log *Stranded LPs*, và *Livelock* đa luồng sub-task). | 
| `bkitevsim/core/managed_colp.py` | Thêm mới | Xây dựng lớp cơ sở `ManagedCoLP` và ngoại lệ `CommunicationError` làm giao diện chuẩn cho Dev 2 và Dev 3. | 
| `test_all_bugs.py` | Thêm mới | Bộ kiểm thử hồi quy (*Regression Test Suite*) gồm 5 test cases xác minh từng lỗi lõi của framework. | 
| `test_dev1_acceptance.py` | Thêm mới | Bộ kiểm thử nghiệm thu (*Acceptance Test Suite*) gồm 4 kịch bản tích hợp end-to-end. | 

## 2. Phân tích nguyên nhân & Giải pháp cho các lỗi đã sửa

### Lỗi 1: Đảo ngược thứ tự thời gian do Bucket Wrap-around (`ladder_queue.py`)

* **Vị trí:** `LadderQueue._get_bucket_index()`

* **Nguyên nhân gốc rễ:**
  `LadderQueue` lưu trữ các bucket bằng `self._buckets = defaultdict(list)` (bảng băm động không giới hạn kích thước) và quản lý thứ tự duyệt qua danh sách `_bucket_boundaries` được sắp xếp tăng dần theo `bucket_idx`.
  Trong mã nguồn gốc:

  ```
  return int(timestamp / self.bucket_width) % self.num_buckets
  
  ```

  Khi thời gian mô phỏng vượt quá `num_buckets * bucket_width` (mặc định $1024 \times 1.0 = 1024.0$), phép chia lấy dư `% self.num_buckets` làm chỉ số bucket của sự kiện tương lai quay vòng về $0, 1, 2, \dots$. Vì $0 < 1023$, `bisect.insort` đẩy bucket tương lai lên đầu `_bucket_boundaries` và cập nhật `_min_bucket_idx = 0`, khiến `pop()` rút sự kiện ở tương lai ($t = 1024.1$) ra xử lý trước sự kiện ở hiện tại ($t = 1023.9$), vi phạm tính nhân quả (*Causality Violation*).

* **Giải pháp:**
  Loại bỏ phép chia lấy dư `% self.num_buckets` để chỉ số bucket tăng tuyến tính theo thời gian:

  ```
  return int(timestamp // self.bucket_width)
  
  ```

  *(Bộ nhớ không bị rò rỉ vì hàm `_drop_bucket()` tự động xóa các bucket rỗng khỏi `self._buckets` ngay sau khi phần tử cuối cùng trong bucket được `pop()`).*

### Lỗi 2: Crash `NameError` khi kích hoạt Timeout (`logical_coProcess.py`)

* **Vị trí:** `BkSysCoEventLoop.wait_for_event()`

* **Nguyên nhân gốc rễ:**
  Module khai báo hằng số ngoại lệ chuẩn là `TIMEOUT_ERROR = asyncio.TimeoutError`, nhưng bên trong khối `except TIMEOUT_ERROR:` của hàm `wait_for_event()` lại thực thi `raise EVENT_TIMEOUT_ERROR(...)` — một định danh không hề tồn tại trong toàn bộ project. Hậu quả là mọi coroutine gọi `wait_for(..., timeout=...)` đều làm sập toàn bộ tiến trình với `NameError` khi hết thời gian chờ.

* **Giải pháp:**
  Sửa lại thành `raise TIMEOUT_ERROR(...)` để các LP có thể bắt ngoại lệ đúng chuẩn bằng khối `try ... except TIMEOUT_ERROR:`.

### Lỗi 3: Dùng nhầm `Wall-Clock Time` thay vì `Simulation Time` cho Timeout (`logical_coProcess.py`)

* **Vị trí:** `BkSysCoEventLoop.wait_for_event()`

* **Nguyên nhân gốc rễ:**

  1. Hàm gốc sử dụng `await asyncio.wait_for(future, timeout=timeout)`, vốn đếm thời gian bằng đồng hồ thực của hệ điều hành (*Wall-Clock Time*). Nếu CPU xử lý chậm, sự kiện hợp lệ bị đánh rớt oan; ngược lại, nếu CPU chạy quá nhanh qua hàng nghìn sự kiện mô phỏng, đồng hồ ảo đã vượt xa hạn định nhưng timeout vẫn chưa nổ.

  2. Khi dọn dẹp waiter hết hạn, lệnh `[(lid, f) for lid, f in waiters if lid != lp_id]` xóa nhầm toàn bộ các waiter khác thuộc cùng một `lp_id`.

* **Giải pháp:**

  * Đưa mốc thời hạn `target_time = self._current_time + timeout` vào hàng đợi ưu tiên thời gian `_time_waiters` của `BkSysCoEventLoop`.

  * Sử dụng `asyncio.wait([future, timer_future], return_when=FIRST_COMPLETED)` để đua song song giữa sự kiện đến và bộ đếm thời gian mô phỏng.

  * Trong khối `finally`, hủy `timer_future` còn dư và chỉ loại bỏ đúng `future` vừa kết thúc (`if f is not future`).

### Lỗi 4: Race Condition mất sự kiện đến sớm & đọc trùng trong `wait_for()` (`logical_coProcess.py`)

* **Vị trí:** `BkSysCoLogicalProcess.wait_for()` và `BkSysCoEventLoop._process_events_at_current_time()`

* **Nguyên nhân gốc rễ:**

  1. **Mất sự kiện đến sớm:** Nếu sự kiện được gửi tới LP trước khi coroutine kịp gọi `await self.wait_for(...)`, `handle_event()` đã lưu sự kiện vào `self._pending_events`, nhưng hàm `wait_for()` gốc lại bỏ qua buffer này và tạo `Future` mới để chờ, gây treo vĩnh viễn.

  2. **Đọc trùng sự kiện:** Khi coroutine đang chờ sẵn, `_process_events_at_current_time()` vừa gọi `lp_instance.handle_event(event)` (thêm sự kiện vào `_pending_events`) vừa đánh thức `future.set_result(event)` mà không xóa sự kiện khỏi `_pending_events`, khiến lần gọi `wait_for()` kế tiếp đọc lại sự kiện cũ.

* **Giải pháp:**

  * Trong `wait_for()`: Luôn duyệt và `pop()` sự kiện khớp `event_type` từ `self._pending_events` trước khi đăng ký vào `_event_waiters`.

  * Trong `_process_events_at_current_time()`: Nếu sự kiện đã được giao trực tiếp cho một `future` đang chờ (`consumed = True`), lập tức xóa sự kiện đó khỏi `lp_instance._pending_events`.

### Lỗi 5: Đảo ngược điều kiện log cảnh báo `Stranded LPs` (`logical_coProcess.py`)

* **Vị trí:** `BkSysCoEventLoop._run_async()`

* **Nguyên nhân gốc rễ:**
  Khi vòng lặp mô phỏng dừng do không còn sự kiện và timer nào trước `end_time`, mã nguồn gốc kiểm tra `if alive_lps:` lại ghi `logger.info("All LPs terminated - simulation complete")`, còn nhánh `else:` mới ghi `logger.warning("... stranded LPs")` — ngược hoàn toàn với trạng thái thực tế.

* **Giải pháp:**
  Đảo điều kiện thành `if not alive_lps:` để ghi log hoàn tất khi mọi LP đã kết thúc, và ghi cảnh báo `WARNING` kèm danh sách các LP đang bị kẹt cùng trạng thái chờ `_lp_waiting_for` trong trường hợp ngược lại.

### Lỗi 6: Livelock khi một LP chạy nhiều Sub-task đồng thời (`logical_coProcess.py`)

* **Vị trí:** `BkSysCoEventLoop._run_async()`

* **Nguyên nhân gốc rễ:**
  Mỗi LP chỉ có một biến trạng thái duy nhất trong `self._lp_status[lp_id]`. Khi một LP chạy đồng thời nhiều sub-task (`spawn_task`), nếu Task 1 kết thúc hoặc bị hủy (`cancel()`), khối `finally` của Task 1 gán `self._lp_status[lp_id] = READY`, ghi đè lên trạng thái `WAITING_EVENT` của Task 2 đang chờ sự kiện ở tương lai. Tại vòng lặp `_run_async()`, nhánh `if ready_lps: continue` chạy lặp vô tận ở thời điểm hiện tại mà không bao giờ tiến xuống bước `_advance_time_to_next_event()`.

* **Giải pháp:**
  Sau khi nhường quyền điều khiển (`await asyncio.sleep(0)`) cho các coroutine chạy hết lượt hiện tại, chỉ `continue` khi thực sự có sự kiện đến hạn (`has_due_event`) hoặc hàng đợi thực thi nội bộ của `asyncio` còn task sẵn sàng chạy (`has_runnable_tasks`).

## 3. Lớp giao diện chuẩn `ManagedCoLP` (`bkitevsim/core/managed_colp.py`)

`ManagedCoLP` kế thừa `BkSysCoLogicalProcess` và cung cấp lớp đệm trừu tượng (*Abstraction Layer*) giúp Dev 2 và Dev 3 xây dựng mô hình nghiệp vụ mà không cần thao tác trực tiếp với `BkSysFuture` hay cấu trúc nội bộ của `LadderQueue`:

| Phương thức / Ngoại lệ | Chức năng chính | 
| ----- | ----- | 
| `emit(receiver_id, event_type, payload, delay, correlation_id)` | Lên lịch gửi sự kiện không chặn tại `current_time + delay`. Tự kiểm tra `receiver_id` hợp lệ (ném `CommunicationError` nếu đích không tồn tại) và gắn mã định danh duy nhất `_corr_id`. | 
| `sleep_sim(duration)` | Tạm dừng coroutine đúng `duration` đơn vị **Simulation Time** (bọc `advance_time()`). | 
| `recv_event(event_type, sim_timeout, correlation_id)` | Chờ nhận sự kiện với tùy chọn timeout theo thời gian ảo và khớp chính xác theo `correlation_id`. | 
| `request(...)` & `reply(...)` | Hỗ trợ mô hình **Request–Response** bất đồng bộ đa luồng trên cùng một LP dựa trên `_corr_id`. | 
| `report_comm_error(receiver_id, reason, correlation_id, delay)` | Cho phép LP đích (ví dụ hàng đợi hữu hạn $M/M/1/K$ đầy) bắn lỗi về LP nguồn để kích hoạt ngoại lệ `CommunicationError`. | 
| `spawn_task(coro, name)` | Khởi tạo sub-task gắn với vòng đời của LP; tự động hủy và dọn dẹp toàn bộ task/future còn treo khi LP kết thúc. | 
| `unwrap_payload(event)` | Trích xuất lại dữ liệu payload gốc, loại bỏ trường kỹ thuật `_corr_id`. | 

## 4. Giải thích chi tiết các Test Cases

### Phần A: Bộ kiểm thử hồi quy 5 lỗi lõi (`test_all_bugs.py`)

1. **`test_bug1_bucket_wraparound`**

   * **Mục tiêu:** Đảm bảo `LadderQueue` duy trì đúng thứ tự nhân quả (*timestamp order*) khi vượt qua ranh giới $1024$ buckets.

   * **Kịch bản:** Khởi tạo `LadderQueue(bucket_width=1.0, num_buckets=1024)`, đẩy vào 2 sự kiện sát ranh giới quay vòng: `EARLY` ($t = 1023.9$, bucket $1023$) và `LATE` ($t = 1024.1$, bucket $1024$).

   * **Kết quả kỳ vọng:** `pop()` lần 1 trả về `EARLY` ($1023.9$) và lần 2 trả về `LATE` ($1024.1$).

2. **`test_bug2_timeout_exception_name`**

   * **Mục tiêu:** Xác nhận cơ chế timeout ném đúng ngoại lệ `TIMEOUT_ERROR` thay vì sập với `NameError`.

   * **Kịch bản:** `TimeoutCrashLP` gọi `await self.wait_for("NEVER_ARRIVES", timeout=0.05)` bên trong khối `try ... except TIMEOUT_ERROR:`.

   * **Kết quả kỳ vọng:** Không phát sinh ngoại lệ lạ (`unexpected_error is None`) và biến cờ `caught_timeout` chuyển thành `True`.

3. **`test_bug3_simulation_time_timeout`**

   * **Mục tiêu:** Chứng minh timeout hoạt động theo **Simulation Time** và tách biệt hoàn toàn khỏi **Wall-Clock Time**.

   * **Kịch bản:** `SimTimeoutWaiterLP` đặt `sim_timeout = 5.0` cho sự kiện `"MISSING_ACK"` không bao giờ tới, trong khi `BackgroundTickerLP` đẩy thời gian mô phỏng tiến từng bước $1.0$ từ $0.0$ đến $7.0$.

   * **Kết quả kỳ vọng:** Timeout kích hoạt tại đúng mốc ảo $t = 5.0$ ($\vert{}t_{\text{actual}} - 5.0\vert{} < 10^{-6}$) và tổng thời gian chạy thực tế nhỏ hơn $1.0\text{s}$.

4. **`test_bug4_wait_for_race_condition`**

   * **Mục tiêu:** Kiểm tra khả năng lưu đệm sự kiện đến sớm và chống đọc trùng sự kiện đã tiêu thụ.

   * **Kịch bản:** `SenderLP` gửi `"EARLY_DATA"` tại $t = 1.0$ và `"LIVE_DATA"` tại $t = 3.0$. `ReceiverLP` ngủ tới $t = 2.0$ mới gọi `wait_for("EARLY_DATA")`, sau đó tiếp tục gọi `wait_for("LIVE_DATA")`.

   * **Kết quả kỳ vọng:** Nhận đủ cả hai gói tin `"msg_1"`, `"msg_2"` và hàng đợi đệm `self._pending_events` trống rỗng (`leftover_pending == 0`) sau khi nhận xong.

5. **`test_bug5_stranded_lp_logging`**

   * **Mục tiêu:** Kiểm tra tính chính xác của hệ thống log khi có LP bị treo đến hết thời gian mô phỏng.

   * **Kịch bản:** `StrandedLP` gọi `await self.wait_for("GHOST_EVENT")` không đặt timeout; dùng `ListLogHandler` thu thập toàn bộ log từ logger của `logical_coProcess`.

   * **Kết quả kỳ vọng:** Log ghi nhận cảnh báo `"stranded LPs"` và không xuất hiện thông báo sai `"All LPs terminated"`.

### Phần B: Bộ kiểm thử nghiệm thu tích hợp (`test_dev1_acceptance.py`)

1. **`test_acceptance_1_nonblocking_trace` (Thực thi bất đồng bộ không chặn)**

   * **Kịch bản:** Tại $t = 0.0$, `ClientLP_A` gửi `API_REQ` tới `ServerLP_C` (xử lý mất $5.0$ đơn vị thời gian) và tạm dừng chờ `API_RESP`. Trong lúc đó, `WorkerLP_B` vẫn thực hiện công việc định kỳ mỗi $1.0$ đơn vị thời gian.

   * **Kết quả kỳ vọng:** Trace ghi nhận `LP_B` tiến đều qua các mốc `[1.0, 2.0, 3.0, 4.0, 5.0]` trong khi `LP_A` đang chờ, và `LP_A` thức dậy nhận đúng payload `{'status': 200, 'ok': True}` tại đúng $t = 5.0$.

2. **`test_acceptance_2_bucket_boundary_and_tie_breaking` (Ranh giới Bucket & Tie-breaking)**

   * **Kịch bản:** Đẩy 6 sự kiện không theo thứ tự vào hàng đợi (`bucket_width = 1.0`): sự kiện sát ranh giới ($0.999$ và $1.001$), sự kiện vượt ngưỡng $1024$ buckets ($1025.5$), và 3 sự kiện trùng chính xác `timestamp = 1.000` (`TIE_FIRST`, `TIE_SECOND`, `TIE_THIRD`).

   * **Kết quả kỳ vọng:** Bộ điều phối giao sự kiện theo đúng thứ tự thời gian tăng dần và bảo toàn thứ tự FIFO (`TIE_FIRST -> TIE_SECOND -> TIE_THIRD`) cho các sự kiện cùng timestamp.

3. **`test_acceptance_3_task_cancellation_and_cleanup` (Hủy Task & Dọn dẹp tài nguyên)**

   * **Kịch bản:** `CancellationLP` khởi chạy đồng thời 2 sub-task (`worker_1` và `worker_2`). Tại $t = 2.0$, hủy ngang `worker_1` (`t1.cancel()`), kiểm tra bảng `_event_waiters` ngay sau khi hủy, sau đó tiếp tục chờ `worker_2` nhận sự kiện tại $t = 3.0$.

   * **Kết quả kỳ vọng:** `worker_1` bắt được `CANCELLED_ERROR`, không rò rỉ waiter (`leaked == 0`), vòng lặp không bị *Livelock* tại $t = 2.0$, và `worker_2` nhận thành công `"ok_data"` tại $t = 3.0$.

4. **`test_acceptance_4_timeout_and_comm_errors` (Simulation Timeout & Lỗi giao tiếp)**

   * **Kịch bản:** Kiểm tra liên tiếp 3 tình huống lỗi:

     * **(a)** Chờ sự kiện không tồn tại với `sim_timeout = 2.5`.

     * **(b)** Gửi sự kiện tới `receiver_id = 999` không tồn tại.

     * **(c)** Gửi request tới `FullQueueServerLP` và nhận phản hồi báo tràn hàng đợi (`report_comm_error`) sau $0.5$ đơn vị thời gian.

   * **Kết quả kỳ vọng:** Bắt đúng `TIMEOUT_ERROR` tại $t = 2.5$ và bắt đúng `CommunicationError` ở cả hai trường hợp lỗi giao tiếp.

## 5. Hướng dẫn chạy kiểm thử

Di chuyển vào thư mục `spe-assignment/src` và chạy các lệnh sau (dùng `python` hoặc `py` trên Windows; `python3` trên Linux/macOS):

```
# 1. Chạy bộ kiểm thử hồi quy 5 lỗi lõi
python test_all_bugs.py

# 2. Chạy bộ kiểm thử nghiệm thu 4 kịch bản tích hợp
python test_dev1_acceptance.py

# 3. Kiểm tra tính tương thích ngược với các ứng dụng mẫu của framework
python -m scenarios.coroutine_network_sim
python -m apps.distributed_sequential_app
python -m apps.synchronous_sequential_app

```