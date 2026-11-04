# Python `asyncio` – Kiến thức nền tảng và kết quả thực nghiệm các Listing

> **Mục đích tài liệu:** Ghi lại những kiến thức cần thiết về thư viện `asyncio`, giải thích vai trò của các thành phần được sử dụng trong từng file Listing 1–3, mô tả output thực tế và rút ra ý nghĩa của các thử nghiệm đối với project Discrete-Event Simulation (DES).
>
> **Môi trường:** Python 3.11 trở lên. `asyncio` là thư viện có sẵn trong Python Standard Library, không cần cài thêm bằng `pip`.

---

## 1. `asyncio` là gì?

`asyncio` là thư viện chuẩn của Python hỗ trợ lập trình bất đồng bộ (asynchronous programming). Thư viện này cung cấp các cơ chế để một chương trình quản lý nhiều hoạt động có thể phải chờ, chẳng hạn chờ dữ liệu từ mạng, chờ thao tác I/O hoặc chờ một kết quả được cung cấp trong tương lai.

Với cách lập trình đồng bộ thông thường, một thao tác đang chờ có thể khiến luồng thực thi hiện tại phải đợi trước khi tiếp tục công việc tiếp theo. Với `asyncio`, một coroutine có thể tạm dừng tại điểm `await`; trong thời gian coroutine đó chờ, Event Loop có thể chuyển sang thực thi một task khác đã sẵn sàng.

Ví dụ, một ứng dụng cần thực hiện ba thao tác I/O:

- Gửi request thứ nhất và chờ phản hồi.
- Gửi request thứ hai và chờ phản hồi.
- Đọc dữ liệu từ một nguồn khác.

Thay vì chờ từng thao tác hoàn tất theo kiểu tuần tự, chương trình có thể khởi chạy các thao tác dưới dạng task. Khi một task đang chờ I/O, Event Loop có thể cho task khác tiếp tục chạy.

### 1.1. `asyncio` có phải là chạy song song (parallelism) không?

Không nên đồng nhất hai khái niệm này:

- **Concurrency (đồng thời):** Nhiều công việc có tiến trình thực thi đan xen. Khi một coroutine tạm dừng để chờ, Event Loop có thể chạy coroutine khác.
- **Parallelism (song song):** Nhiều công việc thực sự được thực thi đồng thời trên nhiều lõi CPU hoặc nhiều đơn vị xử lý.

`asyncio` chủ yếu hỗ trợ concurrency theo cơ chế cooperative scheduling. Một coroutine thường nhường quyền điều khiển tại các điểm `await`. Bản thân Event Loop không làm cho một đoạn code tính toán CPU-bound dài tự động chạy song song trên nhiều core.

Vì vậy, trong các ví dụ của project, việc nhiều coroutine cùng được lên lịch không có nghĩa là các dòng Python của chúng luôn chạy đồng thời tại cùng một thời điểm vật lý.

### 1.2. Vì sao `asyncio` phù hợp với việc nghiên cứu project?

Đề bài project yêu cầu tìm hiểu cơ chế thực thi bất đồng bộ và cách phối hợp các hoạt động trong một hệ thống mô phỏng. `asyncio` cung cấp những cơ chế có liên quan trực tiếp:

- Coroutine và Task để biểu diễn, lên lịch và thực thi các hoạt động bất đồng bộ.
- Event Loop để điều phối các coroutine/task.
- `gather()` và `TaskGroup` để phối hợp hoặc quản lý nhóm task.
- `as_completed()` để nhận kết quả theo thứ tự các tác vụ hoàn thành.
- `Future` để biểu diễn một kết quả chưa sẵn sàng và thông báo khi kết quả đó được cung cấp.

Các cơ chế này là nền tảng kỹ thuật để nhóm đánh giá cách tổ chức hoạt động asynchronous. Tuy nhiên, `asyncio` không tự thay thế bộ lập lịch sự kiện của DES.

---

## 2. Các khái niệm nền tảng cần biết

### 2.1. Coroutine function và coroutine object

Một hàm khai báo bằng `async def` được gọi là **coroutine function**:

```python
async def process_event(event_id):
    return f"Event {event_id} processed"
```

Khi gọi hàm này:

```python
coroutine = process_event(1)
```

Python tạo ra một **coroutine object**. Việc gọi hàm chưa có nghĩa là phần thân hàm đã tự động chạy đến hết. Coroutine cần được `await` hoặc được lên lịch thực thi thông qua một cơ chế như `asyncio.create_task()` hay các API phối hợp như `asyncio.gather()`.

### 2.2. `await`

`await` được dùng bên trong coroutine để chờ một awaitable, chẳng hạn coroutine khác, Task hoặc Future:

```python
result = await some_operation()
```

Khi thao tác được await chưa sẵn sàng, coroutine hiện tại tạm dừng. Điều đó không đồng nghĩa với việc toàn bộ Event Loop bị khóa. Event Loop có thể chuyển sang task khác.

`await` chỉ được sử dụng bên trong hàm `async def` trong chương trình Python thông thường. Vì vậy, đoạn `await` không thể được đặt trực tiếp ở cấp cao nhất của một file `.py` thông thường; cần đặt nó bên trong một coroutine.

### 2.3. Event Loop

**Event Loop** là bộ điều phối thực thi các hoạt động bất đồng bộ. Nó theo dõi các Task và tiếp tục chạy những task sẵn sàng thực thi.

Có thể hình dung đơn giản:

1. Một coroutine được đưa vào Event Loop dưới dạng Task hoặc được chạy bởi một API phù hợp.
2. Event Loop bắt đầu thực thi coroutine đó.
3. Khi coroutine gặp `await` và phải chờ, nó tạm nhường quyền điều khiển.
4. Event Loop có thể chạy task khác đang sẵn sàng.
5. Khi điều kiện chờ được đáp ứng, task ban đầu được tiếp tục.

Event Loop của `asyncio` quản lý thời điểm coroutine được tiếp tục chạy. Nó không tự quyết định event nào của mô phỏng DES có timestamp nhỏ nhất.

### 2.4. Task

Task là đối tượng quản lý việc thực thi một coroutine trên Event Loop. Có thể tạo Task bằng:

```python
task = asyncio.create_task(some_coroutine())
```

`create_task()` lên lịch coroutine để Event Loop thực thi và trả về một Task object.

Phân biệt:

- Coroutine mô tả một hoạt động bất đồng bộ.
- Task đại diện cho hoạt động đó khi đã được lên lịch thực thi và cung cấp các cơ chế quản lý vòng đời/kết quả.

### 2.5. Future

`asyncio.Future` đại diện cho một kết quả có thể chưa sẵn sàng tại thời điểm hiện tại. Một thành phần có thể `await` Future, trong khi thành phần khác hoàn thành Future bằng `set_result()` hoặc `set_exception()`.

Ví dụ:

```python
loop = asyncio.get_running_loop()
future = loop.create_future()

# Một thành phần khác sẽ cung cấp kết quả:
future.set_result("Completed")

result = await future
```

Trong thực tế, `await future` thường được thực hiện trước khi Future được hoàn thành; coroutine sẽ tạm dừng và được tiếp tục khi Future hoàn thành.

Future có hai trạng thái chính:

- **Pending:** Chưa có kết quả/exception và chưa bị hủy.
- **Done:** Đã có kết quả, đã có exception hoặc đã bị hủy.

Một Future chỉ được hoàn thành một lần. Gọi `set_result()` hoặc `set_exception()` lần nữa sau khi Future đã hoàn thành sẽ gây `asyncio.InvalidStateError`.

### 2.6. Quan hệ giữa Coroutine, Task và Future

| Khái niệm | Vai trò chính | Cách hiểu ngắn gọn |
|---|---|---|
| Coroutine | Mô tả một hoạt động bất đồng bộ | Công việc cần thực hiện |
| Task | Quản lý việc thực thi coroutine | Công việc đã được lên lịch chạy |
| Future | Đại diện cho kết quả sẽ có trong tương lai | Lời hứa/kết quả đang chờ |

Task cũng có giao diện Future-like và là một lớp con của Future trong mô hình `asyncio`, nhưng hai khái niệm không đồng nghĩa về mục đích sử dụng: Task gắn với việc thực thi coroutine, còn Future thường được dùng làm đối tượng thông báo/kết quả giữa các thành phần.

### 2.7. `asyncio.sleep()`

```python
await asyncio.sleep(1)
```

Lệnh này tạo một khoảng chờ theo thời gian thực. Trong thời gian chờ, coroutine nhường quyền điều khiển cho Event Loop để task khác có thể chạy.

Trong các Listing, `asyncio.sleep()` được dùng để mô phỏng thời gian chờ nhằm quan sát cách các coroutine được điều phối.

**Lưu ý quan trọng đối với project DES:** Không sử dụng `asyncio.sleep()` để làm Simulation Time hoặc thời gian phục vụ của mô hình hàng đợi. Đề bài yêu cầu tách Simulation Time khỏi Wall-clock Time. Thời gian mô phỏng phải do cơ chế DES/Virtual Clock và scheduler quản lý. `asyncio.sleep()` trong các Listing chỉ là công cụ minh họa asynchronous waiting.

---

## 3. Các cơ chế `asyncio` được sử dụng trong những Listing

### 3.1. `asyncio.gather()`

`asyncio.gather()` nhận nhiều awaitable, lên lịch các coroutine được truyền vào và chờ chúng hoàn thành. Khi thành công, nó trả về danh sách kết quả theo **thứ tự đầu vào**, không phải theo thứ tự các coroutine hoàn thành.

```python
results = await asyncio.gather(
    operation(1),
    operation(2),
    operation(3)
)
```

Nếu operation thứ hai hoàn thành trước operation thứ nhất, phần tử kết quả của operation thứ hai vẫn nằm ở vị trí thứ hai trong danh sách.

Về xử lý lỗi, mặc định exception đầu tiên được truyền lên nơi gọi `gather()`, nhưng các awaitable khác không tự động bị hủy chỉ vì một awaitable phát sinh exception. Đây là một điểm khác với hành vi lỗi mặc định của `TaskGroup`.

### 3.2. `asyncio.TaskGroup()`

`TaskGroup` quản lý một nhóm Task theo cấu trúc cha-con (structured concurrency):

```python
async with asyncio.TaskGroup() as tg:
    task1 = tg.create_task(fetch_data(1))
    task2 = tg.create_task(fetch_data(2))

# Ra khỏi block khi các task trong nhóm đã kết thúc
```

Khi thoát khỏi block `async with`, chương trình chờ các task trong nhóm kết thúc. Nếu một task phát sinh exception khác `CancelledError`, TaskGroup sẽ hủy các task còn lại trong nhóm, chờ chúng kết thúc và truyền lỗi ra ngoài theo cơ chế ExceptionGroup (trừ một số trường hợp đặc biệt).

Sau khi block kết thúc thành công, có thể lấy kết quả từ Task đã hoàn thành bằng `task.result()`.

### 3.3. `asyncio.as_completed()`

`asyncio.as_completed()` cho phép nhận kết quả theo **thứ tự các awaitable hoàn thành**:

```python
for completed in asyncio.as_completed(tasks):
    result = await completed
    print(result)
```

Nếu task thứ ba hoàn thành trước, kết quả của task thứ ba sẽ được nhận trước, dù task đó được tạo sau.

Trong Python 3.11, `as_completed()` được sử dụng theo dạng iterator như ví dụ trên; mỗi phần tử được duyệt có thể được `await` để nhận kết quả của một tác vụ đã hoàn thành.

`as_completed()` không phải thuật toán First-Come, First-Served (FCFS) theo nghĩa hàng đợi. Nó trả kết quả theo **completion order** (thứ tự hoàn thành), không phải thứ tự task được gửi vào.

### 3.4. `asyncio.create_task()`

```python
task = asyncio.create_task(coroutine())
```

Hàm này lên lịch coroutine để chạy dưới dạng Task và trả về đối tượng Task. Nếu cần quản lý lỗi/vòng đời rõ ràng, nên giữ tham chiếu tới Task và chờ nó hoặc quản lý nó bằng TaskGroup, thay vì tạo task rồi bỏ qua hoàn toàn.

### 3.5. `asyncio.run()`

```python
asyncio.run(main())
```

Đây là entry point thông dụng cho một chương trình asyncio. Nó tạo Event Loop, chạy coroutine chính, thực hiện cleanup cần thiết rồi đóng Event Loop. Không nên gọi `asyncio.run()` khi đã có Event Loop đang chạy trong cùng thread.

### 3.6. `asyncio.Runner()`

`Runner` là context manager quản lý vòng đời một Event Loop. Nó cho phép chạy nhiều coroutine thông qua nhiều lần gọi `runner.run()` trong cùng vòng đời Runner:

```python
with asyncio.Runner() as runner:
    result1 = runner.run(first_coroutine())
    result2 = runner.run(second_coroutine())
```

Khi thoát khỏi `with`, Runner thực hiện cleanup và đóng Event Loop.

### 3.7. Custom Event Loop

Có thể tự tạo và quản lý Event Loop:

```python
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

try:
    loop.run_until_complete(main())
finally:
    loop.close()
```

Các bước có ý nghĩa:

- `new_event_loop()`: Tạo một Event Loop mới.
- `set_event_loop(loop)`: Đặt loop làm loop hiện tại cho thread.
- `run_until_complete(main())`: Chạy coroutine cho đến khi hoàn thành.
- `close()`: Đóng loop sau khi kết thúc công việc.

Chỉ tạo loop và đăng ký nó bằng `set_event_loop()` chưa làm coroutine chạy. Cần một lệnh chạy loop như `run_until_complete()` hoặc `run_forever()`.

---

## 4. Listing 1 – Concurrent task execution using `asyncio.gather()`

### 4.1. Mục tiêu

Listing 1 minh họa cách nhiều coroutine có thể được điều phối đồng thời bằng `asyncio.gather()`. Trong ví dụ, mỗi `process_event()` mô phỏng một thao tác asynchronous waiting bằng `asyncio.sleep()` rồi trả về chuỗi kết quả.

### 4.2. Các thành phần được sử dụng

| Thành phần | Vai trò trong Listing 1 |
|---|---|
| `async def process_event(event_id)` | Định nghĩa coroutine xử lý một event |
| `await asyncio.sleep(0.1)` | Mô phỏng một khoảng asynchronous waiting; nhường quyền điều khiển cho Event Loop |
| `return ...` | Trả kết quả của từng coroutine |
| `async def main()` | Coroutine chính, chịu trách nhiệm điều phối các operation |
| `asyncio.gather(...)` | Lên lịch/phối hợp ba coroutine và chờ kết quả |
| `print(results)` | Hiển thị danh sách kết quả |
| `asyncio.run(main())` | Tạo Event Loop và chạy coroutine chính |

### 4.3. Output thực tế

```text
['Event 1 processed', 'Event 2 processed', 'Event 3 processed']
```

### 4.4. Giải thích output

- Mỗi coroutine trả về một chuỗi tương ứng với `event_id`.
- `gather()` chờ các coroutine hoàn thành rồi trả về một danh sách kết quả.
- Danh sách giữ thứ tự coroutine được truyền vào `gather()`: event 1, event 2, event 3.
- Vì cả ba coroutine đều sử dụng thời gian chờ `0.1` giây, output này chưa cho thấy rõ sự khác biệt giữa thứ tự hoàn thành và thứ tự đầu vào.
- Output chỉ thể hiện danh sách kết quả cuối cùng; nó không cho biết chính xác thứ tự bắt đầu/kết thúc của từng coroutine.

### 4.5. Kết luận

Listing 1 cho thấy `gather()` có thể phối hợp nhiều coroutine và trả kết quả theo thứ tự đầu vào. Muốn kiểm chứng rõ hơn rằng thứ tự kết quả không phụ thuộc thứ tự hoàn thành, cần thử các thời gian chờ khác nhau và in thêm log bắt đầu/kết thúc của từng coroutine.

---

## 5. Listing 2 – Các cơ chế phối hợp task và quản lý Event Loop

Listing 2 trong đề là một tập hợp các ví dụ minh họa, không phải một chương trình duy nhất cần ghép tất cả các đoạn code vào cùng một file. Các ví dụ `main()` và các entry point khác nhau nên được chạy tách biệt để tránh ghi đè định nghĩa hàm hoặc gọi nhiều cách khởi tạo Event Loop trong cùng một lần chạy.

### 5.1. Listing 2a – `asyncio.gather()`

**Mục tiêu:** Kiểm tra việc phối hợp các operation và thứ tự danh sách kết quả.

**Các thành phần:**

- `operation(...)`: Coroutine đại diện cho một công việc bất đồng bộ.
- `main()`: Coroutine điều phối các operation.
- `asyncio.gather(...)`: Chờ các operation hoàn thành và thu thập kết quả.
- `await`: Chờ kết quả mà không block Event Loop.

**Output thực tế:**

```text
['Event 1 processed after 2 seconds', 'Event 2 processed after 3 seconds']
```

**Giải thích:**

- Operation của event 1 trả về chuỗi cho biết thời gian chờ 2 giây.
- Operation của event 2 trả về chuỗi cho biết thời gian chờ 3 giây.
- Với thời gian chờ được đặt như output, event 1 hoàn thành trước event 2.
- `gather()` trả danh sách theo thứ tự đầu vào: event 1 rồi event 2.
- Trong trường hợp này, thứ tự hoàn thành tình cờ giống thứ tự đầu vào. Vì vậy, output hiện tại chưa chứng minh được hai thứ tự này có thể khác nhau.

**Thử nghiệm bổ sung nên thực hiện:** Đặt event 1 chờ 3 giây và event 2 chờ 1 giây. Có thể in log khi từng operation hoàn thành. Dự kiến event 2 hoàn thành trước, nhưng danh sách kết quả của `gather()` vẫn giữ event 1 ở phần tử đầu tiên và event 2 ở phần tử thứ hai.

### 5.2. Listing 2b – `asyncio.TaskGroup()`

**Mục tiêu:** Tìm hiểu cách quản lý một nhóm task có chung phạm vi vòng đời.

**Các thành phần:**

| Thành phần | Vai trò |
|---|---|
| `async with asyncio.TaskGroup() as tg` | Tạo phạm vi quản lý nhóm task |
| `tg.create_task(fetch_data(...))` | Tạo và đăng ký task vào nhóm |
| `task1`, `task2` | Giữ tham chiếu đến các Task được tạo |
| Thoát khỏi block `async with` | Chờ các task trong nhóm kết thúc |
| `task.result()` | Lấy kết quả của task đã hoàn thành |

**Output thực tế:**

```text
Data for event 1 fetched Data for event 2 fetched
```

**Giải thích:**

- Hai task đã thực thi và trả về hai chuỗi kết quả.
- Khi chương trình chạy đến câu lệnh `print()` bên ngoài block TaskGroup, nhóm task đã kết thúc.
- `task1.result()` lấy kết quả của task thứ nhất; `task2.result()` lấy kết quả của task thứ hai.
- Hai chuỗi xuất hiện trên cùng một dòng vì chúng được truyền vào cùng một lệnh `print()`.
- Thứ tự in là task1 rồi task2 do thứ tự các đối số trong `print()`, không nhất thiết là thứ tự hoàn thành task.

**Kết luận:** TaskGroup phù hợp khi cần quản lý vòng đời một nhóm task. Một thử nghiệm bổ sung có thể làm một task phát sinh exception để quan sát cách TaskGroup hủy các task còn lại và truyền lỗi ra ngoài. Cần bọc thử nghiệm bằng `try/except*` hoặc cơ chế xử lý lỗi phù hợp để chương trình có thể hiển thị kết quả kiểm tra.

### 5.3. Listing 2c – `asyncio.as_completed()`

**Mục tiêu:** Nhận kết quả theo thứ tự các task hoàn thành.

**Các thành phần:**

- Các coroutine operation: Công việc cần thực thi.
- `asyncio.create_task(...)` (nếu được dùng trong file thử nghiệm): Đưa coroutine vào Event Loop dưới dạng Task.
- `asyncio.as_completed(tasks)`: Cung cấp các awaitable theo thứ tự hoàn thành.
- `await completed`: Nhận kết quả của operation đã hoàn thành.
- `print(...)`: In từng kết quả ngay khi nhận được.

**Output thực tế:**

```text
Event 1 processed after 2 seconds
Event 2 processed after 3 seconds
```

**Giải thích:**

- Event 1 có thời gian chờ 2 giây nên hoàn thành trước event 2 có thời gian chờ 3 giây.
- `as_completed()` cung cấp kết quả event 1 trước, sau đó event 2.
- Vì thời gian hoàn thành trong thử nghiệm hiện tại cũng trùng với thứ tự tạo task, output chưa thể hiện trường hợp thứ tự hoàn thành khác thứ tự đầu vào.

**Thử nghiệm bổ sung nên thực hiện:** Đặt event 1 chờ 3 giây, event 2 chờ 1 giây. Khi đó, `as_completed()` dự kiến in event 2 trước rồi event 1. Đây là điểm khác biệt quan trọng so với `gather()`.

**Lưu ý thuật ngữ:** `as_completed()` thể hiện completion-order (thứ tự hoàn thành), không phải FCFS scheduling theo nghĩa thông thường của hệ thống hàng đợi.

### 5.4. Listing 2d – `asyncio.run()`

**Mục tiêu:** Sử dụng cách thông dụng để khởi chạy chương trình asynchronous.

```python
if __name__ == "__main__":
    asyncio.run(main())
```

**Vai trò:** Tạo Event Loop, chạy coroutine `main()`, thực hiện cleanup cần thiết và đóng loop. Đây thường là entry point phù hợp khi ứng dụng có một coroutine chính.

### 5.5. Listing 2e – `asyncio.Runner()`

**Mục tiêu:** Minh họa cách quản lý Event Loop qua một context manager và có thể chạy nhiều coroutine bằng nhiều lần gọi `runner.run()` trong cùng vòng đời Runner.

```python
with asyncio.Runner() as runner:
    runner.run(main())
```

Runner không phải một cơ chế thay thế cho `gather()` hoặc `TaskGroup`: Runner quản lý vòng đời Event Loop, còn gather/TaskGroup phối hợp và quản lý task.

### 5.6. Listing 2f – Custom Event Loop

**Mục tiêu:** Tìm hiểu cách tự tạo và quản lý Event Loop.

Một ví dụ hoàn chỉnh để thử nghiệm:

```python
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

try:
    loop.run_until_complete(main())
finally:
    loop.close()
```

Đoạn phác thảo chỉ có `new_event_loop()` và `set_event_loop()` mới dừng ở bước tạo/đăng ký loop; nó chưa thực sự chạy coroutine. Cần `run_until_complete()` hoặc một phương thức chạy loop khác.

### 5.7. So sánh các cơ chế trong Listing 2

| Cơ chế | Trọng tâm | Cách nhận kết quả/vòng đời |
|---|---|---|
| `gather()` | Phối hợp nhiều awaitable | Trả danh sách theo thứ tự đầu vào |
| `TaskGroup` | Quản lý vòng đời nhóm task | Chờ các task kết thúc khi thoát block; có chính sách xử lý lỗi theo nhóm |
| `as_completed()` | Nhận kết quả sớm khi task hoàn thành | Theo thứ tự hoàn thành |
| `asyncio.run()` | Entry point của chương trình async | Tạo, chạy, cleanup và đóng loop |
| `asyncio.Runner()` | Quản lý vòng đời loop có thể tái sử dụng qua nhiều lần `run()` | Đóng loop khi thoát context manager |
| Custom Event Loop | Tự quản lý loop | Developer chịu trách nhiệm tạo, chạy và đóng loop |

**Trạng thái thực nghiệm theo terminal đã ghi nhận:** Đã chạy các file `listing2_gather.py`, `listing2_taskgroup.py` và `listing2_ascompleted.py`. Các phần Runner và Custom Event Loop được giải thích trong listing/đề và nên được chạy thành các thử nghiệm độc lập nếu nhóm cần ghi nhận kết quả thực nghiệm cho chúng.

---

## 6. Listing 3 – Sử dụng `asyncio.Future` để thông báo kết quả

### 6.1. Mục tiêu

Listing 3 minh họa cách một coroutine chờ một kết quả sẽ được cung cấp trong tương lai, trong khi một coroutine khác chịu trách nhiệm cung cấp kết quả đó.

Hai vai trò chính:

- **Producer (`async_worker`)**: Thực hiện công việc và gọi `future_obj.set_result(...)` để cung cấp kết quả.
- **Consumer (`main`)**: Tạo Future, khởi chạy Producer và chờ Future bằng `await`.

### 6.2. Các thành phần được sử dụng

| Thành phần | Vai trò |
|---|---|
| `async def async_worker(future_obj)` | Coroutine Producer nhận Future được chia sẻ |
| `future_obj.set_result(...)` | Đặt kết quả và đánh dấu Future hoàn thành |
| `asyncio.get_running_loop()` | Lấy Event Loop hiện đang chạy |
| `loop.create_future()` | Tạo Future gắn với Event Loop hiện tại |
| `asyncio.create_task(...)` | Lên lịch chạy Producer dưới dạng Task |
| `await my_future` | Tạm dừng Consumer cho đến khi Future hoàn thành và nhận giá trị của Future |
| `asyncio.run(main())` | Khởi chạy coroutine chính |

### 6.3. Luồng thực thi

1. `asyncio.run(main())` tạo và chạy Event Loop.
2. `main()` gọi `get_running_loop()` để lấy loop đang chạy.
3. `loop.create_future()` tạo Future ở trạng thái Pending.
4. `asyncio.create_task(async_worker(my_future))` lên lịch Producer chạy.
5. `main()` thực hiện `await my_future`. Do Future chưa hoàn thành, `main()` tạm dừng.
6. Event Loop chạy `async_worker()`.
7. Producer gọi `future_obj.set_result("Worker output")`.
8. Future chuyển sang Done và coroutine đang chờ được tiếp tục.
9. `await my_future` trả về giá trị đã được đặt.

### 6.4. Output thực tế

```text
Worker output
```

**Giải thích:**

Trong ảnh terminal có hai lần chạy `listing3.py`: lần đầu không hiển thị output, lần sau hiển thị `Worker output`. Điều này phù hợp với hai cách viết khác nhau của Consumer:

- Nếu chỉ viết `await my_future` mà không lưu hoặc in giá trị trả về, chương trình vẫn chờ Future hoàn thành nhưng terminal không hiển thị kết quả.
- Nếu gán kết quả vào biến rồi `print(result)`, terminal hiển thị `Worker output`.

Producer gọi `set_result("Worker output")`, nên giá trị trả về từ `await my_future` là chuỗi `Worker output`.

Nếu code chỉ viết:

```python
await my_future
```

mà không gán kết quả vào biến hoặc `print()`, chương trình vẫn có thể hoàn thành nhưng terminal sẽ không hiển thị giá trị Future. Vì vậy, để quan sát output, có thể viết:

```python
result = await my_future
print(result)
```

### 6.5. Một số lưu ý khi sử dụng Future

- Nên tạo Future thông qua `loop.create_future()` khi đang ở trong Event Loop.
- Future chỉ được hoàn thành một lần. Cần kiểm tra `future.done()` trước khi đặt kết quả trong các luồng xử lý phức tạp.
- `set_result(value)` truyền kết quả thành công; `set_exception(error)` truyền exception cho coroutine đang chờ.
- `await future` không block toàn bộ Event Loop; nó chỉ tạm dừng coroutine hiện tại.
- Trong code thực tế, nên giữ tham chiếu tới Task Producer và quản lý vòng đời/lỗi của task đó. Có thể `await worker_task` sau khi Future hoàn thành để đảm bảo task được thu nhận và exception của task không bị bỏ sót.

---

## 7. Phân biệt các khái niệm quan trọng

### 7.1. `gather()` và `as_completed()`

| Tiêu chí | `gather()` | `as_completed()` |
|---|---|---|
| Cách thu kết quả | Chờ nhóm awaitable và trả danh sách | Nhận từng kết quả khi task hoàn thành |
| Thứ tự kết quả | Thứ tự đầu vào | Thứ tự hoàn thành |
| Phù hợp khi | Cần toàn bộ kết quả dưới dạng một danh sách | Muốn xử lý kết quả ngay khi từng task xong |

### 7.2. `gather()` và `TaskGroup`

| Tiêu chí | `gather()` | `TaskGroup` |
|---|---|---|
| Trọng tâm | Phối hợp và thu kết quả | Quản lý vòng đời nhóm task |
| Cách viết | `await asyncio.gather(...)` | `async with asyncio.TaskGroup() as tg` |
| Kết quả | Danh sách kết quả | Lấy kết quả từ từng Task sau khi nhóm kết thúc |
| Hành vi khi task lỗi | Mặc định truyền exception đầu tiên lên; các awaitable khác có thể tiếp tục | Hủy các task còn lại khi một task phát sinh exception phù hợp, chờ kết thúc và báo lỗi nhóm |

### 7.3. Event Loop và Simulation Clock

Đây là phân biệt đặc biệt quan trọng đối với project:

| Thành phần | Quản lý điều gì? |
|---|---|
| Python Event Loop | Việc thực thi/tiếp tục các coroutine và Task |
| DES Simulation Clock (Virtual Clock) | Thời gian logic của mô phỏng |
| DES Event Queue | Các event đang chờ, được sắp xếp theo timestamp và scheduling priority |
| DES Dispatcher | Chọn và điều phối event cần xử lý theo quy tắc của mô phỏng |

Không được xem `asyncio.sleep(5)` là cách tăng Simulation Clock thêm 5 đơn vị. `asyncio.sleep()` chờ theo thời gian thực; Virtual Clock phải do simulation scheduler quản lý.

---

## 8. Liên hệ với các yêu cầu kỹ thuật của project DES

Đề bài yêu cầu xem xét năm thành phần cho hoạt động asynchronous trong mô phỏng. Các cơ chế `asyncio` đã nghiên cứu có thể liên quan như sau:

| Thành phần theo yêu cầu DES | Cơ chế/kiến thức `asyncio` liên quan | Lưu ý |
|---|---|---|
| Event Queue | Không được thay bằng `gather()` hay `as_completed()` | Event Queue cần giữ event theo simulation timestamp và scheduling priority |
| Asynchronous Task Scheduler | Coroutine, Task, Event Loop, `TaskGroup`, `gather()` | Event Loop điều phối coroutine; DES Dispatcher vẫn kiểm soát event logic |
| Completion Notification | `Future`, `set_result()`, `set_exception()` | Có thể đánh thức coroutine đang chờ một kết quả |
| Synchronization and Causality | `await`, Future và quy tắc scheduler/Virtual Clock | `asyncio` không tự đảm bảo thứ tự nhân quả của event DES |
| Task Lifecycle Management | Task, `TaskGroup`, cancellation, timeout | Cần xác định rõ xử lý lỗi/hủy task và phân biệt timeout thực với timeout mô phỏng |

Đây là mối liên hệ kỹ thuật để phục vụ việc phân tích và thiết kế. Việc lựa chọn chính thức cơ chế nào cho từng thành phần cần được đối chiếu với implementation sketch và thống nhất trong nhóm.

---

## 9. Kết luận

Qua ba Listing, có thể rút ra các ý chính:

1. **Listing 1 – `gather()`:** Minh họa cách phối hợp nhiều coroutine và trả kết quả theo thứ tự đầu vào.
2. **Listing 2 – Task coordination và Event Loop management:** So sánh `gather()`, `TaskGroup`, `as_completed()`, `asyncio.run()`, `Runner` và cách tự quản lý Event Loop.
3. **Listing 3 – `Future`:** Minh họa cơ chế Producer cung cấp kết quả và Consumer chờ kết quả đó mà không block toàn bộ Event Loop.

Các Listing giúp hiểu cách Python hỗ trợ asynchronous operations. Khi áp dụng vào DES, cần giữ ranh giới rõ ràng: `asyncio` quản lý coroutine/task, còn DES Engine quản lý event, timestamp, Virtual Clock và quan hệ nhân quả.

---

## 10. Tài liệu tham khảo

- **System Performance Evaluation – The Queuing Systems-based Performance Evaluation Project**.
- Python Standard Library documentation – `asyncio`: <https://docs.python.org/3/library/asyncio.html>
- Python Standard Library documentation – Coroutines and Tasks: <https://docs.python.org/3/library/asyncio-task.html>
- Python Standard Library documentation – Futures: <https://docs.python.org/3/library/asyncio-future.html>

