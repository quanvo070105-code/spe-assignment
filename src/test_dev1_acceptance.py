import asyncio
import logging
from typing import List, Tuple

from bkitevsim.core.event import Event
from bkitevsim.core.logical_coProcess import (
    BkSysCoEventLoop,
    TIMEOUT_ERROR,
    CANCELLED_ERROR,
)
from bkitevsim.core.managed_colp import ManagedCoLP, CommunicationError


# ==============================================================================
# NGHIỆM THU 1: Trace LP A chờ kết quả trong khi LP B vẫn tiến
# ==============================================================================
class ClientLP_A(ManagedCoLP):
    def __init__(self, lp_id: int, server_id: int, trace_log: List[str]):
        super().__init__(lp_id)
        self.server_id = server_id
        self.trace_log = trace_log
        self.response_data = None
        self.resumed_at = None

    async def coroutine_run(self):
        t0 = self._event_loop.current_time
        self.trace_log.append(f"[t={t0:.1f}] LP_A: Gửi REQ tới LP_C và tạm dừng chờ RESP...")
        resp = await self.request(
            receiver_id=self.server_id,
            req_type="API_REQ",
            resp_type="API_RESP",
            payload={"query": "get_stats"},
            sim_timeout=10.0,
        )
        self.resumed_at = self._event_loop.current_time
        self.response_data = self.unwrap_payload(resp)
        self.trace_log.append(
            f"[t={self.resumed_at:.1f}] LP_A: Thức dậy! Nhận kết quả = {self.response_data}"
        )


class WorkerLP_B(ManagedCoLP):
    def __init__(self, lp_id: int, trace_log: List[str]):
        super().__init__(lp_id)
        self.trace_log = trace_log
        self.ticks: List[float] = []

    async def coroutine_run(self):
        for step in range(1, 6):
            await self.sleep_sim(1.0)
            now = self._event_loop.current_time
            self.ticks.append(now)
            self.trace_log.append(f"[t={now:.1f}] LP_B: Vẫn đang chạy độc lập (bước {step})")


class ServerLP_C(ManagedCoLP):
    def __init__(self, lp_id: int, trace_log: List[str]):
        super().__init__(lp_id)
        self.trace_log = trace_log

    async def coroutine_run(self):
        req = await self.recv_event("API_REQ", sim_timeout=5.0)
        t_recv = self._event_loop.current_time
        self.trace_log.append(f"[t={t_recv:.1f}] LP_C: Nhận REQ, xử lý mất 5.0 đơn vị thời gian...")
        await self.sleep_sim(5.0)
        self.reply(req, resp_type="API_RESP", payload={"status": 200, "ok": True})


def test_acceptance_1_nonblocking_trace():
    trace_log: List[str] = []
    loop = BkSysCoEventLoop(end_time=10.0, bucket_width=1.0)

    lp_a = ClientLP_A(lp_id=1, server_id=3, trace_log=trace_log)
    lp_b = WorkerLP_B(lp_id=2, trace_log=trace_log)
    lp_c = ServerLP_C(lp_id=3, trace_log=trace_log)

    for lp in (lp_a, lp_b, lp_c):
        loop.register_lp(lp)
        lp.set_event_loop(loop)

    loop.run()

    print("\n--- TRACE NGHIỆM THU 1 (A chờ kết quả, B vẫn tiến) ---")
    for line in trace_log:
        print(" ", line)

    assert lp_b.ticks == [1.0, 2.0, 3.0, 4.0, 5.0], f"LP B không tiến đều: {lp_b.ticks}"
    assert lp_a.resumed_at == 5.0, f"LP A thức dậy sai thời điểm: {lp_a.resumed_at}"
    assert lp_a.response_data == {"status": 200, "ok": True}


# ==============================================================================
# NGHIỆM THU 2: Event qua ranh giới Bucket & Tie-breaking cùng Timestamp
# ==============================================================================
class OrderRecorderLP(ManagedCoLP):
    def __init__(self, lp_id: int):
        super().__init__(lp_id)
        self.execution_order: List[Tuple[float, str]] = []

    def handle_event(self, event: Event) -> None:
        # Ghi nhận thứ tự thực tế mà Dispatcher giao sự kiện cho LP
        self.execution_order.append((event.timestamp, event.event_type))
        super().handle_event(event)

    async def coroutine_run(self):
        # Chờ đến cuối mô phỏng để nhận hết các sự kiện đã lên lịch
        await self.sleep_sim(1030.0)


def test_acceptance_2_bucket_boundary_and_tie_breaking():
    loop = BkSysCoEventLoop(end_time=1050.0, bucket_width=1.0)
    lp = OrderRecorderLP(lp_id=1)
    loop.register_lp(lp)
    lp.set_event_loop(loop)

    # Đẩy sự kiện xáo trộn qua ranh giới bucket (0.999 -> 1.000 -> 1.001)
    # và vượt ngưỡng 1024 buckets (1025.5), kèm 3 sự kiện trùng timestamp = 1.000
    events = [
        Event(timestamp=1.001, sender_id=1, receiver_id=1, event_type="AFTER_BOUNDARY_1.001"),
        Event(timestamp=1025.5, sender_id=1, receiver_id=1, event_type="WRAP_OVER_1024"),
        Event(timestamp=1.000, sender_id=1, receiver_id=1, event_type="TIE_FIRST"),
        Event(timestamp=0.999, sender_id=1, receiver_id=1, event_type="BEFORE_BOUNDARY_0.999"),
        Event(timestamp=1.000, sender_id=1, receiver_id=1, event_type="TIE_SECOND"),
        Event(timestamp=1.000, sender_id=1, receiver_id=1, event_type="TIE_THIRD"),
    ]
    for ev in events:
        loop.schedule_event(ev)

    loop.run()

    expected = [
        (0.999, "BEFORE_BOUNDARY_0.999"),
        (1.000, "TIE_FIRST"),
        (1.000, "TIE_SECOND"),
        (1.000, "TIE_THIRD"),
        (1.001, "AFTER_BOUNDARY_1.001"),
        (1025.5, "WRAP_OVER_1024"),
    ]
    assert lp.execution_order == expected, (
        f"Sai thứ tự bucket/tie-breaking:\n  Kỳ vọng: {expected}\n  Thực tế: {lp.execution_order}"
    )


# ==============================================================================
# NGHIỆM THU 3: Hủy Task (Cancellation) & Dọn dẹp Waiter sạch sẽ
# ==============================================================================
class CancellationLP(ManagedCoLP):
    def __init__(self, lp_id: int):
        super().__init__(lp_id)
        self.task1_cancelled = False
        self.task2_received = None

    async def _worker_1(self):
        try:
            await self.recv_event("EVENT_FOR_TASK_1", sim_timeout=10.0)
        except CANCELLED_ERROR:
            self.task1_cancelled = True
            raise

    async def _worker_2(self):
        ev = await self.recv_event("EVENT_FOR_TASK_2", sim_timeout=10.0)
        self.task2_received = self.unwrap_payload(ev)

    async def coroutine_run(self):
        t1 = self.spawn_task(self._worker_1(), name="worker_1")
        t2 = self.spawn_task(self._worker_2(), name="worker_2")

        # Tại t=2.0, chủ động hủy task 1 trong khi task 2 vẫn chờ
        await self.sleep_sim(2.0)
        t1.cancel()
        await asyncio.gather(t1, return_exceptions=True)

        # Kiểm tra ngay sau khi hủy: không còn waiter rò rỉ trong event loop
        leaked = len(self._event_loop._event_waiters.get("EVENT_FOR_TASK_1", []))
        assert leaked == 0, f"Rò rỉ {leaked} waiter sau khi cancel task 1!"

        # Chờ task 2 nhận sự kiện tại t=3.0
        await t2


def test_acceptance_3_task_cancellation_and_cleanup():
    loop = BkSysCoEventLoop(end_time=10.0, bucket_width=1.0)
    lp = CancellationLP(lp_id=1)
    loop.register_lp(lp)
    lp.set_event_loop(loop)

    # Bắn cả 2 sự kiện ở t=3.0 (sau khi task 1 đã bị hủy ở t=2.0)
    loop.schedule_event(Event(timestamp=3.0, sender_id=1, receiver_id=1, event_type="EVENT_FOR_TASK_1", payload="ignored"))
    loop.schedule_event(Event(timestamp=3.0, sender_id=1, receiver_id=1, event_type="EVENT_FOR_TASK_2", payload="ok_data"))

    loop.run()

    assert lp.task1_cancelled, "Task 1 không nhận được CancelledError"
    assert lp.task2_received == "ok_data", "Task 2 bị ảnh hưởng khi Task 1 hủy"
    assert len(lp._child_tasks) == 0, "Vẫn còn sub-task sót lại trong _child_tasks"


# ==============================================================================
# NGHIỆM THU 4: Simulation-Time Timeout & Lỗi giao tiếp (CommunicationError)
# ==============================================================================
class ErrorHandlingLP(ManagedCoLP):
    def __init__(self, lp_id: int, busy_server_id: int):
        super().__init__(lp_id)
        self.busy_server_id = busy_server_id
        self.timeout_triggered_at = None
        self.invalid_dst_caught = False
        self.server_drop_caught = False

    async def coroutine_run(self):
        # 4a. Kiểm tra Simulation-time Timeout (t=0.0 + 2.5 = 2.5)
        try:
            await self.recv_event("UNREACHABLE_EVENT", sim_timeout=2.5)
        except TIMEOUT_ERROR:
            self.timeout_triggered_at = self._event_loop.current_time

        # 4b. Kiểm tra gửi tới LP không tồn tại (receiver_id = 999)
        try:
            self.emit(receiver_id=999, event_type="PING")
        except CommunicationError:
            self.invalid_dst_caught = True

        # 4c. Kiểm tra server đích báo lỗi tràn hàng đợi (COMM_ERROR -> CommunicationError)
        try:
            await self.request(
                receiver_id=self.busy_server_id,
                req_type="WORK",
                resp_type="WORK_DONE",
                sim_timeout=5.0,
            )
        except CommunicationError as e:
            assert "Queue full" in str(e)
            self.server_drop_caught = True


class FullQueueServerLP(ManagedCoLP):
    async def coroutine_run(self):
        req = await self.recv_event("WORK", sim_timeout=10.0)
        cid = self._extract_corr_id(req)
        # Giả lập hàng đợi đầy -> báo lỗi giao tiếp về lại client sau 0.5 đơn vị thời gian
        self.report_comm_error(
            receiver_id=req.sender_id,
            reason="Queue full (M/M/1/K capacity exceeded)",
            correlation_id=cid,
            delay=0.5,
        )


def test_acceptance_4_timeout_and_comm_errors():
    loop = BkSysCoEventLoop(end_time=10.0, bucket_width=1.0)
    client = ErrorHandlingLP(lp_id=1, busy_server_id=2)
    server = FullQueueServerLP(lp_id=2)

    for lp in (client, server):
        loop.register_lp(lp)
        lp.set_event_loop(loop)

    loop.run()

    assert client.timeout_triggered_at == 2.5, (
        f"Timeout nổ sai thời điểm: {client.timeout_triggered_at}"
    )
    assert client.invalid_dst_caught, "Không bắt được CommunicationError khi gửi sai receiver_id"
    assert client.server_drop_caught, "Không bắt được CommunicationError khi server báo tràn hàng đợi"


# ==============================================================================
# RUNNER
# ==============================================================================
if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)

    suite = [
        ("Nghiệm thu 1: Trace A chờ kết quả, B vẫn tiến", test_acceptance_1_nonblocking_trace),
        ("Nghiệm thu 2: Ranh giới Bucket & Tie-breaking", test_acceptance_2_bucket_boundary_and_tie_breaking),
        ("Nghiệm thu 3: Hủy Task & Dọn dẹp tài nguyên", test_acceptance_3_task_cancellation_and_cleanup),
        ("Nghiệm thu 4: Sim-Timeout & CommunicationError", test_acceptance_4_timeout_and_comm_errors),
    ]

    passed = 0
    print("\n" + "=" * 68)
    for title, test_fn in suite:
        try:
            test_fn()
            print(f"[PASS] {title}")
            passed += 1
        except Exception as e:
            print(f"[FAIL] {title}\n       -> {type(e).__name__}: {e}")
    print("=" * 68)
    print(f"KẾT QUẢ NGHIỆM THU DEV 1: {passed}/{len(suite)} tiêu chí ĐẠT.")