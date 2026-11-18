import asyncio
import logging
import time
from typing import List

from bkitevsim.core.event import Event
from bkitevsim.queues.ladder_queue import LadderQueue
from bkitevsim.core.logical_coProcess import (
    BkSysCoEventLoop,
    BkSysCoLogicalProcess,
    TIMEOUT_ERROR,
)


# ==============================================================================
# TEST 1: Lỗi Bucket Wrap-around trong LadderQueue (t > 1024)
# ==============================================================================
def test_bug1_bucket_wraparound():
    lq = LadderQueue(bucket_width=1.0, num_buckets=1024)

    ev_early = Event(timestamp=1023.9, sender_id=1, receiver_id=2, event_type="EARLY")
    ev_late = Event(timestamp=1024.1, sender_id=1, receiver_id=2, event_type="LATE")

    lq.push(ev_early)
    lq.push(ev_late)

    first = lq.pop()
    second = lq.pop()

    assert first.event_type == "EARLY" and second.event_type == "LATE", (
        f"Sai thứ tự timestamp: pop lần 1 ra {first.event_type} (t={first.timestamp}), "
        f"lần 2 ra {second.event_type} (t={second.timestamp})"
    )


# ==============================================================================
# TEST 2: Lỗi NameError ('EVENT_TIMEOUT_ERROR' is not defined) khi hết timeout
# ==============================================================================
class TimeoutCrashLP(BkSysCoLogicalProcess):
    def __init__(self, lp_id: int):
        super().__init__(lp_id)
        self.caught_timeout = False
        self.unexpected_error = None

    async def coroutine_run(self):
        try:
            await self.wait_for("NEVER_ARRIVES", timeout=0.05)
        except TIMEOUT_ERROR:
            self.caught_timeout = True
        except Exception as e:
            self.unexpected_error = e


def test_bug2_timeout_exception_name():
    loop = BkSysCoEventLoop(end_time=5.0, bucket_width=1.0)
    lp = TimeoutCrashLP(lp_id=1)
    loop.register_lp(lp)
    lp.set_event_loop(loop)

    loop.run()

    assert lp.unexpected_error is None, f"Văng lỗi lạ: {repr(lp.unexpected_error)}"
    assert lp.caught_timeout, "Không bắt được TIMEOUT_ERROR đúng chuẩn"


# ==============================================================================
# TEST 3: Lỗi dùng Wall-Clock Time thay vì Simulation Time cho timeout
# ==============================================================================
class SimTimeoutWaiterLP(BkSysCoLogicalProcess):
    def __init__(self, lp_id: int, sim_timeout: float):
        super().__init__(lp_id)
        self.sim_timeout = sim_timeout
        self.timeout_at_sim_time = None

    async def coroutine_run(self):
        try:
            await self.wait_for("MISSING_ACK", timeout=self.sim_timeout)
        except TIMEOUT_ERROR:
            self.timeout_at_sim_time = self._event_loop.current_time


class BackgroundTickerLP(BkSysCoLogicalProcess):
    async def coroutine_run(self):
        # Đẩy thời gian mô phỏng tiến qua các mốc 1.0 -> 7.0
        for _ in range(7):
            await self.advance_time(1.0)


def test_bug3_simulation_time_timeout():
    loop = BkSysCoEventLoop(end_time=10.0, bucket_width=1.0)
    waiter = SimTimeoutWaiterLP(lp_id=1, sim_timeout=5.0)
    ticker = BackgroundTickerLP(lp_id=2)

    for lp in (waiter, ticker):
        loop.register_lp(lp)
        lp.set_event_loop(loop)

    start_wall = time.perf_counter()
    loop.run()
    elapsed_wall = time.perf_counter() - start_wall

    assert waiter.timeout_at_sim_time is not None, (
        "LP 1 không hề nổ timeout theo Simulation Time (bị treo theo wall-clock)"
    )
    assert abs(waiter.timeout_at_sim_time - 5.0) < 1e-6, (
        f"Timeout nổ sai mốc Simulation Time: kỳ vọng 5.0, thực tế {waiter.timeout_at_sim_time}"
    )
    assert elapsed_wall < 1.0, (
        f"Chạy mất {elapsed_wall:.2f}s wall-clock time (bị phụ thuộc đồng hồ thật)"
    )


# ==============================================================================
# TEST 4: Lỗi Race Condition trong wait_for() (mất event đến sớm / đọc trùng)
# ==============================================================================
class ReceiverLP(BkSysCoLogicalProcess):
    def __init__(self, lp_id: int):
        super().__init__(lp_id)
        self.early_msg = None
        self.normal_msg = None
        self.leftover_pending = -1

    async def coroutine_run(self):
        # 1. Ngủ tới t=2.0 trong khi Sender gửi "EARLY_DATA" ở t=1.0
        await self.advance_time(2.0)
        self.early_msg = await self.wait_for("EARLY_DATA", timeout=2.0)

        # 2. Đứng chờ sẵn "LIVE_DATA" trước khi Sender gửi ở t=3.0
        self.normal_msg = await self.wait_for("LIVE_DATA", timeout=3.0)
        self.leftover_pending = len(self._pending_events)


class SenderLP(BkSysCoLogicalProcess):
    async def coroutine_run(self):
        self.send_event(Event(timestamp=1.0, sender_id=2, receiver_id=1, event_type="EARLY_DATA", payload="msg_1"))
        self.send_event(Event(timestamp=3.0, sender_id=2, receiver_id=1, event_type="LIVE_DATA", payload="msg_2"))


def test_bug4_wait_for_race_condition():
    loop = BkSysCoEventLoop(end_time=10.0, bucket_width=1.0)
    rx = ReceiverLP(lp_id=1)
    tx = SenderLP(lp_id=2)

    for lp in (rx, tx):
        loop.register_lp(lp)
        lp.set_event_loop(loop)

    loop.run()

    assert rx.early_msg is not None and rx.early_msg.payload == "msg_1", (
        "Mất event đến sớm trước khi coroutine gọi wait_for()"
    )
    assert rx.normal_msg is not None and rx.normal_msg.payload == "msg_2", (
        "Không nhận được event khi đang chờ"
    )
    assert rx.leftover_pending == 0, (
        f"Event đã tiêu thụ vẫn còn sót {rx.leftover_pending} phần tử trong _pending_events (sẽ bị đọc trùng)"
    )


# ==============================================================================
# TEST 5: Lỗi đảo ngược điều kiện log khi LP bị treo (Stranded LPs)
# ==============================================================================
class StrandedLP(BkSysCoLogicalProcess):
    async def coroutine_run(self):
        # Chờ một event không bao giờ tới và không đặt timeout -> LP bị kẹt
        await self.wait_for("GHOST_EVENT")


class ListLogHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records: List[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord):
        self.records.append(record)


def test_bug5_stranded_lp_logging():
    co_logger = logging.getLogger("bkitevsim.core.logical_coProcess")
    handler = ListLogHandler()
    co_logger.addHandler(handler)
    old_level = co_logger.level
    co_logger.setLevel(logging.INFO)

    try:
        loop = BkSysCoEventLoop(end_time=10.0, bucket_width=1.0)
        lp = StrandedLP(lp_id=1)
        loop.register_lp(lp)
        lp.set_event_loop(loop)
        loop.run()
    finally:
        co_logger.removeHandler(handler)
        co_logger.setLevel(old_level)

    messages = [r.getMessage() for r in handler.records]
    has_stranded_warning = any("stranded LPs" in m for m in messages)
    false_complete_info = any("All LPs terminated" in m for m in messages)

    assert not false_complete_info, "Log sai: LP đang bị kẹt nhưng lại báo 'All LPs terminated'"
    assert has_stranded_warning, "Thiếu cảnh báo WARNING về 'stranded LPs'"


# ==============================================================================
# RUNNER
# ==============================================================================
if __name__ == "__main__":
    # Tắt log mặc định để output kết quả test gọn gàng
    logging.basicConfig(level=logging.CRITICAL)

    tests = [
        ("Bug 1 - Bucket Wrap-around (t > 1024)", test_bug1_bucket_wraparound),
        ("Bug 2 - NameError EVENT_TIMEOUT_ERROR", test_bug2_timeout_exception_name),
        ("Bug 3 - Simulation-time Timeout vs Wall-clock", test_bug3_simulation_time_timeout),
        ("Bug 4 - wait_for() Pending Buffer Race Condition", test_bug4_wait_for_race_condition),
        ("Bug 5 - Stranded LPs Inverted Log Condition", test_bug5_stranded_lp_logging),
    ]

    passed = 0
    print("=" * 65)
    for name, fn in tests:
        try:
            fn()
            print(f"[PASS] {name}")
            passed += 1
        except AssertionError as e:
            print(f"[FAIL] {name}\n       -> Chi tiết: {e}")
        except Exception as e:
            print(f"[ERR ] {name}\n       -> Exception: {type(e).__name__}: {e}")
    print("=" * 65)
    print(f"Tổng kết: {passed}/{len(tests)} test cases đạt.")