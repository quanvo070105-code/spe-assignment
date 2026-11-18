from __future__ import annotations
import asyncio
import logging
import uuid
import typing as tp

from .event import Event
from .logical_coProcess import (
    BkSysCoLogicalProcess,
    BkSysCoLPStatus,
    BkSysFuture,
    TIMEOUT_ERROR,
    CANCELLED_ERROR,
    FIRST_COMPLETED,
)
from .logical_process import BkSysLogicalProcessState

logger = logging.getLogger(__name__)


class CommunicationError(Exception):
    """Ngoại lệ khi giao tiếp giữa các LP gặp lỗi (sai receiver_id, tràn buffer, mất gói)."""
    pass


class ManagedCoLP(BkSysCoLogicalProcess):
    """
    Lớp cơ sở chuẩn Dev 1 bàn giao cho Dev 2 (Hàng đợi) và Dev 3 (Mạng API).
    Hỗ trợ:
      - Gửi/nhận bất đồng bộ không chặn (emit / recv_event)
      - Request-Response theo correlation_id (request / reply)
      - Simulation-time timeout & bắt lỗi giao tiếp (CommunicationError)
      - Quản lý vòng đời sub-task & dọn dẹp tự động khi hủy (spawn_task)
    """

    COMM_ERROR_EVENT = "__COMM_ERROR__"

    def __init__(
        self,
        lp_id: int,
        initial_state: tp.Optional[BkSysLogicalProcessState] = None,
        **kwargs,
    ):
        super().__init__(lp_id, initial_state, **kwargs)
        # Quản lý các future đang chờ phản hồi theo correlation_id
        self._corr_waiters: tp.Dict[str, BkSysFuture] = {}
        # Quản lý các sub-task con được spawn trong LP
        self._child_tasks: tp.Set[asyncio.Task] = set()

        # Tự động bọc coroutine_run của lớp con để đảm bảo luôn dọn dẹp task con khi thoát/hủy
        user_coro = self.coroutine_run

        async def _managed_entrypoint() -> None:
            try:
                await user_coro()
            finally:
                await self._cleanup_all_resources()
                self.finalize()

        self.coroutine_run = _managed_entrypoint  # type: ignore[method-assign]

    # ------------------------------------------------------------------
    # 1. Lên lịch sự kiện không chặn (Non-blocking Event Scheduling)
    # ------------------------------------------------------------------
    def emit(
        self,
        receiver_id: int,
        event_type: str,
        payload: tp.Any = None,
        delay: float = 0.0,
        correlation_id: tp.Optional[str] = None,
    ) -> str:
        """
        Gửi event tới receiver_id tại mốc (current_time + delay).
        Trả về correlation_id để theo dõi nếu cần.
        """
        if not self._event_loop:
            raise RuntimeError(f"LP {self.lp_id}: Event loop chưa được gán.")
        if delay < 0:
            raise ValueError("delay không được âm.")

        # Kiểm tra đích đến có tồn tại trong hệ thống không
        if receiver_id not in self._event_loop._lp_instances:
            raise CommunicationError(
                f"LP {self.lp_id} gửi tới LP {receiver_id} không tồn tại (event={event_type})."
            )

        cid = correlation_id or str(uuid.uuid4())
        wrapped_payload = self._pack_payload(payload, cid)

        ev = Event(
            timestamp=self._event_loop.current_time + delay,
            sender_id=self.lp_id,
            receiver_id=receiver_id,
            event_type=event_type,
            payload=wrapped_payload,
        )
        self.send_event(ev)
        return cid

    def report_comm_error(
        self,
        receiver_id: int,
        reason: str,
        correlation_id: tp.Optional[str] = None,
        delay: float = 0.0,
    ) -> None:
        """Gửi sự kiện báo lỗi giao tiếp (VD: tràn hàng đợi K) về lại LP nguồn."""
        if not self._event_loop or receiver_id not in self._event_loop._lp_instances:
            return
        ev = Event(
            timestamp=self._event_loop.current_time + delay,
            sender_id=self.lp_id,
            receiver_id=receiver_id,
            event_type=self.COMM_ERROR_EVENT,
            payload={"_corr_id": correlation_id, "reason": reason},
        )
        self.send_event(ev)

    # ------------------------------------------------------------------
    # 2. Điều khiển thời gian mô phỏng (Simulation Time)
    # ------------------------------------------------------------------
    async def sleep_sim(self, duration: float) -> float:
        """Tạm dừng coroutine đúng `duration` đơn vị Simulation Time."""
        if duration < 0:
            raise ValueError("duration không được âm.")
        if duration == 0:
            await asyncio.sleep(0)
            return self._event_loop.current_time if self._event_loop else self.local_virt_time
        return await self.advance_time(duration)

    # ------------------------------------------------------------------
    # 3. Nhận sự kiện & Request-Response bất đồng bộ
    # ------------------------------------------------------------------
    def handle_event(self, event: Event) -> None:
        """
        Định tuyến event đến đúng Future theo correlation_id nếu có coroutine đang chờ;
        nếu chưa có ai chờ thì đẩy vào _pending_events để không mất sự kiện.
        """
        cid = self._extract_corr_id(event)

        if cid and cid in self._corr_waiters:
            fut = self._corr_waiters.pop(cid)
            if not fut.done():
                if event.event_type == self.COMM_ERROR_EVENT:
                    reason = (
                        event.payload.get("reason", "Communication failure")
                        if isinstance(event.payload, dict)
                        else str(event.payload)
                    )
                    fut.set_exception(CommunicationError(reason))
                else:
                    fut.set_result(event)
            return

        # Nếu chưa có coroutine chờ theo correlation_id, buffer lại như mặc định
        super().handle_event(event)

    async def recv_event(
        self,
        event_type: str,
        sim_timeout: tp.Optional[float] = None,
        correlation_id: tp.Optional[str] = None,
    ) -> Event:
        """
        Chờ nhận sự kiện với tùy chọn Simulation-Time timeout và correlation_id.
        Tự động dọn dẹp waiter khi bị timeout hoặc task bị cancel.
        """
        if not self._event_loop:
            raise RuntimeError(f"LP {self.lp_id}: Event loop chưa được gán.")

        # Trường hợp 1: Chờ theo correlation_id (hỗ trợ đa luồng Request-Reply trên cùng 1 LP)
        if correlation_id is not None:
            # Kiểm tra buffer trước (tránh race condition nếu event đến trước khi await)
            for i, pending in enumerate(self._pending_events):
                if self._extract_corr_id(pending) == correlation_id and (
                    pending.event_type == event_type or pending.event_type == self.COMM_ERROR_EVENT
                ):
                    ev = self._pending_events.pop(i)
                    if ev.event_type == self.COMM_ERROR_EVENT:
                        reason = ev.payload.get("reason", "Communication failure") if isinstance(ev.payload, dict) else str(ev.payload)
                        raise CommunicationError(reason)
                    return ev

            if sim_timeout is not None and sim_timeout <= 0:
                raise TIMEOUT_ERROR(f"Timeout waiting for '{event_type}' (cid={correlation_id})")

            fut = self._create_future()
            self._corr_waiters[correlation_id] = fut
            self._event_loop._lp_status[self.lp_id] = BkSysCoLPStatus.WAITING_EVENT

            timer_fut: tp.Optional[BkSysFuture] = None
            if sim_timeout is not None:
                target_time = self._event_loop.current_time + sim_timeout
                timer_fut = self._create_future()
                self._event_loop._time_waiters.push(
                    (target_time, self.lp_id, timer_fut), priority=target_time
                )

            try:
                if timer_fut is None:
                    return await fut

                done, _ = await asyncio.wait([fut, timer_fut], return_when=FIRST_COMPLETED)
                if fut in done and not fut.cancelled():
                    timer_fut.cancel()
                    return fut.result()  # Nếu là CommunicationError sẽ tự raise tại đây

                fut.cancel()
                raise TIMEOUT_ERROR(
                    f"LP {self.lp_id}: Simulation timeout ({sim_timeout}) waiting for '{event_type}' (cid={correlation_id})"
                )
            finally:
                if timer_fut is not None and not timer_fut.done():
                    timer_fut.cancel()
                if not fut.done():
                    fut.cancel()
                self._corr_waiters.pop(correlation_id, None)
                if self._event_loop._lp_status.get(self.lp_id) != BkSysCoLPStatus.TERMINATED:
                    self._event_loop._lp_status[self.lp_id] = BkSysCoLPStatus.READY

        # Trường hợp 2: Chờ theo loại event thông thường (dùng wait_for đã fix của framework)
        return await self.wait_for(event_type, timeout=sim_timeout)

    async def request(
        self,
        receiver_id: int,
        req_type: str,
        resp_type: str,
        payload: tp.Any = None,
        delay: float = 0.0,
        sim_timeout: tp.Optional[float] = None,
    ) -> Event:
        """Gửi request và bất đồng bộ chờ đúng response tương ứng (dành cho Dev 3 API)."""
        cid = self.emit(
            receiver_id=receiver_id,
            event_type=req_type,
            payload=payload,
            delay=delay,
        )
        return await self.recv_event(
            event_type=resp_type,
            sim_timeout=sim_timeout,
            correlation_id=cid,
        )

    def reply(
        self,
        original_event: Event,
        resp_type: str,
        payload: tp.Any = None,
        delay: float = 0.0,
    ) -> str:
        """Phản hồi lại một request, tự động giữ nguyên correlation_id của request gốc."""
        cid = self._extract_corr_id(original_event)
        return self.emit(
            receiver_id=original_event.sender_id,
            event_type=resp_type,
            payload=payload,
            delay=delay,
            correlation_id=cid,
        )

    # ------------------------------------------------------------------
    # 4. Quản lý Vòng đời Sub-task (Creation, Cancellation, Cleanup)
    # ------------------------------------------------------------------
    def spawn_task(
        self, coro: tp.Coroutine[tp.Any, tp.Any, tp.Any], name: tp.Optional[str] = None
    ) -> asyncio.Task:
        """Tạo sub-task gắn với LP; tự động theo dõi và dọn dẹp khi hoàn tất hoặc hủy."""
        task = asyncio.create_task(coro, name=name)
        self._child_tasks.add(task)
        task.add_done_callback(self._on_child_task_done)
        return task

    def _on_child_task_done(self, task: asyncio.Task) -> None:
        self._child_tasks.discard(task)
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                logger.error(f"LP {self.lp_id} sub-task '{task.get_name()}' raised: {exc}")

    async def _cleanup_all_resources(self) -> None:
        """Hủy toàn bộ sub-task còn chạy và giải phóng các future đang treo."""
        pending_tasks = [t for t in self._child_tasks if not t.done()]
        for t in pending_tasks:
            t.cancel()
        if pending_tasks:
            await asyncio.gather(*pending_tasks, return_exceptions=True)
        self._child_tasks.clear()

        for cid, fut in list(self._corr_waiters.items()):
            if not fut.done():
                fut.cancel()
        self._corr_waiters.clear()

    # ------------------------------------------------------------------
    # Helpers đóng gói / trích xuất correlation_id & payload gốc
    # ------------------------------------------------------------------
    @staticmethod
    def _pack_payload(payload: tp.Any, cid: str) -> tp.Dict[str, tp.Any]:
        if isinstance(payload, dict):
            data = dict(payload)
            data["_corr_id"] = cid
            return data
        return {"_corr_id": cid, "data": payload}

    @staticmethod
    def _extract_corr_id(event: Event) -> tp.Optional[str]:
        if isinstance(event.payload, dict):
            return event.payload.get("_corr_id")
        return None

    @staticmethod
    def unwrap_payload(event: Event) -> tp.Any:
        """Lấy lại payload gốc mà Dev 2/3 đã truyền vào emit()/request()."""
        if isinstance(event.payload, dict):
            if "data" in event.payload and len(event.payload) == 2 and "_corr_id" in event.payload:
                return event.payload["data"]
            cleaned = dict(event.payload)
            cleaned.pop("_corr_id", None)
            return cleaned
        return event.payload