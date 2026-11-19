"""Connect the existing Dev2 QueueNode to Dev3 events and record service starts.
Admission, FCFS ordering, and worker scheduling remain in the Dev2 base class.
"""
import asyncio
from network.api_network import ArrivalClientLP
from bkitevsim.core.event import Event
from queueing.queue_node import QueueNodeLP


class MeasuredNode(QueueNodeLP):
    def __init__(self, node_id, config, rng):
        super().__init__(node_id, config)
        self.rng = rng
        self.starts = []

    def _sample_service_time(self):
        return self.rng.expovariate(self.queue_config.mu)

    def handle_arrival(self, request):
        result = super().handle_arrival(request)
        if result == self.REJECTED:
            self.notify("NODE_BLOCKED", request)
        return result

    def start_service(self, worker, request):
        end = super().start_service(worker, request)
        self.starts.append((request.request_id, self.local_virt_time))
        return end

    def handle_completion(self, payload):
        super().handle_completion(payload)
        self.notify("NODE_DONE", payload["request"])

    def notify(self, kind, request):
        self.send_event(Event(
            timestamp=self.local_virt_time, sender_id=self.lp_id,
            receiver_id=2, event_type=kind,
            payload={"request_id": request.request_id},
        ))

    async def coroutine_run(self):
        # Queue transitions use DES events; no periodic polling is needed.
        await self.wait_until(self._event_loop.end_time)


class MeasuredClient(ArrivalClientLP):
    """Yield after spawning a scripted arrival before requesting a later time."""

    async def coroutine_run(self):
        if self.arrivals is None:
            await super().coroutine_run()
            return
        for request_id, arrival_time in enumerate(self.arrivals, 1):
            await self.wait_until(arrival_time)
            self.spawn_task(self._submit(request_id))
            # Yield an asyncio turn; this does not advance simulation time.
            await asyncio.sleep(0)
        if self._child_tasks:
            await asyncio.gather(*list(self._child_tasks))
