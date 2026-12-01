import random
from collections import deque
from typing import Any, List, Optional, Deque

from bkitevsim.core.event import Event
from bkitevsim.core.managed_colp import ManagedCoLP
from queueing.queue_config import QueueConfig


class Worker: # INTEGRATION — Dev 3: `current_request` is temporarily Any. Agree on the shared
              # Request representation and require a stable, unique request_id for correlation.
    
    def __init__(self, worker_id: int):
        self.worker_id = worker_id
        self.busy = False
        self.current_request = None
        self.service_start_time: Optional[float] = None
        self.service_completion_time: Optional[float] = None
        
class QueueNodeLP(ManagedCoLP):
    
    # INTEGRATION — Dev 3: confirm that incoming events use exactly `ARRIVAL` and
    # that their payload is the Request object itself (handle_event passes payload
    # directly to handle_arrival; it does not extract payload['request']).
    ARRIVAL_EVENT = "ARRIVAL"
    SERVICE_COMPLETION_EVENT = "SERVICE_COMPLETION"

    IN_SERVICE = "IN_SERVICE"
    QUEUED = "QUEUED"
    REJECTED = "REJECTED"
    
    COROUTINE_TIME_STEP = 0.1

    def __init__(self, lp_id: int, queue_config: QueueConfig, network_id=None, rng=None):
        
        super().__init__(lp_id)
        
        self.workers: List[Worker] = []
        self.current_waiting_queue: Deque[Any] = deque()  # Queue for waiting requests
        
        self.queue_config = queue_config
        self.network_id = network_id
        self.rng = rng or random.Random()
        self.service_records = []
        
        if queue_config.c is not None:
            for i in range(queue_config.c):
                self.workers.append(Worker(worker_id=i))
                
        self.active_requests: List[Any] = [] #for M/M/∞ model, we can have multiple active requests without a limit
        
        # INTEGRATION — Dev 4: this is a temporary local record list, not yet the
        # agreed shared trace schema. Agree on field names and whether to store a
        # request object or request_id. Completion/service-start records are also
        # needed by the final metrics pipeline.
        self.admission_records: List[dict] = []  # To store admission records for analysis
        
    def get_busy_worker(self) -> int:
        count = 0
        
        if self.queue_config.c is None:
            return len(self.active_requests)
        
        for worker in self.workers:
            if worker.busy:
                count += 1
                
        return count

    def get_queue_length(self) -> int:
        return len(self.current_waiting_queue)

    def get_current_total_requests(self) -> int:
        return self.get_busy_worker() + self.get_queue_length()

    def get_state(self) -> dict:
        return {
            "busy_workers": self.get_busy_worker(),
            "waiting_queue_length": self.get_queue_length(),
            "current_total_requests": self.get_current_total_requests(),
        }
        
    def find_idle_worker(self) -> Optional[Worker]:
        for worker in self.workers:
            if not worker.busy:
                return worker
        return None
    
    def start_infinite_service(self, request: Any) -> float:
            
        start_service_time = self.get_local_virt_time()
        service_duration = self._sample_service_time()
        completion_time = start_service_time + service_duration
        
        self.active_requests.append(request)
        self._record_service("SERVICE_START", request)
        
        self._schedule_service_completion(completion_time = completion_time,
                                        worker_id = None, request = request)
        
        return completion_time
    
    # INTEGRATION — Dev 4: agree whether these fields map to the common trace
    # schema (request_id, node, event_type, virtual timestamp, outcome).
    def record_admission(self, request: Any, outcome: str) -> None:
        self.admission_records.append({
            "timestamp": self.get_local_virt_time(),
            "node_id": self.lp_id,
            "request": request,
            "outcome": outcome,
            "busy_workers": self.get_busy_worker(),
            "waiting_queue_length": self.get_queue_length(),
            "current_total_requests": self.get_current_total_requests(),
        })
    
    # INTEGRATION — Dev 3: the current return value is only a local Python return.
    # When called from handle_event, the event sender does not receive this result.
    # Agree on an admission-result event/callback/future if Dev 3 needs to react to
    # REJECTED or other admission outcomes.
    
    def handle_arrival(self, request: Any):
        if self.queue_config.c is None:
            self.start_infinite_service(request)
            outcome = self.IN_SERVICE
            self.record_admission(request, outcome)
            return outcome
        
        idle_worker = self.find_idle_worker()
        if idle_worker is not None:
            self.start_service(idle_worker, request)
            outcome = self.IN_SERVICE
            
            self.record_admission(request, outcome)
            return outcome
        
        if self.queue_config.B is None or (len(self.current_waiting_queue) < self.queue_config.B):
            self.current_waiting_queue.append(request)
            outcome = self.QUEUED
            self.record_admission(request, outcome) 
            return outcome
        
        outcome = self.REJECTED
        self.record_admission(request, outcome)
        self._notify_network("NODE_BLOCKED", request)
        return outcome
    
    def handle_event(self, event: Event) -> None:
        if event.event_type == self.ARRIVAL_EVENT:
            self.set_local_virt_time(event.timestamp)
            request = self.unwrap_payload(event)
            self.handle_arrival(request)
        elif event.event_type == self.SERVICE_COMPLETION_EVENT:
            self.set_local_virt_time(event.timestamp)
            self.handle_completion(event.payload)
        else:
            super().handle_event(event)
            
    def _sample_service_time(self) -> float:
        return self.rng.expovariate(self.queue_config.mu) 
    
    # INTEGRATION — Dev 3: agree the request identifier and completion notification
    # contract. The payload below is only for this QueueNode's own completion event.
    # INTEGRATION — Dev 4: completion timestamps and service-start timestamps must
    # be represented in the shared trace if required by the node-level metrics.
    def _schedule_service_completion(self, completion_time: float, worker_id: Optional[int], request: Any) -> None:
        completed_event = Event(
            timestamp = completion_time,
            sender_id = self.lp_id,
            receiver_id = self.lp_id,
            event_type =  self.SERVICE_COMPLETION_EVENT,
            payload = {
                "worker_id": worker_id,
                "request": request
            },
        )
        self.send_event(completed_event)
        
    def start_service(self, worker: Worker, request: Any) -> float:
        
        if worker.busy:
            raise ValueError(f"Worker {worker.worker_id} is already busy.")
        
        start_service_time = self.get_local_virt_time()
        service_duration = self._sample_service_time()
        completion_time = start_service_time + service_duration
        
        self._record_service("SERVICE_START", request)
        worker.busy = True
        worker.current_request = request
        worker.service_start_time = start_service_time
        worker.service_completion_time = completion_time
        
        self._schedule_service_completion(completion_time = completion_time, 
                                          worker_id = worker.worker_id, request = request)
        
        return completion_time
    
    def start_new_request_service_in_queue(self, worker: Worker) -> Optional[Any]:
        
        if worker.busy:
            raise ValueError(f"Worker {worker.worker_id} is already busy.")
        
        if not self.current_waiting_queue:
            return None
        
        next_request = self.current_waiting_queue.popleft()
        
        self.start_service(worker, next_request)
        
        return next_request
    
    async def coroutine_run(self) -> None:
        await self.wait_until(self._event_loop.end_time)

    def _record_service(self, kind: str, request: Any) -> None:
        self.service_records.append({
            "timestamp": self.get_local_virt_time(),
            "node_id": self.lp_id,
            "request_id": request.request_id,
            "event_type": kind,
        })

    def _notify_network(self, event_type: str, request: Any) -> None:
        if self.network_id is None:
            return
        self.send_event(Event(
            timestamp=self.get_local_virt_time(),
            sender_id=self.lp_id,
            receiver_id=self.network_id,
            event_type=event_type,
            payload={"request_id": request.request_id},
        ))

    def handle_completion(self, payload: dict) -> None:
        worker_id = payload["worker_id"]
        request = payload["request"]
        completed_worker = None
        
        if worker_id is None:
            self.active_requests.remove(request)
        else:
            completed_worker = self.workers[worker_id]
            completed_worker.busy = False
            completed_worker.current_request = None
            completed_worker.service_start_time = None
            completed_worker.service_completion_time = None
           
        self._record_service("SERVICE_DONE", request)
        self._notify_network("NODE_DONE", request)
        
        if completed_worker is not None:
            self.start_new_request_service_in_queue(completed_worker)