from dataclasses import dataclass
import unittest

from bkitevsim.core.event import Event
from bkitevsim.core.logical_coProcess import BkSysCoEventLoop
from bkitevsim.core.managed_colp import ManagedCoLP
from queueing.queue_config import QueueConfig
from queueing.queue_node import QueueNodeLP


@dataclass(frozen=True)
class Request:
    request_id: int


class FixedRNG:
    def __init__(self, service_times):
        self.service_times = list(service_times)
        self.index = 0

    def expovariate(self, rate):
        if self.index >= len(self.service_times):
            raise AssertionError("Test did not provide enough service-time samples")
        value = self.service_times[self.index]
        self.index += 1
        return value


class RecordingQueueNode(QueueNodeLP):
    def __init__(self, *args, **kwargs):
        self.scheduled_completions = []
        super().__init__(*args, **kwargs)

    def _schedule_service_completion(self, completion_time, worker_id, request):
        self.scheduled_completions.append({
            "timestamp": completion_time,
            "worker_id": worker_id,
            "request": request,
        })


def make_node(model, c, B, service_times=None, lp_id=10):
    config = QueueConfig(model, c, B, 1.0)
    if service_times is None:
        service_times = [1.0] * 30
    return RecordingQueueNode(
        lp_id=lp_id,
        queue_config=config,
        rng=FixedRNG(service_times),
    )


def drain_completions(node):
    while node.scheduled_completions:
        index = min(
            range(len(node.scheduled_completions)),
            key=lambda i: node.scheduled_completions[i]["timestamp"],
        )
        completed = node.scheduled_completions.pop(index)
        node.set_local_virt_time(completed["timestamp"])
        node.handle_completion({
            "worker_id": completed["worker_id"],
            "request": completed["request"],
        })


class QueueNodeInitializationTests(unittest.TestCase):
    def test_initial_state_for_all_six_models(self):
        cases = [
            ("M/M/1", 1, None, 1),
            ("M/M/1/K", 1, 5, 1),
            ("M/M/∞", None, 0, 0),
            ("M/M/n/n", 2, 0, 2),
            ("M/M/c", 4, None, 4),
            ("M/M/c/K", 2, 5, 2),
        ]
        for model, c, B, expected_workers in cases:
            with self.subTest(model=model):
                node = make_node(model, c, B)
                self.assertEqual(len(node.workers), expected_workers)
                self.assertEqual(node.get_busy_worker(), 0)
                self.assertEqual(node.get_queue_length(), 0)
                self.assertEqual(node.get_current_total_requests(), 0)
                self.assertEqual(node.get_state(), {
                    "busy_workers": 0,
                    "waiting_queue_length": 0,
                    "current_total_requests": 0,
                })


class QueueNodeAdmissionTests(unittest.TestCase):
    def test_mm1_immediate_service_then_unbounded_waiting(self):
        node = make_node("M/M/1", 1, None)
        requests = [Request(i) for i in range(1, 4)]

        outcomes = [node.handle_arrival(request) for request in requests]

        self.assertEqual(outcomes, [node.IN_SERVICE, node.QUEUED, node.QUEUED])
        self.assertEqual(node.get_state(), {
            "busy_workers": 1,
            "waiting_queue_length": 2,
            "current_total_requests": 3,
        })
        self.assertEqual([r.request_id for r in node.current_waiting_queue], [2, 3])
        self.assertEqual([r["outcome"] for r in node.admission_records], outcomes)

    def test_mm1k_accepts_exact_capacity_and_rejects_next_request(self):
        node = make_node("M/M/1/K", 1, 2)
        outcomes = [node.handle_arrival(Request(i)) for i in range(1, 5)]

        self.assertEqual(outcomes, [node.IN_SERVICE, node.QUEUED, node.QUEUED, node.REJECTED])
        self.assertEqual(node.queue_config.K, 3)
        self.assertEqual(node.get_current_total_requests(), 3)
        self.assertLessEqual(node.get_current_total_requests(), node.queue_config.K)
        self.assertEqual(
            [record["current_total_requests"] for record in node.admission_records],
            [1, 2, 3, 3],
        )

    def test_mminf_accepts_all_requests_without_finite_workers(self):
        node = make_node("M/M/∞", None, 0, [1.0, 2.0, 3.0])
        requests = [Request(i) for i in range(1, 4)]

        outcomes = [node.handle_arrival(request) for request in requests]

        self.assertEqual(outcomes, [node.IN_SERVICE] * 3)
        self.assertEqual(len(node.workers), 0)
        self.assertEqual(node.get_busy_worker(), 3)
        self.assertEqual(node.get_queue_length(), 0)
        self.assertEqual(node.get_current_total_requests(), 3)
        self.assertEqual(len(node.scheduled_completions), 3)

    def test_mmn_n_no_waiting_and_rejects_when_all_servers_busy(self):
        node = make_node("M/M/n/n", 2, 0)
        outcomes = [node.handle_arrival(Request(i)) for i in range(1, 4)]

        self.assertEqual(outcomes, [node.IN_SERVICE, node.IN_SERVICE, node.REJECTED])
        self.assertEqual(node.get_busy_worker(), 2)
        self.assertEqual(node.get_queue_length(), 0)
        self.assertEqual(node.get_current_total_requests(), 2)

    def test_mmc_uses_unbounded_fcfs_queue(self):
        node = make_node("M/M/c", 2, None)
        requests = [Request(i) for i in range(1, 5)]
        outcomes = [node.handle_arrival(request) for request in requests]

        self.assertEqual(outcomes, [node.IN_SERVICE, node.IN_SERVICE, node.QUEUED, node.QUEUED])
        self.assertEqual([r.request_id for r in node.current_waiting_queue], [3, 4])
        self.assertEqual(node.get_current_total_requests(), 4)

    def test_mmck_respects_server_plus_buffer_capacity(self):
        node = make_node("M/M/c/K", 2, 2)
        requests = [Request(i) for i in range(1, 6)]
        outcomes = [node.handle_arrival(request) for request in requests]

        self.assertEqual(
            outcomes,
            [node.IN_SERVICE, node.IN_SERVICE, node.QUEUED, node.QUEUED, node.REJECTED],
        )
        self.assertEqual(node.queue_config.K, 4)
        self.assertEqual(node.get_current_total_requests(), 4)
        self.assertLessEqual(node.get_current_total_requests(), node.queue_config.K)

    def test_four_worker_variants_for_n_n_and_c_models(self):
        
        no_buffer = make_node("M/M/n/n", 4, 0)
        outcomes = [no_buffer.handle_arrival(Request(i)) for i in range(1, 6)]
        self.assertEqual(outcomes, [no_buffer.IN_SERVICE] * 4 + [no_buffer.REJECTED])
        self.assertEqual(no_buffer.get_current_total_requests(), 4)

        unbounded = make_node("M/M/c", 4, None)
        outcomes = [unbounded.handle_arrival(Request(i)) for i in range(1, 7)]
        self.assertEqual(outcomes, [unbounded.IN_SERVICE] * 4 + [unbounded.QUEUED] * 2)
        self.assertEqual(unbounded.get_busy_worker(), 4)
        self.assertEqual(unbounded.get_queue_length(), 2)

        finite = make_node("M/M/c/K", 4, 5)
        self.assertEqual(finite.queue_config.K, 9)

class QueueNodeStateInvariantTests(unittest.TestCase):

    def assert_state_invariant(self, node):
        
        busy_count = sum(1 for worker in node.workers if worker.busy)
        waiting_count = len(node.current_waiting_queue)
        total_count = node.get_current_total_requests()

        self.assertEqual(node.get_busy_worker(), busy_count)
        self.assertEqual(node.get_queue_length(), waiting_count)
        self.assertEqual(total_count, waiting_count + busy_count)

        self.assertLessEqual(busy_count, node.queue_config.c)
        self.assertLessEqual(waiting_count, node.queue_config.B)
        self.assertLessEqual(total_count, node.queue_config.K)

    def test_state_invariant_holds_after_each_arrival_and_completion(self):
        cases = [
            ("M/M/1/K", 1, 2, 5),
            ("M/M/n/n", 2, 0, 4),
            ("M/M/c/K", 2, 2, 6),
        ]

        for model, c, buffer_size, request_count in cases:
            with self.subTest(model=model):
                node = make_node(model, c, buffer_size)
                self.assert_state_invariant(node)

                for request_id in range(1, request_count + 1):
                    node.handle_arrival(Request(request_id))
                    self.assert_state_invariant(node)

                while node.scheduled_completions:
                    next_index = min(
                        range(len(node.scheduled_completions)),
                        key=lambda i: node.scheduled_completions[i]["timestamp"],
                    )
                    completion = node.scheduled_completions.pop(next_index)
                    node.set_local_virt_time(completion["timestamp"])
                    node.handle_completion({
                        "worker_id": completion["worker_id"],
                        "request": completion["request"],
                    })
                    self.assert_state_invariant(node)

                self.assertEqual(node.get_current_total_requests(), 0)

class QueueNodeServiceAndFCFSTests(unittest.TestCase):
    def test_fcfs_dispatches_oldest_waiting_request_after_completion(self):
        node = make_node("M/M/1", 1, None, [1.0, 1.0, 1.0])
        requests = [Request(i) for i in range(1, 4)]

        node.handle_arrival(requests[0])
        node.handle_arrival(requests[1])
        node.handle_arrival(requests[2])

        first_completion = node.scheduled_completions.pop(0)
        node.set_local_virt_time(first_completion["timestamp"])
        node.handle_completion({
            "worker_id": first_completion["worker_id"],
            "request": first_completion["request"],
        })

        self.assertIs(node.workers[0].current_request, requests[1])
        self.assertEqual([r.request_id for r in node.current_waiting_queue], [3])
        self.assertEqual(node.workers[0].service_start_time, 1.0)

    def test_completion_releases_worker_and_drains_fcfs_queue(self):
        node = make_node("M/M/1", 1, None, [1.0, 1.0, 1.0])
        requests = [Request(i) for i in range(1, 4)]
        for request in requests:
            node.handle_arrival(request)

        drain_completions(node)

        self.assertEqual(node.get_busy_worker(), 0)
        self.assertEqual(node.get_queue_length(), 0)
        self.assertEqual(node.get_current_total_requests(), 0)
        service_starts = [r["request_id"] for r in node.service_records
                          if r["event_type"] == "SERVICE_START"]
        service_done = [r["request_id"] for r in node.service_records
                        if r["event_type"] == "SERVICE_DONE"]
        self.assertEqual(service_starts, [1, 2, 3])
        self.assertEqual(service_done, [1, 2, 3])

    def test_mminf_completions_are_independent(self):
        node = make_node("M/M/∞", None, 0, [3.0, 1.0, 2.0])
        requests = [Request(i) for i in range(1, 4)]
        for request in requests:
            node.handle_arrival(request)

        drain_completions(node)

        self.assertEqual(node.active_requests, [])
        done_ids = [r["request_id"] for r in node.service_records
                    if r["event_type"] == "SERVICE_DONE"]
        self.assertEqual(done_ids, [2, 3, 1])

    def test_worker_cannot_start_two_requests_at_once(self):
        node = make_node("M/M/1", 1, None)
        worker = node.workers[0]
        worker.busy = True
        with self.assertRaises(ValueError):
            node.start_service(worker, Request(1))

    def test_idle_worker_and_state_after_empty_completion(self):
        node = make_node("M/M/1", 1, None, [0.5])
        request = Request(1)
        node.handle_arrival(request)
        completion = node.scheduled_completions.pop(0)
        node.set_local_virt_time(completion["timestamp"])
        node.handle_completion({"worker_id": 0, "request": request})

        self.assertFalse(node.workers[0].busy)
        self.assertIsNone(node.workers[0].current_request)
        self.assertIsNotNone(node.find_idle_worker())
        self.assertEqual(node.get_current_total_requests(), 0)


class EventCollector(ManagedCoLP):
    def __init__(self, lp_id):
        super().__init__(lp_id)
        self.received_events = []

    def handle_event(self, event):
        self.received_events.append(event)

    async def coroutine_run(self):
        await self.wait_until(self._event_loop.end_time)


class QueueNodeEventLoopTests(unittest.TestCase):
    def test_all_six_models_complete_through_real_event_loop(self):
        cases = [
            ("M/M/1", 1, None, 3, ["IN_SERVICE", "QUEUED", "QUEUED"]),
            ("M/M/1/K", 1, 5, 7,
             ["IN_SERVICE"] + ["QUEUED"] * 5 + ["REJECTED"]),
            ("M/M/∞", None, 0, 3, ["IN_SERVICE", "IN_SERVICE", "IN_SERVICE"]),
            ("M/M/n/n", 2, 0, 3, ["IN_SERVICE", "IN_SERVICE", "REJECTED"]),
            ("M/M/c", 2, None, 4, ["IN_SERVICE", "IN_SERVICE", "QUEUED", "QUEUED"]),
            ("M/M/c/K", 2, 5, 8,
             ["IN_SERVICE"] * 2 + ["QUEUED"] * 5 + ["REJECTED"]),
        ]

        for model, c, B, request_count, expected in cases:
            with self.subTest(model=model):
                node = QueueNodeLP(
                    lp_id=10,
                    queue_config=QueueConfig(model, c, B, 1.0),
                    rng=FixedRNG([1.0] * 50),
                )
                loop = BkSysCoEventLoop(end_time=10.0)
                loop.register_lp(node)
                node.set_event_loop(loop)

                for request_id in range(1, request_count + 1):
                    loop.schedule_event(Event(
                        timestamp=(request_id - 1) * 0.1,
                        sender_id=20,
                        receiver_id=10,
                        event_type=QueueNodeLP.ARRIVAL_EVENT,
                        payload=Request(request_id),
                    ))

                stats = loop.run()

                self.assertGreater(stats["events_processed"], 0)
                self.assertEqual(
                    [record["outcome"] for record in node.admission_records],
                    expected,
                )
                self.assertEqual(node.get_current_total_requests(), 0)
                self.assertEqual(node.get_queue_length(), 0)
                if node.queue_config.K is not None:
                    self.assertTrue(all(
                        record["current_total_requests"] <= node.queue_config.K
                        for record in node.admission_records
                    ))
                if node.queue_config.c is not None:
                    self.assertLessEqual(node.get_busy_worker(), node.queue_config.c)
                done_records = [r for r in node.service_records
                                if r["event_type"] == "SERVICE_DONE"]
                expected_done = expected.count("IN_SERVICE") + expected.count("QUEUED")
                self.assertEqual(len(done_records), expected_done)

    def test_arrival_payload_wrapped_by_managed_colp_can_be_unwrapped(self):
        node = QueueNodeLP(
            lp_id=10,
            queue_config=QueueConfig("M/M/1", 1, None, 1.0),
            rng=FixedRNG([1.0]),
        )
        loop = BkSysCoEventLoop(end_time=3.0)
        loop.register_lp(node)
        node.set_event_loop(loop)

        request = Request(99)
        wrapped = node._pack_payload(request, "test-correlation-id")
        loop.schedule_event(Event(
            timestamp=0.0,
            sender_id=20,
            receiver_id=10,
            event_type=node.ARRIVAL_EVENT,
            payload=wrapped,
        ))

        loop.run()
        self.assertEqual(len(node.admission_records), 1)
        self.assertIs(node.service_records[0]["request_id"], 99)
        self.assertEqual(node.get_current_total_requests(), 0)


    def test_node_blocked_and_node_done_notifications_reach_network(self):
        node = QueueNodeLP(
            lp_id=10,
            queue_config=QueueConfig("M/M/1/K", 1, 0, 1.0),
            network_id=20,
            rng=FixedRNG([1.0]),
        )
        network = EventCollector(lp_id=20)
        loop = BkSysCoEventLoop(end_time=3.0)

        for lp in (node, network):
            loop.register_lp(lp)
            lp.set_event_loop(loop)

        loop.schedule_event(Event(0.0, 20, 10, "ARRIVAL", Request(1)))
        loop.schedule_event(Event(0.1, 20, 10, "ARRIVAL", Request(2)))
        loop.run()

        received = [
            (event.event_type, event.payload["request_id"])
            for event in network.received_events
        ]
        self.assertEqual(received, [("NODE_BLOCKED", 2), ("NODE_DONE", 1)])

    def test_mminf_completion_sends_node_done_notification(self):
        node = QueueNodeLP(
            lp_id=10,
            queue_config=QueueConfig("M/M/∞", None, 0, 1.0),
            network_id=20,
            rng=FixedRNG([0.5]),
        )
        network = EventCollector(lp_id=20)
        loop = BkSysCoEventLoop(end_time=2.0)
        for lp in (node, network):
            loop.register_lp(lp)
            lp.set_event_loop(loop)

        loop.schedule_event(Event(0.0, 20, 10, "ARRIVAL", Request(7)))
        loop.run()

        self.assertEqual(len(node.active_requests), 0)
        self.assertEqual(
            [(event.event_type, event.payload["request_id"])
             for event in network.received_events],
            [("NODE_DONE", 7)],
        )
    
if __name__ == "__main__":
    unittest.main(verbosity=2)
