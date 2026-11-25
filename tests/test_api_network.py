"""Six small boundary cases with hand-calculated expectations."""
import unittest
from .measure_api import run_model, measure
from queueing.queue_config import QueueConfig


def example(arrivals, p_db=1, duration=4, drain=4):
    configs = {3: QueueConfig("M/M/1/K", 1, 1, 1),
               4: QueueConfig("M/M/1/K", 1, 0, 1),
               5: QueueConfig("M/M/1/K", 1, 0, 1)}
    return run_model(1, p_db, duration, drain=drain, arrivals=arrivals,
                     configs=configs, service_times={3: 0.5, 4: 2, 5: 2})


class ApiNetworkTests(unittest.TestCase):
    def test_1_idle_node_serves_immediately(self):
        network, nodes = example([0])
        metrics = measure(network, 4)
        self.assertEqual(nodes[3].starts, [(1, 0)])
        self.assertEqual(metrics["mean_response"], 2.5)

    def test_2_fcfs_and_worker_reuse(self):
        network, nodes = example([0, 0.1])
        self.assertEqual([entry[0].generated_at for entry in network.requests.values()], [0, 0.1])
        # Request 2 starts at 0.5, after waiting 0.4 virtual seconds.
        self.assertEqual(nodes[3].starts, [(1, 0), (2, 0.5)])
        self.assertEqual(nodes[3].get_busy_worker(), 0)
        self.assertEqual(nodes[3].get_queue_length(), 0)

    def test_3_full_capacity_and_three_outcomes(self):
        network, nodes = example([0, 0.1, 0.2])
        admissions = nodes[3].admission_records
        # The second request fills K=2; the next request is rejected.
        self.assertEqual([r["outcome"] for r in admissions],
                         ["IN_SERVICE", "QUEUED", "REJECTED"])
        self.assertEqual([r["current_total_requests"] for r in admissions], [1, 2, 2])
        # Request 2 reaches DB at 1; DB is busy until 2.5, so it is dropped.
        self.assertEqual(network.terminal, {3: "Rejected", 2: "Dropped", 1: "Completed"})
        metrics = measure(network, 4)
        self.assertEqual(metrics["generated"], 3)
        self.assertAlmostEqual(metrics["loss"], 2 / 3)
        self.assertEqual(metrics["throughput"], 0.25)

    def test_4_routing_zero_and_one(self):
        for probability, target in [(0, 5), (1, 4)]:
            with self.subTest(p_db=probability):
                network, _ = example([0], p_db=probability)
                branches = [r["node_id"] for r in network.trace
                            if r["event_type"] == "ARRIVAL" and r["node_id"] in (4, 5)]
                self.assertEqual(branches, [target])

    def test_5_completion_after_window(self):
        network, _ = example([0], duration=1)
        metrics = measure(network, 1)
        self.assertEqual(metrics["completed"], 1)
        self.assertEqual(metrics["mean_response"], 2.5)
        # Completion at 2.5 is outside [0,1), so window throughput is zero.
        self.assertEqual(metrics["throughput"], 0)

    def test_6_unfinished_is_not_loss(self):
        network, _ = example([0], duration=1, drain=0.1)
        with self.assertRaisesRegex(RuntimeError, "Unfinished requests"):
            measure(network, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
