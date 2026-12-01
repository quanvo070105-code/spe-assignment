"""Small checks for the simplified OFAT measurements."""
import unittest
from types import SimpleNamespace
from .measure_api import CASES, measure, average_runs
from .test_api_network import example


class MeasurementTests(unittest.TestCase):
    def test_completion_at_exact_window_end_is_excluded(self):
        network, _ = example([0], duration=2.5)
        result = measure(network, 2.5)
        self.assertEqual(result["completed"], 1)
        self.assertEqual(result["throughput"], 0)

    def test_empty_cohort_has_no_fabricated_response_or_loss(self):
        result = measure(SimpleNamespace(trace=[], requests={}), 10)
        self.assertEqual(result["throughput"], 0)
        self.assertIsNone(result["mean_response"])
        self.assertIsNone(result["loss"])

    def test_average_weights_runs_equally_and_checks_targets(self):
        rows = [{"case": "baseline", "rate": 1.6, "p_db": 0.5,
                 "generated": count, "mean_response": response, "throughput": 1.5, "loss": 0}
                for count, response in [(100, 1.0), (1000, 3.0)]]
        result = average_runs(rows)[0]
        self.assertEqual(result["mean_response"], 2)
        self.assertEqual(result["mean_response_runs"], 2)
        self.assertTrue(result["response_ok"])
        self.assertTrue(result["throughput_ok"])
        self.assertTrue(result["loss_ok"])
        result = average_runs([{**rows[0], "mean_response": None, "loss": None}])[0]
        self.assertEqual(result["mean_response_runs"], 0)
        self.assertIsNone(result["response_ok"])
        self.assertIsNone(result["loss_ok"])

    def test_five_cases_change_one_factor_around_shared_baseline(self):
        self.assertEqual(len(CASES), 5)
        self.assertEqual(len({c[0] for c in CASES}), 5)
        self.assertTrue(all(rate == 1.6 or p_db == 0.5 for _, rate, p_db in CASES))
        self.assertEqual(sorted(rate for _, rate, p_db in CASES if p_db == 0.5), [1.0, 1.6, 1.9])
        self.assertEqual(sorted(p_db for _, rate, p_db in CASES if rate == 1.6), [0.25, 0.5, 0.75])


if __name__ == "__main__":
    unittest.main(verbosity=2)
