import math
import unittest

from queueing.queue_config import QueueConfig

class QueueConfigTests(unittest.TestCase):
    def test_all_six_valid_models(self):
        cases = [
            ("M/M/1", 1, None, None),
            ("M/M/1/K", 1, 5, 6),
            ("M/M/∞", None, 0, None),
            ("M/M/n/n", 2, 0, 2),
            ("M/M/c", 2, None, None),
            ("M/M/c/K", 2, 5, 7),
        ]
        for model, c, buffer_size, expected_k in cases:
            with self.subTest(model=model):
                config = QueueConfig(model, c, buffer_size, 1.0)
                self.assertEqual(config.model_type, model)
                self.assertEqual(config.c, c)
                self.assertEqual(config.B, buffer_size)
                self.assertEqual(config.K, expected_k)
                self.assertEqual(config.mu, 1.0)

    def test_capacity_is_servers_plus_waiting_buffer(self):
        config = QueueConfig("M/M/c/K", c=4, B=5, mu=2.0)
        self.assertEqual(config.K, 9)

    def test_unbounded_models_have_no_finite_k(self):
        for model, c, buffer_size in [
            ("M/M/1", 1, None),
            ("M/M/c", 2, None),
            ("M/M/∞", None, 0),
        ]:
            with self.subTest(model=model):
                self.assertIsNone(QueueConfig(model, c, buffer_size, 1.0).K)

    def test_rejects_unknown_model(self):
        with self.assertRaises(ValueError):
            QueueConfig("M/M/2", 2, None, 1.0)

    def test_rejects_invalid_service_rate(self):
        invalid_rates = [0, -1, True, float("nan"), float("inf"), -float("inf"), "1.0"]
        for mu in invalid_rates:
            with self.subTest(mu=mu):
                with self.assertRaises(ValueError):
                    QueueConfig("M/M/1", 1, None, mu)

    def test_rejects_invalid_server_count(self):
        invalid_counts = [None, 0, -1, True, 1.5]
        for c in invalid_counts:
            with self.subTest(c=c):
                with self.assertRaises(ValueError):
                    QueueConfig("M/M/c", c, None, 1.0)

    def test_rejects_invalid_buffer_size(self):
        invalid_buffers = [-1, True, 1.5]
        for buffer_size in invalid_buffers:
            with self.subTest(B=buffer_size):
                with self.assertRaises(ValueError):
                    QueueConfig("M/M/1/K", 1, buffer_size, 1.0)

    def test_rejects_model_specific_invalid_configurations(self):
        invalid_cases = [
            ("M/M/1", 2, None),
            ("M/M/1", 1, 0),
            ("M/M/1/K", 1, None),
            ("M/M/n/n", 1, 0),
            ("M/M/n/n", 2, 1),
            ("M/M/c", 1, None),
            ("M/M/c", 2, 0),
            ("M/M/c/K", 1, 5),
            ("M/M/c/K", 2, None),
            ("M/M/∞", 1, 0),
            ("M/M/∞", None, None),
        ]
        for model, c, buffer_size in invalid_cases:
            with self.subTest(model=model, c=c, B=buffer_size):
                with self.assertRaises(ValueError):
                    QueueConfig(model, c, buffer_size, 1.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
