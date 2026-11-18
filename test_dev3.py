"""Acceptance checks for Dev 3: network route, outcomes and Future correlation."""
from network.api_network import run_network, PROCESSING, DATABASE, NOTIFICATION
from queueing.queue_config import QueueConfig


def check(result):
    assert result["generated"] == result["completed"] + result["rejected"] + result["dropped"]
    assert len(result["client_results"]) == result["generated"]
    routes = {}
    for item in result["trace"]:
        if item["event_type"] == "ARRIVAL" and item["node_id"] in (DATABASE, NOTIFICATION):
            routes.setdefault(item["request_id"], []).append(item["node_id"])
    assert all(len(destinations) == 1 for destinations in routes.values())


def test_baseline():
    result = run_network(arrival_rate=1.6, p_db=0.5, stop_time=30, end_time=100, seed=42)
    check(result)
    print("[PASS] Baseline network", {k: result[k] for k in ("generated", "completed", "rejected", "dropped")})


def test_rejected():
    cfg = {
        PROCESSING: QueueConfig("M/M/1/K", 1, 0, 1),
        DATABASE: QueueConfig("M/M/1/K", 1, 5, 1),
        NOTIFICATION: QueueConfig("M/M/1/K", 1, 5, 1),
    }
    result = run_network(arrival_rate=1.6, p_db=0.5, stop_time=6, end_time=50,
                         arrivals=[0, 0, 0.2, 0.5], queue_configs=cfg)
    check(result)
    assert result["rejected"] > 0
    print("[PASS] Initial rejection")


def test_dropped():
    cfg = {
        PROCESSING: QueueConfig("M/M/c/K", 2, 5, 50),
        DATABASE: QueueConfig("M/M/1/K", 1, 0, 0.01),
        NOTIFICATION: QueueConfig("M/M/1/K", 1, 0, 0.01),
    }
    result = run_network(arrival_rate=1.6, p_db=1.0, stop_time=20, end_time=2000,
                         arrivals=[i * 0.1 for i in range(8)], queue_configs=cfg)
    check(result)
    assert result["dropped"] > 0
    print("[PASS] Downstream drop")


if __name__ == "__main__":
    test_baseline()
    test_rejected()
    test_dropped()
