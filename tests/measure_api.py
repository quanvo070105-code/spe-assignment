import argparse
import csv
import random
from pathlib import Path
from bkitevsim.core.logical_coProcess import BkSysCoEventLoop
from network.api_network import ApiNetworkLP
from queueing.queue_config import QueueConfig
from .node_adapter import MeasuredNode, MeasuredClient

NODE_NAMES = {3: "Processing", 4: "Database", 5: "Notification"}
CASES = [
    ("light", 1.0, 0.50),
    ("baseline", 1.6, 0.50),
    ("high_load", 1.9, 0.50),
    ("db_bias", 1.6, 0.75),
]


def run_model(rate, p_db, duration, seed=42, drain=100,
              arrivals=None, configs=None, service_times=None):
    if rate <= 0 or not 0 <= p_db <= 1 or duration <= 0 or drain <= 0:
        raise ValueError("Wrong value!!!")
    if configs is None:
        configs = {
            3: QueueConfig("M/M/c/K", 2, 5, 1.0),
            4: QueueConfig("M/M/1/K", 1, 5, 1.0),
            5: QueueConfig("M/M/1/K", 1, 5, 1.0),
        }
    loop = BkSysCoEventLoop(end_time=duration + drain)
    client = MeasuredClient(1, rate, duration, random.Random(seed), arrivals)
    network = ApiNetworkLP(2, p_db, random.Random(seed + 1))
    nodes = {}
    for node_id, config in configs.items():
        node = MeasuredNode(node_id, config, random.Random(seed + node_id))
        if service_times is not None:
            # Fixed service times make the test results calculable by hand.
            node._sample_service_time = lambda i=node_id: service_times[i]
        nodes[node_id] = node
    for lp in [client, network, *nodes.values()]:
        loop.register_lp(lp)
        lp.set_event_loop(loop)
    loop.run()
    if client.results != network.terminal:
        raise RuntimeError("Client results do not match terminal outcomes by request_id")
    return network, nodes


def measure(network, duration):
    ends = {}
    for row in network.trace:
        if row["event_type"] == "TERMINAL":
            rid = row["request_id"]
            if rid in ends:
                raise ValueError("A request has more than one terminal outcome")
            ends[rid] = row
    if set(ends) != set(network.requests):
        raise RuntimeError("Unfinished requests: increase drain; do not count them as loss")

    requests = []
    for rid, (request, _, _) in network.requests.items():
        end = ends[rid]
        requests.append({
            "request_id": rid, "arrival": request.generated_at,
            "finish": end["timestamp"], "outcome": end["outcome"],
            "response": end["timestamp"] - request.generated_at,
        })
    successful = [r for r in requests if r["outcome"] == "Completed"]
    rejected = sum(r["outcome"] == "Rejected" for r in requests)
    dropped = sum(r["outcome"] == "Dropped" for r in requests)
    assert len(successful) + rejected + dropped == len(requests)
    summary = {
        "generated": len(requests), "completed": len(successful),
        "rejected": rejected, "dropped": dropped,
        "mean_response": (sum(r["response"] for r in successful) / len(successful)
                          if successful else None),
        "throughput": sum(0 <= r["finish"] < duration for r in successful) / duration,
        "loss": (rejected + dropped) / len(requests) if requests else None,
    }
    return summary, requests


def node_waits(nodes):
    rows = []
    for node_id, node in nodes.items():
        arrivals = {r["request"].request_id: r["timestamp"] for r in node.admission_records}
        waits = [start - arrivals[rid] for rid, start in node.starts]
        rows.append({"node": NODE_NAMES[node_id],
                     "mean_wait": sum(waits) / len(waits) if waits else None})
    return rows


def write_csv(path, fields, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            rounded = {}
            for name, value in row.items():
                rounded[name] = round(value, 4) if isinstance(value, float) else value
            writer.writerow(rounded)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--duration", type=float, default=1000)
    args = parser.parse_args()
    if args.duration <= 0:
        parser.error("duration must be positive")
    out = Path(__file__).resolve().parent / "results"
    out.mkdir(exist_ok=True)
    summaries, waits = [], []
    for case, rate, p_db in CASES:
        network, nodes = run_model(rate, p_db, args.duration, args.seed)
        metrics, requests = measure(network, args.duration)
        summaries.append({"case": case, **metrics})
        waits.extend({"case": case, **row} for row in node_waits(nodes))
        if case == "baseline":
            write_csv(out / "requests.csv",
                      ["request_id", "arrival", "finish", "outcome", "response"], requests)
        print(case, metrics)
    write_csv(out / "summary.csv", list(summaries[0]), summaries)
    write_csv(out / "nodes.csv", ["case", "node", "mean_wait"], waits)
    (out / "run.txt").write_text(f"seed={args.seed}\nduration={args.duration}\ndrain=100\n")


if __name__ == "__main__":
    main()
