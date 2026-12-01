"""Run five OFAT cases, print results, CSVs, six figures"""
import argparse
import csv
import hashlib
import math
import random
from collections import Counter
from pathlib import Path
from statistics import fmean
from bkitevsim.core.logical_coProcess import BkSysCoEventLoop
from network.api_network import ApiNetworkLP
from queueing.queue_config import QueueConfig
from .node_adapter import MeasuredClient, MeasuredNode

RESULTS = Path(__file__).resolve().parent / "results"
CASES = [
    ("light", 1.0, 0.50),
    ("baseline", 1.6, 0.50),
    ("high_load", 1.9, 0.50),
    ("notification_bias", 1.6, 0.25),
    ("db_bias", 1.6, 0.75),
]
METRICS = ("mean_response", "throughput", "loss")


def stream_seed(seed, component):
    """Keep random streams separate and reproduce the earlier OFAT samples."""
    key = f"api-experiment-v1:{seed}:{component}".encode()
    return int.from_bytes(hashlib.sha256(key).digest()[:8], "big")


def run_model(rate, p_db, duration, seed=42, drain=100,
              arrivals=None, configs=None, service_times=None):
    if (not all(math.isfinite(x) for x in (rate, p_db, duration, drain))
            or rate <= 0 or not 0 <= p_db <= 1 or duration <= 0 or drain <= 0):
        raise ValueError("Require positive rate/duration/drain and p_db in [0,1]")
    if arrivals is not None and (list(arrivals) != sorted(arrivals)
            or any(not math.isfinite(t) or not 0 <= t < duration for t in arrivals)):
        raise ValueError("Scripted arrivals must be ordered and inside [0,duration)")
    if configs is None:
        configs = {3: QueueConfig("M/M/c/K", 2, 8, 1.0),
                   4: QueueConfig("M/M/1/K", 1, 8, 1.0),
                   5: QueueConfig("M/M/1/K", 1, 8, 1.0)}
    loop = BkSysCoEventLoop(end_time=duration + drain)
    client = MeasuredClient(1, rate, duration, random.Random(stream_seed(seed, "arrival")), arrivals)
    network = ApiNetworkLP(2, p_db, random.Random(stream_seed(seed, "routing")))
    nodes = {}
    for node_id, config in configs.items():
        node = MeasuredNode(node_id, config, random.Random(stream_seed(seed, f"service_{node_id}")))
        if service_times is not None:
            node._sample_service_time = lambda i=node_id: service_times[i]
        nodes[node_id] = node
    for lp in (client, network, *nodes.values()):
        loop.register_lp(lp)
        lp.set_event_loop(loop)
    loop.run()
    if client.results != network.terminal:
        raise RuntimeError("Client results do not match terminal outcomes")
    return network, nodes


def measure(network, duration):
    if not math.isfinite(duration) or duration <= 0:
        raise ValueError("Duration must be finite and positive")
    ends = {}
    for row in network.trace:
        if row["event_type"] == "TERMINAL":
            if row["request_id"] in ends:
                raise ValueError("Duplicate terminal outcome")
            ends[row["request_id"]] = row
    if set(ends) != set(network.requests):
        raise RuntimeError("Unfinished requests: increase drain; do not count them as loss")
    counts, responses, completed_in_window = Counter(), [], 0
    for rid, (request, _, _) in network.requests.items():
        end = ends[rid]
        if not 0 <= request.generated_at < duration or end["timestamp"] < request.generated_at:
            raise ValueError("Invalid arrival or completion time")
        if end["outcome"] not in ("Completed", "Rejected", "Dropped"):
            raise ValueError("Unknown terminal outcome")
        counts[end["outcome"]] += 1
        if end["outcome"] == "Completed":
            responses.append(end["timestamp"] - request.generated_at)
            completed_in_window += end["timestamp"] < duration
    generated = len(network.requests)
    return {"generated": generated, "completed": counts["Completed"],
            "in_window": completed_in_window,
            "rejected": counts["Rejected"], "dropped": counts["Dropped"],
            "mean_response": fmean(responses) if responses else None,
            "throughput": completed_in_window / duration,
            "loss": (counts["Rejected"] + counts["Dropped"]) / generated if generated else None}


def average_runs(runs):
    rows = []
    for case in dict.fromkeys(r["case"] for r in runs):
        group = [r for r in runs if r["case"] == case]
        row = {"case": case, "rate": group[0]["rate"], "p_db": group[0]["p_db"],
               "replications": len(group)}
        for metric in METRICS:
            values = [r[metric] for r in group if r[metric] is not None]
            row[metric] = fmean(values) if values else None
            row[metric + "_runs"] = len(values)
        row["response_ok"] = row["mean_response"] <= 4 if row["mean_response"] is not None else None
        row["throughput_ok"] = row["throughput"] >= 0.9 * row["rate"]
        row["loss_ok"] = row["loss"] <= 0.05 if row["loss"] is not None else None
        rows.append(row)
    return rows


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        for row in rows:
            writer.writerow({k: round(v, 9) if isinstance(v, float) else v for k, v in row.items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replications", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42, help="First seed; subsequent runs use consecutive seeds")
    parser.add_argument("--duration", type=float, default=1000)
    parser.add_argument("--drain", type=float, default=100)
    args = parser.parse_args()
    if args.replications < 1 or any(not math.isfinite(x) or x <= 0 for x in (args.duration, args.drain)):
        parser.error("replications, duration and drain must be positive and finite")
    runs = []
    for case, rate, p_db in CASES:
        for seed in range(args.seed, args.seed + args.replications):
            network, _ = run_model(rate, p_db, args.duration, seed, args.drain)
            values = measure(network, args.duration)
            runs.append({"case": case, "rate": rate, "p_db": p_db, "seed": seed,
                         "duration": args.duration, "drain": args.drain, **values})
            print(f"{case} seed={seed}: response={values['mean_response']} "
                  f"throughput={values['throughput']:.4f} loss={values['loss']}", flush=True)
    summary = average_runs(runs)
    RESULTS.mkdir(parents=True, exist_ok=True)
    write_csv(RESULTS / "runs.csv", runs)
    write_csv(RESULTS / "summary.csv", summary)
    
    print("\nCOUNTS:")
    for case in dict.fromkeys(r["case"] for r in runs):
        selected = [r for r in runs if r["case"] == case]
        tot_gen = sum(r["generated"] for r in selected)
        tot_thru = sum(r["in_window"] for r in selected)
        tot_loss = sum(r["rejected"] + r["dropped"] for r in selected)
        print(f"{case}: generated={tot_gen} throughput_count={tot_thru} "
              f"loss_count={tot_loss} (rejected={sum(r['rejected'] for r in selected)}, "
              f"dropped={sum(r['dropped'] for r in selected)})")
    
    print("\nAVERAGES:")
    for row in summary:
     print(
        f"{row['case']}: response={row['mean_response']} "
        f"throughput={row['throughput']:.4f} "
        f"loss={row['loss']}"
     )
    print(f"CSV saved in {RESULTS}")
    try:
        from .plot import plot_results
    except ModuleNotFoundError as exc:
        if exc.name != "matplotlib":
            raise
        parser.exit(1, "CSV files are saved. Install Matplotlib, then run: python -m tests.plot\n")
    plot_results(RESULTS)


if __name__ == "__main__":
    main()
