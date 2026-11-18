"""Run the Dev 3 API network (virtual-time simulation)."""
import argparse
import csv
from pathlib import Path
from network.api_network import run_network


def main():
    parser = argparse.ArgumentParser(description="Async API DES network")
    parser.add_argument("--arrival-rate", type=float, default=1.6)
    parser.add_argument("--p-db", type=float, default=0.5)
    parser.add_argument("--stop-time", type=float, default=100.0)
    parser.add_argument("--end-time", type=float, default=200.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--trace", type=Path)
    args = parser.parse_args()
    result = run_network(arrival_rate=args.arrival_rate, p_db=args.p_db,
                         stop_time=args.stop_time, end_time=args.end_time,
                         seed=args.seed)
    for key in ("generated", "completed", "rejected", "dropped",
                "mean_response", "loss_probability", "events_processed"):
        print(f"{key}: {result[key]}")
    if args.trace:
        with args.trace.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["timestamp", "request_id", "node_id", "event_type", "outcome"])
            writer.writeheader()
            writer.writerows(result["trace"])
        print(f"Trace saved: {args.trace}")


if __name__ == "__main__":
    main()
