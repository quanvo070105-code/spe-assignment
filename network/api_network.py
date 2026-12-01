"""Dev 3: two-stage asynchronous API network built on BkiTevSim."""
from __future__ import annotations
import argparse
import asyncio
import csv
import random
from dataclasses import dataclass
from collections import Counter
from pathlib import Path

from bkitevsim.core.event import Event
from bkitevsim.core.logical_coProcess import BkSysCoEventLoop
from bkitevsim.core.managed_colp import ManagedCoLP
from queueing.queue_config import QueueConfig
from queueing.queue_node import QueueNodeLP

CLIENT, NETWORK, PROCESSING, DATABASE, NOTIFICATION = 1, 2, 3, 4, 5


@dataclass(frozen=True)
class Request:
    request_id: int
    generated_at: float


class ApiNetworkLP(ManagedCoLP):
    """Route node-completion events and settle exactly one terminal result."""

    def __init__(self, lp_id: int, db_probability: float, rng: random.Random):
        super().__init__(lp_id)
        self.p_db = db_probability
        self.rng = rng
        self.requests = {}
        self.terminal = {}
        self.trace = []

    async def coroutine_run(self):
        await self.wait_until(self._event_loop.end_time)

    def _log(self, request_id, event_type, node_id, outcome=None):
        self.trace.append({
            "timestamp": self._event_loop.current_time,
            "request_id": request_id,
            "node_id": node_id,
            "event_type": event_type,
            "outcome": outcome or "",
        })

    def _route(self, request: Request, node_id: int):
        self.send_event(Event(
            timestamp=self._event_loop.current_time,
            sender_id=self.lp_id,
            receiver_id=node_id,
            event_type="ARRIVAL",
            payload=request,
        ))
        self._log(request.request_id, "ARRIVAL", node_id)

    def _finish(self, request_id: int, outcome: str):
        if request_id in self.terminal:
            raise AssertionError(f"Request {request_id} has two terminal outcomes")
        self.terminal[request_id] = outcome
        request, client_id, correlation_id = self.requests[request_id]
        self._log(request_id, "TERMINAL", self.lp_id, outcome)
        self.emit(
            receiver_id=client_id,
            event_type="API_RESULT",
            payload={"request_id": request_id, "outcome": outcome},
            correlation_id=correlation_id,
        )

    def handle_event(self, event: Event) -> None:
        kind = event.event_type
        data = event.payload
        if kind == "API_SUBMIT":
            request_id = data["request_id"]
            if request_id in self.requests:
                raise ValueError("Duplicate request_id")
            request = Request(request_id, event.timestamp)
            self.requests[request_id] = (request, event.sender_id, data["_corr_id"])
            self._log(request_id, "GENERATED", self.lp_id)
            self._route(request, PROCESSING)
            return

        request_id = data["request_id"]
        if kind == "NODE_BLOCKED":
            outcome = "Rejected" if event.sender_id == PROCESSING else "Dropped"
            self._finish(request_id, outcome)
            return

        if kind == "NODE_DONE":
            self._log(request_id, "NODE_DONE", event.sender_id)
            if event.sender_id == PROCESSING:
                branch = DATABASE if self.rng.random() < self.p_db else NOTIFICATION
                self._route(self.requests[request_id][0], branch)
                return
            self._finish(request_id, "Completed")
            return

        raise ValueError(f"Unexpected network event: {kind}")


class ArrivalClientLP(ManagedCoLP):
    """Poisson external source; a Future is held for each submitted request."""

    def __init__(self, lp_id: int, arrival_rate: float, stop_time: float,
                 rng: random.Random, arrivals=None):
        super().__init__(lp_id)
        self.rate = arrival_rate
        self.stop_time = stop_time
        self.rng = rng
        self.arrivals = arrivals
        self.results = {}

    async def _submit(self, request_id: int):
        response = await self.request(
            receiver_id=NETWORK,
            req_type="API_SUBMIT",
            resp_type="API_RESULT",
            payload={"request_id": request_id},
        )
        self.results[request_id] = self.unwrap_payload(response)["outcome"]

    async def coroutine_run(self):
        if self.arrivals is not None:
            for request_id, arrival_time in enumerate(self.arrivals, 1):
                await self.wait_until(arrival_time)
                self.spawn_task(self._submit(request_id))
                await asyncio.sleep(0)
        else:
            request_id = 0
            while True:
                gap = self.rng.expovariate(self.rate)
                if self._event_loop.current_time + gap >= self.stop_time:
                    break
                await self.sleep_sim(gap)
                request_id += 1
                self.spawn_task(self._submit(request_id))
        if self._child_tasks:
            await asyncio.gather(*list(self._child_tasks))


def build_network(arrival_rate=1.6, p_db=0.5, stop_time=100.0, end_time=200.0, seed=42, arrivals=None, queue_configs=None):
    default_configs = {
        PROCESSING: QueueConfig("M/M/c/K", 2, 6, 1.0),
        DATABASE: QueueConfig("M/M/1/K", 1, 6, 1.0),
        NOTIFICATION: QueueConfig("M/M/1/K", 1, 6, 1.0),
    }
    configs = default_configs if queue_configs is None else queue_configs
    loop = BkSysCoEventLoop(end_time=end_time)
    client = ArrivalClientLP(CLIENT, arrival_rate, stop_time,
                             random.Random(seed), arrivals)
    network = ApiNetworkLP(NETWORK, p_db, random.Random(seed + 1))
    nodes = {id_: QueueNodeLP(id_, cfg, network_id=NETWORK, rng=random.Random(seed + id_))
             for id_, cfg in configs.items()}
    for lp in (client, network, *nodes.values()):
        loop.register_lp(lp)
        lp.set_event_loop(loop)
    return loop, client, network, nodes


def run_network(**kwargs):
    loop, client, network, nodes = build_network(**kwargs)
    stats = loop.run()
    counts = Counter(network.terminal.values())
    total = len(network.requests)
    if sum(counts.values()) != total or len(client.results) != total:
        raise RuntimeError(
            f"Unfinished requests: generated={total}, terminal={sum(counts.values())}, "
            f"client_received={len(client.results)}; raise end_time"
        )
    finish_times = {r["request_id"]: r["timestamp"] for r in network.trace
                    if r["event_type"] == "TERMINAL"}
    response_times = [finish_times[rid] - network.requests[rid][0].generated_at
                      for rid, outcome in network.terminal.items() if outcome == "Completed"]
    return {
        "generated": total, "completed": counts["Completed"],
        "rejected": counts["Rejected"], "dropped": counts["Dropped"],
        "mean_response": sum(response_times) / len(response_times) if response_times else None,
        "loss_probability": (counts["Rejected"] + counts["Dropped"]) / total if total else None,
        "events_processed": stats["events_processed"],
        "trace": network.trace,
        "service_trace": [r for node in nodes.values() for r in node.service_records],
        "client_results": client.results,
    }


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
