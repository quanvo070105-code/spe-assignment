# SPE-CC-00D — Phase 2 integration review (Dev 1–3)

## 1. Summary

The uploaded merge contained framework code and Dev 2 QueueNode but no API Network. Changes in this package:

- **Dev 1**: `bkitevsim/queues/ladder_queue.py`: removed modulo bucket wraparound, preserving absolute virtual-time ordering. The prior merged file failed `test_all_bugs.py` test 1.
- **Dev 2**: `queueing/queue_config.py`: removed duplicate assignment and corrected validation wording; `queueing/queue_node.py`: retained FCFS/capacity/service logic, switched FIFO storage to `deque`, removed virtual-time polling, added `network_id` callback events (`NODE_BLOCKED`, `NODE_DONE`), service-event records and reproducible RNG per node.
- **Dev 3**: `network/api_network.py`, `run_network.py`, `test_dev3.py`: created Poisson arrival source, gateway routing, Processing → DB/Notification, unique request correlation, terminal outcomes and per-request Future notification.
- **Tests**: `test_queue_models.py` tests all six QueueNode variants at smoke-test level. No benchmark/statistical validation yet.

The original instructor framework remains included. `.git` is intentionally excluded from this handoff to avoid overwriting repository metadata.

## 2. Windows PowerShell commands

Open a terminal **inside the extracted folder `Assignment_1_Dev3_Integrated`**:

```powershell
python --version
python .\test_all_bugs.py
python .\test_dev1_acceptance.py
python .\test_queue_models.py
python .\test_dev3.py
python .\run_network.py --arrival-rate 1.6 --p-db 0.5 --stop-time 30 --end-time 100 --seed 42 --trace network_trace.csv
```

Python 3.11+ recommended. No third-party dependency is needed for these commands.

Run instructor examples separately:

```powershell
python -m apps.synchronous_sequential_app
python -m apps.distributed_sequential_app
python -m scenarios.coroutine_network_sim
```

Sample network output with seed 42 and the parameters above:

```text
generated: 57
completed: 50
rejected: 5
dropped: 2
```

## 3. Dev 3 flow

1. `ArrivalClientLP` uses exponentially distributed interarrival times and `spawn_task()` to submit requests without blocking later arrivals.
2. Each submission calls `ManagedCoLP.request()` to `ApiNetworkLP` and awaits an `API_RESULT` Future matched by `_corr_id`.
3. `ApiNetworkLP` assigns a unique request ID and sends a zero-delay `ARRIVAL` event to `QueueNodeLP` (Processing).
4. `QueueNodeLP` starts service immediately, queues by FCFS, or sends `NODE_BLOCKED`. Each service completion creates `NODE_DONE`.
5. After Processing completes, `ApiNetworkLP` routes **exactly one** branch using `p_db`; after a downstream completion it records `Completed`. Processing blocking means `Rejected`, downstream blocking means `Dropped`.
6. Only a terminal result sends `API_RESULT` back to the original client `_corr_id`, releasing exactly that request's Future.

Gateway is conceptual and zero-delay, as specified in Phase 1. It is implemented by `ApiNetworkLP`, not as a separate LP.

## 4. Shared contract to retain during merge

| Message | Source → Destination | Payload |
| --- | --- | --- |
| `API_SUBMIT` | Client → Network | `request_id`, `_corr_id` |
| `ARRIVAL` | Network → QueueNode | `Request(request_id, generated_at)` |
| `SERVICE_COMPLETION` | QueueNode → same QueueNode | `worker_id`, `request` |
| `NODE_BLOCKED` | QueueNode → Network | `request_id` |
| `NODE_DONE` | QueueNode → Network | `request_id` |
| `API_RESULT` | Network → Client | `request_id`, `outcome`, `_corr_id` |

Do not mistake `correlation_id` (the Future's internal response key) for `request_id` (the business request ID). They are mapped in `ApiNetworkLP.requests`.

## 5. Remaining work for Phase 2

- **Dev 1:** `BkSysCoLogicalProcess.wait_for_multiple()` still uses wall-clock `asyncio.wait(..., timeout=...)` and removes all waiters for an LP ID. Fix it if used. More rigorously test simultaneous event/service-completion ordering and error propagation; avoid relying on the private asyncio loop `._ready` field in `_run_async` if portability is required.
- **Dev 2:** implement statistical benchmark runner for all six queues (not just two-arrival smoke tests); implement per-node time-weighted occupancy/utilization and node-level waiting-time statistics; add long-run analytical comparisons.
- **Dev 3:** test end-time/drain behavior with exceptionally long service durations and simultaneous arrivals; ensure each request receives exactly one terminal result. Consider rejecting duplicated external IDs and retaining trace-on-failure. More extensive failure/timeout tests are still needed.
- **Dev 4:** implement approved warm-up `Tw`, arrival cut-off `Tstop`, drain and `Tend`; consistent metrics with their correct denominators, independent replications and confidence intervals, nine (3×3) network configurations, six queue benchmarks, CSV/plots and analytical validation.

The printed `mean_response` is only a **preliminary diagnostic over all successful requests in the run**. The printed `loss_probability` is similarly preliminary. They are **not yet** the full Dev 4 estimators defined for observation cohorts/windows in Phase 1, and successful throughput is not yet included. Do not present these as final experimental estimates.

## 6. Acceptance evidence at handoff

- `test_all_bugs.py`: **5/5 PASS**.
- `test_dev1_acceptance.py`: **4/4 PASS**.
- `test_queue_models.py`: **6/6 PASS** (basic behavior only).
- `test_dev3.py`: **3/3 PASS** (baseline, initial block, downstream block).
- Repeated seed 42 produced identical network and service traces in two consecutive runs.
- Instructor demos were launched successfully, although `coroutine_network_sim` still logs a stranded-LP warning near its preset end-time; this is an existing demo termination behavior, not evidence of a successful clean LP shutdown.

**Important:** tests establish only these scenarios. The Phase 2 full experiment and validation work is unfinished.
