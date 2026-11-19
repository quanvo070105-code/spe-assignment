# API Network Tests and Performance Measurements

This directory contains a small test suite and a measurement script for the coroutine-based API network. The scripts reuse the project's logical processes, queue nodes, and discrete-event scheduler. All model time values are measured in **virtual seconds**.

## Setup and usage

Keep `tests/` at the repository root, alongside `bkitevsim/`, `network/`, and `queueing/`. Use Python 3.11 or newer. Run the following commands from the repository root:

```bash
# Run the six boundary tests.
python -m unittest tests.test_api_network -v

# Run all four workloads and write the CSV results.
python -m tests.measure_api --seed 42 --duration 1000

# Generate a figure from the summary CSV.
python -m tests.plot
```

The tests and measurement script use the Python standard library. Plotting requires Matplotlib:

```bash
python -m pip install matplotlib
```

Use module execution as shown above because the scripts use relative imports. Results are written to `tests/results/`. Running the measurement script again replaces the previous CSV files. Run the plot command afterward to refresh the figure.

## Workload model

Requests arrive at the Gateway according to a Poisson process with rate `lambda`; interarrival times follow an exponential distribution with mean `1 / lambda`. The Gateway adds zero processing delay. Each request visits Processing and then exactly one downstream service:

- Database with probability `p_db`.
- Notification with probability `1 - p_db`.

Service times at each queue node are exponentially distributed with rate `mu = 1` per worker. Queues use FCFS. There are no retries, feedback routes, or client deadlines in these workloads.

| Service | Queue model | Workers `c` | Waiting capacity `B` | Total capacity `K` |
|---|---|---:|---:|---:|
| Processing | M/M/c/K | 2 | 5 | 7 |
| Database | M/M/1/K | 1 | 5 | 6 |
| Notification | M/M/1/K | 1 | 5 | 6 |

`B` counts waiting requests only. `K = c + B` includes requests in service and requests waiting.

### Workload cases

The four cases change one factor at a time relative to the baseline.

| Case | Arrival rate, requests per virtual second | `p_db` | Purpose |
|---|---:|---:|---|
| `light` | 1.00 | 0.50 | Compare lower traffic with the baseline. |
| `baseline` | 1.60 | 0.50 | Use the reference load with balanced routing. |
| `high_load` | 1.90 | 0.50 | Observe the effect of increasing traffic. |
| `db_bias` | 1.60 | 0.75 | Observe the effect of routing more traffic to Database. |

Compare `light`, `baseline`, and `high_load` to study arrival rate. Compare `baseline` and `db_bias` to study routing probability.

### Workload selection criteria

| Criterion | Description |
|---|---|
| **Services exercised** | Request admission, FCFS waiting, service processing, routing to both downstream services, and final Completed, Rejected, or Dropped outcomes identified by `request_id`. |
| **Level of detail** | Request-level and event-level timestamps. The model does not simulate HTTP bytes, TCP behavior, or individual CPU instructions. |
| **Representativeness** | A synthetic workload matching the project's two-stage API model, covering lower load, reference load, higher load, and a routing imbalance. No production trace is available to establish representativeness for a deployed service. |
| **Timeliness** | The workload reflects the current API topology, queue settings, and study factors. Update it when service capacity, routing, or available traffic data changes. This criterion concerns workload relevance rather than simulator execution speed. |

### Run duration and randomness

By default, each case starts with an empty system and generates requests during `[0, 1000)`. The system then has up to 100 additional virtual seconds to finish outstanding requests. This extra interval is the **drain period**.

Each case uses one seed. Arrival generation, routing, and service sampling use separate random generators. Reusing the seed makes a run reproducible; the same seed is used across the four cases to make comparisons easier to follow.

These are finite-duration experiments without warmup removal or confidence intervals. They illustrate model behavior and do not establish steady-state performance or statistical guarantees. Change `--seed` or `--duration` to explore other runs. Edit `CASES` and the queue configurations in `measure_api.py` to change the workload settings.

## Performance metrics

| Metric | Calculation |
|---|---|
| Mean successful response time | Average `finish - arrival` over Completed requests, including those completed during drain. |
| Successful throughput | Number of Completed requests whose finish time is inside `[0, duration)`, divided by `duration`. |
| Overall loss probability | `(Rejected + Dropped) / generated`, after all generated requests have a terminal outcome. |
| Mean node waiting time | Average `service_start - node_arrival` over requests served at that node. Blocked requests are excluded. |

A request blocked at Processing is **Rejected**. A request blocked at Database or Notification is **Dropped**. A request that finishes its downstream service is **Completed**.

The drain period is excluded from the throughput denominator and completion window. Therefore, the total Completed count can exceed `throughput * duration`. If requests remain unfinished after drain, the script raises an error instead of counting them as losses. Increase the drain allowance in `run_model` when necessary.

## Output files

| File | Contents |
|---|---|
| `results/summary.csv` | Four workload rows with `case`, `generated`, `completed`, `rejected`, `dropped`, `mean_response`, `throughput`, and `loss`. |
| `results/requests.csv` | Baseline request details: `request_id`, `arrival`, `finish`, `outcome`, and `response`. |
| `results/nodes.csv` | Mean waiting time by workload and service: `case`, `node`, and `mean_wait`. |
| `results/metrics.png` | One figure with response time, throughput, and loss charts. |
| `results/run.txt` | Seed, generation duration, and drain allowance used for the CSV run. |
| `results/compatibility.txt` | Recorded framework version information for the supplied example results. It is not regenerated by the measurement command. |

CSV values are rounded to four decimal places; calculations use full precision. `loss` is a fraction from 0 to 1, while the plot displays a percentage. `response` in the request CSV is recorded for every terminal outcome, but the mean response metric uses Completed requests only. Undefined averages or ratios are left blank.

## Boundary tests

The tests use fixed service times so the expected results can be calculated by hand: 0.5 virtual seconds at Processing and 2 at either downstream service. Processing has one worker and one waiting slot; each downstream service has one worker and no waiting slots.

| Test | Expected behavior |
|---|---|
| Idle service | A request starts immediately, waits zero time, and completes after 2.5 virtual seconds. |
| FCFS and worker reuse | Requests arriving at 0 and 0.1 start Processing at 0 and 0.5. Mean waiting time is 0.2, and the worker is idle after completion. |
| Capacity and terminal outcomes | A request filling `K = 2` is admitted; the next request is rejected. A full downstream service causes a drop. The example produces one of each terminal outcome, loss `2/3`, and throughput `1/4` for duration 4. |
| Routing endpoints | `p_db = 0` selects Notification, and `p_db = 1` selects Database. Each request visits exactly one branch. |
| Completion after the observation window | A request finishing at 2.5 contributes to response time but not throughput when duration is 1. |
| Insufficient drain | An unfinished request causes a measurement error instead of being counted as a loss. |

The insufficient-drain test may print a stranded-LP warning because it deliberately ends the simulation before a request finishes. The test passes when the measurement function reports the unfinished request.

## Code organization

| File | Responsibility |
|---|---|
| `measure_api.py` | Build and run the network, calculate metrics, and write CSV files. |
| `node_adapter.py` | Add queue completion/blocking notifications and service-start records; coordinate scripted arrivals used by the tests. |
| `test_api_network.py` | Check the six small boundary cases. |
| `plot.py` | Read the summary CSV and generate the figure. |

`MeasuredClient` delegates Poisson generation to the existing client. For scripted arrivals, it yields an asyncio turn after spawning each request so the request is submitted before the client waits for the next timestamp. `asyncio.sleep(0)` yields execution without adding simulated time or a wall-clock delay.

The suite uses the shared scheduler without patching it. It requires timestamp-ordered event delivery, including beyond the original bucket range. These tests cover the API measurement path; they do not certify every framework operation or timeout variant.
