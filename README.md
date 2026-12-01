# BkSys - BkiTevSim Simulation Framework

**BkiTevSim - System Performance Evaluation Simulation for Course CO3007**

---

## Overview

BkitEvsim is a simulation framework designed for system performance evaluation and simulation. Built for HCMC University of Technology (VNU-HCM) Course CO3007, this framework provides both synchronous and coroutine-based simulation capabilities with multiple dispatcher options.

### Setup


```bash
# Needed for results and plots
python -m pip install matplotlib
```

### Run simulations

```bash
# Run the API network
python -m network.api_network

# Set parameters and save the trace to CSV
python -m network.api_network --arrival-rate 1.6 --p-db 0.5 --stop-time 100 --end-time 200 --seed 42 --trace trace.csv

# Run the coroutine network example
python -m scenarios.coroutine_network_sim

# Run the distributed example
python -m apps.distributed_sequential_app

# Run the synchronous example
python -m apps.synchronous_sequential_app
```

### Tests

```bash
# Run all tests (all three commands)
python -X utf8 -m unittest discover -s tests -p "test_*.py" -v
python -X utf8 -m unittest discover -s tests -p request_conservation.py -v
python -X utf8 test_queue_models.py
```

Run one test file:

```bash
# tests/test_queue_config.py: queue settings and validation
python -X utf8 -m unittest discover -s tests -p test_queue_config.py -v

# tests/test_queue_node.py: queue logic and event handling
python -X utf8 -m unittest discover -s tests -p test_queue_node.py -v

# tests/request_conservation.py: request conservation
python -X utf8 -m unittest discover -s tests -p request_conservation.py -v

# test_queue_models.py: all 6 queue models
python -X utf8 test_queue_models.py
```

### Results and plots

```bash
# Run with default settings
python -m tests.measure_api

# Run all 5 cases with seed 42 and duration 1000
python -m tests.measure_api --seed 42 --duration 1000

# Run 5 cases, 10 times each; save CSV and PNG files to tests/results/
python -m tests.measure_api --replications 10 --duration 1000 --drain 100 --seed 42

# Draw plots from saved CSV files
python -m tests.plot

# Choose the folder containing summary.csv
python -m tests.plot --results tests/results

# Show command options
python -m network.api_network --help
python -m tests.measure_api --help
python -m tests.plot --help
```

## Usage Examples

### Creating a Synchronous LP
```python
from bkitevsim.core import Event, BkSysLogicalProcess, BkSysLogicalProcessState

class MyLP(BkSysLogicalProcess):
    def initialize(self):
        event = Event(timestamp=0.0, sender_id=self.lp_id, 
                     receiver_id=self.lp_id, event_type="COMPUTE", payload={"step": 0})
        self.send_event(event)
    
    def handle_event(self, event):
        self.local_virt_time = event.timestamp
        # Process event...
```

### Creating a Coroutine LP
```python
from bkitevsim.core import Event, BkSysCoLogicalProcess, BkSysLogicalProcessState

class MyCoLP(BkSysCoLogicalProcess):
    async def coroutine_run(self):
        event = Event(timestamp=0.0, sender_id=self.lp_id, 
                     receiver_id=self.lp_id, event_type="START", payload={})
        self.send_event(event)
        
        while self._event_loop and self._event_loop.current_time < self._event_loop.end_time:
            event = await self.wait_for("COMPUTE")
            # Process event...
            await self.advance_time(0.1)
```

## License

This project is licensed under the terms specified in [LICENSE](LICENSE) - educational use only for course CO3007 at HCMC University of Technology.

---

**Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM**

*BkitEvsim - System Performance Evaluation Simulation for Course CO3007*
