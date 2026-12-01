# BkSys - BkiTevSim Simulation Framework

**BkiTevSim - System Performance Evaluation Simulation for Course CO3007**

---

## Overview

BkitEvsim is a simulation framework designed for system performance evaluation and simulation. Built for HCMC University of Technology (VNU-HCM) Course CO3007, this framework provides both synchronous and coroutine-based simulation capabilities with multiple dispatcher options.

### Run

Run these commands from the project root:

```bash
# Run the API network
python run_network.py

# Set parameters and save the trace to CSV
python run_network.py --arrival-rate 1.6 --p-db 0.5 --stop-time 100 --end-time 200 --seed 42 --trace trace.csv

# Run the coroutine network example
python -m scenarios.coroutine_network_sim

# Run the distributed example
python -m apps.distributed_sequential_app

# Run the synchronous example
python -m apps.synchronous_sequential_app
```

### Tests

```bash
# Test all 6 queue models
python -X utf8 test_queue_models.py

# Check request conservation
python -m unittest discover -s tests -p request_conservation.py -v
```

### Results and plots

```bash
# Install the plotting library
python -m pip install matplotlib

# Run 5 cases, 10 times each; save CSV and PNG files to tests/results/
python -m tests.measure_api --replications 10 --duration 1000 --drain 100 --seed 42

# Draw plots from saved CSV files
python -m tests.plot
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
