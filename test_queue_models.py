"""Dev 2 tests for all six queue configurations."""
from bkitevsim.core.event import Event
from bkitevsim.core.logical_coProcess import BkSysCoEventLoop
from queueing.queue_config import QueueConfig
from queueing.queue_node import QueueNodeLP


class R:
    def __init__(self, request_id):
        self.request_id = request_id


def check_one(model, c, B):
    cfg = QueueConfig(model, c, B, 1.0)
    node = QueueNodeLP(1, cfg)
    node._sample_service_time = lambda: 2.0
    loop = BkSysCoEventLoop(end_time=5)
    loop.register_lp(node)
    node.set_event_loop(loop)
    loop.schedule_event(Event(0, 1, 1, "ARRIVAL", R(1)))
    loop.schedule_event(Event(0.1, 1, 1, "ARRIVAL", R(2)))
    loop.run()
    assert node.get_current_total_requests() == 0
    assert len(node.admission_records) == 2
    assert len([x for x in node.service_records if x['event_type'] == 'SERVICE_DONE']) == (
        1 if model == 'M/M/1/K' and B == 0 else 2
    )
    print('[PASS]', model, 'workers=', c, 'buffer=', B)


if __name__ == '__main__':
    for args in [
        ('M/M/1', 1, None),
        ('M/M/1/K', 1, 0),
        ('M/M/∞', None, 0),
        ('M/M/n/n', 2, 0),
        ('M/M/c', 2, None),
        ('M/M/c/K', 2, 5),
    ]:
        check_one(*args)
