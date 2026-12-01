"""Verify request conservation at DES event boundaries using actual node state."""

import unittest
from collections import Counter
from network.api_network import build_network


class RequestConservationTests(unittest.TestCase):

    def test_conservation_during_simulation(self):
        loop, client, network, nodes = build_network(
            arrival_rate=1.6,
            p_db=0.5,
            stop_time=30,
            end_time=100,
            seed=42
        )

        generated = []
        pending = {}
        snapshots = []
        schedule = loop.schedule_event

        def track_schedule(event):
            schedule(event)
            pending[id(event)] = event

            if event.event_type == 'API_SUBMIT':
                generated.append(event.payload['request_id'])

        def snapshot():
            # Count outstanding requests from actual node states.
            active = []

            for node in nodes.values():
                active.extend(
                    r.request_id for r in node.current_waiting_queue
                )
                active.extend(
                    w.current_request.request_id
                    for w in node.workers if w.busy
                )
                active.extend(
                    r.request_id for r in node.active_requests
                )

            # Count requests waiting for event delivery.
            for event in pending.values():
                if event.event_type == 'ARRIVAL':
                    active.append(event.payload.request_id)

                elif event.event_type in (
                    'API_SUBMIT', 'NODE_DONE', 'NODE_BLOCKED'
                ):
                    active.append(event.payload['request_id'])

            counts = Counter(network.terminal.values())

            snapshots.append((
                loop.current_time,
                list(generated),
                active,
                dict(network.terminal),
                counts
            ))

        def before_dispatch(event):
            snapshot()
            pending.pop(id(event))

        # Run simulation and collect snapshots.
        loop.schedule_event = track_schedule
        loop._on_event = before_dispatch

        loop.run()
        snapshot()

        # Verify request conservation at every snapshot.
        for time, gen, active, terminal, counts in snapshots:
            with self.subTest(time=time, generated=len(gen)):

                self.assertEqual(len(gen), len(set(gen)))
                self.assertEqual(len(active), len(set(active)))

                self.assertTrue(
                    set(active).isdisjoint(terminal)
                )

                self.assertEqual(
                    set(gen), set(active) | set(terminal)
                )

                self.assertTrue(
                    set(terminal.values()) <= {
                        'Completed', 'Rejected', 'Dropped'
                    }
                )

                self.assertEqual(
                    len(gen),
                    counts['Completed']
                    + counts['Rejected']
                    + counts['Dropped']
                    + len(active)
                )

        # Verify outstanding requests and client results.
        self.assertTrue(
            any(active for _, _, active, _, _ in snapshots)
        )
        self.assertEqual(snapshots[-1][2], [])
        self.assertEqual(client.results, network.terminal)

        # Print final summary.
        counts = Counter(network.terminal.values())
        outstanding = len(snapshots[-1][2])

        print("\n")
        print("Arrival rate   : 1.60")
        print("DB probability : 0.50")
        print("Workers        : (2, 1, 1)")
        print("Buffer         : 6")
        print("Service rate   : 1.00")
        print("------------------------------------------")
        print(f"Generated      : {len(generated)}")
        print(f"Completed      : {counts['Completed']}")
        print(f"Rejected       : {counts['Rejected']}")
        print(f"Dropped        : {counts['Dropped']}")
        print(f"Outstanding    : {outstanding}")
        print("------------------------------------------")
        print(
            f"Conservation   : {len(generated)} = "
            f"{counts['Completed']} + "
            f"{counts['Rejected']} + "
            f"{counts['Dropped']} + {outstanding}"
        )
        print(f"Snapshots      : {len(snapshots)}")
        print("==========================================")


if __name__ == '__main__':
    unittest.main(verbosity=2)
