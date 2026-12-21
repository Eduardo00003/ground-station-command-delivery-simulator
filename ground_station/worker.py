import json
import os
import time

CRASH_POINTS = ('before_claim', 'after_claim', 'before_execute', 'during_execute', 'after_execute', 'after_ack')


def run_worker(store, lease=1.0, max_attempts=5, crash_at=None, transient_failures=0):
    """Drain the queue; injected hard exits intentionally bypass cleanup."""
    def checkpoint(point):
        if point == crash_at:
            print(json.dumps({'event': 'injected_crash', 'point': point}), flush=True)
            os._exit(70)

    while True:
        checkpoint('before_claim')
        delivery = store.claim(lease, max_attempts)
        if delivery is None:
            stats = store.stats()
            if not stats['pending'] and not stats['inflight']:
                return stats
            time.sleep(min(lease, 0.05))
            continue
        checkpoint('after_claim')
        try:
            checkpoint('before_execute')
            if transient_failures > 0:
                transient_failures -= 1
                raise RuntimeError('injected transient processing failure')
            if not store.execute(delivery, lambda: checkpoint('during_execute')):
                continue
            checkpoint('after_execute')
            store.ack(delivery)
            checkpoint('after_ack')
        except (ValueError, RuntimeError) as error:
            store.retry(delivery, error, max_attempts)
