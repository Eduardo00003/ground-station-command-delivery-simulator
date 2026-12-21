import argparse
import json
import subprocess
import sys
import uuid

from .store import Store
from .worker import CRASH_POINTS, run_worker


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError('must be positive')
    return number


def main():
    parser = argparse.ArgumentParser(description='Local ground-station command delivery; no AWS required.')
    parser.add_argument('--db', default='ground-station.db', help='SQLite database path')
    sub = parser.add_subparsers(dest='command', required=True)
    produce = sub.add_parser('produce', help='enqueue simulated ping commands')
    produce.add_argument('--count', type=positive, default=1000)
    produce.add_argument('--duplicates', type=int, default=100)
    worker = sub.add_parser('worker', help='process until all deliveries are acknowledged or dead-lettered')
    worker.add_argument('--crash-at', choices=CRASH_POINTS)
    worker.add_argument('--lease', type=float, default=1.0)
    worker.add_argument('--max-attempts', type=positive, default=5)
    sub.add_parser('status', help='show durable counters')
    events = sub.add_parser('events', help='export diagnostic events as JSON lines')
    events.add_argument('--limit', type=positive, default=20)
    sub.add_parser('demo', help='run 1,000 commands, 100 duplicates, and six real process crashes')
    args = parser.parse_args()
    if args.command == 'worker' and args.lease <= 0:
        parser.error('--lease must be positive')
    if args.command == 'produce' and args.duplicates < 0:
        parser.error('--duplicates must be nonnegative')
    store = Store(args.db)
    try:
        if args.command == 'demo' and store.stats()['unique_commands']:
            parser.error('demo requires an empty database; select a fresh --db path')
        if args.command in ('produce', 'demo'):
            count = args.count if args.command == 'produce' else 1000
            duplicates = args.duplicates if args.command == 'produce' else 100
            batch = uuid.uuid4().hex[:12]
            for i in range(count + duplicates):
                index = i % count
                store.enqueue(f'{batch}-{index:04}', {'action': 'ping', 'spacecraft': f'SAT-{index % 4 + 1:02}'})
        if args.command == 'demo':
            for point in CRASH_POINTS:
                result = subprocess.run([sys.executable, '-m', 'ground_station', '--db', args.db,
                                         'worker', '--lease', '0.1', '--max-attempts', '20', '--crash-at', point], check=False)
                if result.returncode != 70:
                    raise RuntimeError(f'expected injected crash at {point}, got {result.returncode}')
                store.event('worker_restarted', point=point)
            run_worker(store, lease=0.1, max_attempts=20)
            stats = store.stats()
            if not (stats['executions'] == stats['simulated_effects'] == 1000 and stats['acked'] == 1100 and stats['dead'] == 0):
                raise RuntimeError(f'demo verification failed: {stats}')
        elif args.command == 'worker':
            run_worker(store, args.lease, args.max_attempts, args.crash_at)
        elif args.command == 'events':
            for row in store.db.execute('SELECT * FROM (SELECT * FROM events ORDER BY id DESC LIMIT ?) ORDER BY id', (args.limit,)):
                event = dict(row)
                event['details'] = json.loads(event['details'])
                print(json.dumps(event))
            return
        print(json.dumps(store.stats(), indent=2))
    finally:
        store.close()
