import subprocess
import sys
import time

import pytest

from ground_station.store import Store
from ground_station.worker import CRASH_POINTS, run_worker


@pytest.fixture
def store(tmp_path):
    instance = Store(tmp_path / 'queue.db')
    yield instance
    instance.close()


def enqueue(store, name='cmd-1'):
    store.enqueue(name, {'action': 'ping', 'spacecraft': 'SAT-01'})


def worker_process(path, *options):
    return subprocess.Popen([sys.executable, '-m', 'ground_station', '--db', str(path), 'worker', *options], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


@pytest.mark.parametrize('point', CRASH_POINTS)
def test_recovery_from_real_process_crash(tmp_path, point):
    path = tmp_path / 'crash.db'
    first = Store(path)
    enqueue(first)
    first.close()
    process = worker_process(path, '--lease', '0.05', '--crash-at', point)
    output, errors = process.communicate(timeout=15)
    assert process.returncode == 70, (output, errors)
    recovered = worker_process(path, '--lease', '0.05')
    output, errors = recovered.communicate(timeout=15)
    assert recovered.returncode == 0, (output, errors)
    reopened = Store(path)
    try:
        stats = reopened.stats()
        assert stats['executions'] == stats['simulated_effects'] == stats['acked'] == 1
        assert stats['dead'] == stats['pending'] == stats['inflight'] == 0
    finally:
        reopened.close()


def test_thousand_commands_and_hundred_duplicates(store):
    for i in range(1000):
        enqueue(store, f'cmd-{i}')
    for i in range(100):
        enqueue(store, f'cmd-{i}')
    run_worker(store)
    stats = store.stats()
    assert stats['executions'] == stats['simulated_effects'] == 1000
    assert stats['acked'] == 1100
    assert stats['duplicate_suppressions'] == 100


def test_transient_failures_retry_successfully(store):
    enqueue(store)
    run_worker(store, transient_failures=2)
    assert store.stats()['acked'] == 1
    assert store.db.execute('SELECT attempts FROM deliveries').fetchone()[0] == 3


def test_poison_command_is_dead_lettered(store):
    store.enqueue('bad', {'action': 'unsupported'})
    run_worker(store, max_attempts=3)
    assert store.stats()['dead'] == 1
    assert store.stats()['simulated_effects'] == 0
    assert store.db.execute('SELECT attempts FROM deliveries').fetchone()[0] == 3


def test_conflicting_command_id_rejected(store):
    enqueue(store)
    with pytest.raises(ValueError, match='different payload'):
        store.enqueue('cmd-1', {'action': 'ping', 'spacecraft': 'OTHER'})
    assert store.stats()['pending'] == 1


def test_stale_worker_cannot_execute_or_ack(store):
    enqueue(store)
    stale = store.claim(lease_seconds=0.01)
    time.sleep(0.02)
    current = store.claim()
    assert not store.execute(stale)
    assert not store.ack(stale)
    assert not store.retry(stale, 'old failure')
    assert store.execute(current)
    assert store.ack(current)
    assert store.stats()['simulated_effects'] == 1


def test_unprocessed_command_cannot_be_acknowledged(store):
    enqueue(store)
    delivery = store.claim()
    with pytest.raises(ValueError, match='unprocessed'):
        store.ack(delivery)
    assert store.stats()['inflight'] == 1


def test_expired_last_attempt_dead_letters(store):
    enqueue(store)
    store.claim(lease_seconds=0.01, max_attempts=1)
    time.sleep(0.02)
    assert store.claim(max_attempts=1) is None
    assert store.stats()['dead'] == 1


def test_concurrent_workers_preserve_exactly_once_local_effects(tmp_path):
    path = tmp_path / 'concurrent.db'
    store = Store(path)
    try:
        for i in range(100):
            enqueue(store, str(i))
            enqueue(store, str(i))
        workers = [worker_process(path) for _ in range(3)]
        for worker in workers:
            out, err = worker.communicate(timeout=30)
            assert worker.returncode == 0, (out, err)
        stats = store.stats()
        assert stats['acked'] == 200
        assert stats['executions'] == stats['simulated_effects'] == 100
    finally:
        store.close()


def test_demo_end_to_end(tmp_path):
    result = subprocess.run([sys.executable, '-m', 'ground_station', '--db', str(tmp_path / 'demo.db'), 'demo'], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    assert result.stdout.count('injected_crash') == 6
    assert '"acked": 1100' in result.stdout
