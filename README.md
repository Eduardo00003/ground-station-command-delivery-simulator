# Ground-Station Command Delivery Simulator

A Python producer–consumer simulator that delivers spacecraft commands through a durable **local SQLite queue**. No AWS account, SQS, Docker, credentials, or runtime dependencies are needed.

The reproducible demo processes **1,000 unique commands and 100 duplicate deliveries**, injecting **six actual worker-process crashes** along the way. SQLite stores delivery attempts, acknowledgments, command execution records, simulated spacecraft effects, and structured diagnostic events.

## Quick start

Requires Python 3.10 or newer. Run from this repository:

```sh
python3 -m ground_station --db demo.db demo
```

The demo requires a fresh database path and leaves its records available for inspection. Run it again with another path, such as `--db demo-2.db`.

Expected final counters:

```json
{
  "pending": 0,
  "inflight": 0,
  "acked": 1100,
  "dead": 0,
  "unique_commands": 1000,
  "executions": 1000,
  "simulated_effects": 1000,
  "duplicate_suppressions": 101
}
```

There are 100 intentionally duplicated deliveries and one additional replay after a worker crashes between execution and acknowledgment. Each simulated command increments its target spacecraft's persistent counter exactly once.

## Producer and worker

```sh
python3 -m ground_station --db station.db produce --count 1000 --duplicates 100
python3 -m ground_station --db station.db worker
python3 -m ground_station --db station.db status
python3 -m ground_station --db station.db events --limit 15
```

`produce` creates a new batch of command IDs each time. Multiple worker processes may share the same local database. A worker waits for pending retries and expired leases, then exits when all deliveries are acknowledged or dead-lettered. Workers started on an empty queue exit immediately.

Inject a crash, then restart the worker:

```sh
python3 -m ground_station --db station.db produce --count 10 --duplicates 2
python3 -m ground_station --db station.db worker --crash-at after_execute
# The injected worker exits with code 70.
python3 -m ground_station --db station.db worker
```

Use `--lease` to configure visibility timeout in seconds and `--max-attempts` to set the delivery attempt budget. Failed processing is retried with exponential backoff capped at 30 seconds; exhausted deliveries remain in the database with state `dead` and diagnostic events. Crash-expired leases also consume attempts. Dead-lettered deliveries are retained for inspection; automatic redrive is not implemented.

## How delivery works

```mermaid
flowchart LR
    P[Producer] --> Q[(SQLite deliveries)]
    Q -->|Claim with lease and token| W[Worker]
    W --> T[Transaction: deduplicate, apply effect, record execution]
    T --> A[Acknowledge delivery]
    W -->|Crash or retry| Q
    W -->|Attempt limit| D[Dead-letter record]
```

- `BEGIN IMMEDIATE` serializes queue claims and simulated effect transactions. WAL mode permits concurrent readers; full synchronous commits provide durable local records.
- Every delivery receives a new ownership token. Expired or replaced tokens cannot execute, acknowledge, or schedule retries.
- Command IDs identify immutable payloads. Reusing an ID with a different payload is rejected.
- Execution records and simulated effects commit atomically. A crash inside that transaction rolls both back. A crash after commit allows redelivery, but the persistent execution record suppresses the repeated effect.
- Acknowledgment is separate from execution, intentionally modeling at-least-once delivery.
- Events are persisted as structured records and exported as JSON lines with `events`. Injected crashes also print a JSON diagnostic before the process exits.

**Scope:** this models local command processing, not real spacecraft communication or SQS compatibility. Exactly-once simulated effects are possible because the effects and deduplication records share one SQLite transaction. External effects (radio transmissions, HTTP calls, other databases) need their own idempotency or transactional protocol. SQLite is intended for a local filesystem, and this project does not model host/disk loss or provide a distributed broker.

## Tests

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
python -m pytest -q
```

Six parametrized recovery tests launch actual subprocesses and use `os._exit(70)` to bypass Python cleanup, then start a new worker against the same database:

| Failure point | Recovery behavior |
| --- | --- |
| Before claim | Delivery remains pending |
| After claim | Expired lease permits redelivery |
| Before execution | New worker processes the leased command after timeout |
| During effect transaction | SQLite rolls back the incomplete effect |
| After execution, before acknowledgment | Persistent record prevents repeat execution |
| After acknowledgment | Completed delivery remains acknowledged |

Additional tests cover 1,000 commands plus 100 duplicates, transient retries, poison-command dead letters, conflicting payloads, stale workers, premature acknowledgment, exhausted leases, concurrent worker processes, and the complete demo. GitHub Actions runs the suite on Python 3.10–3.13.

## Project layout

- `ground_station/store.py`: durable queue, ownership checks, processing records, effects, and events.
- `ground_station/worker.py`: consumer loop, retry handling, and crash injection.
- `ground_station/cli.py`: producer, worker, inspection, and supervised demo.
- `tests/test_delivery.py`: recovery and delivery correctness tests.

## Resume description

**Ground-Station Command Delivery Simulator — Python, SQLite, pytest**

- Built a durable producer–consumer workflow that processes 1,000 simulated ground-station commands despite injected worker failures, using retries and acknowledgment tracking.
- Prevented repeated simulated command execution across 100 injected duplicate deliveries using command-ID deduplication and persistent SQLite processing records.
- Verified recovery across six worker crash scenarios through automated subprocess-based pytest tests and structured diagnostic events.

These claims describe the reproducible local demo; the project does not use AWS SQS.
