"""SQLite queue and simulated spacecraft effects share a transactional boundary."""
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path, timeout=30, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS commands (
                id TEXT PRIMARY KEY, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS deliveries (
                id INTEGER PRIMARY KEY, command_id TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                available_at REAL NOT NULL DEFAULT 0,
                token TEXT, last_error TEXT);
            CREATE INDEX IF NOT EXISTS ready_deliveries
                ON deliveries(state, available_at, id);
            CREATE TABLE IF NOT EXISTS executions (
                command_id TEXT PRIMARY KEY, payload TEXT NOT NULL,
                executed_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS spacecraft (
                id TEXT PRIMARY KEY, commands_executed INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY, timestamp REAL NOT NULL,
                event TEXT NOT NULL, delivery_id INTEGER, command_id TEXT,
                details TEXT NOT NULL);
        """)

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    def event(self, name, delivery=None, **details):
        self.db.execute(
            "INSERT INTO events(timestamp,event,delivery_id,command_id,details) VALUES(?,?,?,?,?)",
            (time.time(), name, delivery['id'] if delivery else None,
             delivery['command_id'] if delivery else None, json.dumps(details)),
        )

    def enqueue(self, command_id, payload):
        if not isinstance(command_id, str) or not command_id.strip():
            raise ValueError("command ID must be a nonempty string")
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
        with self.transaction():
            previous = self.db.execute("SELECT payload FROM commands WHERE id=?", (command_id,)).fetchone()
            if previous and previous['payload'] != encoded:
                raise ValueError("command ID already exists with a different payload")
            self.db.execute("INSERT OR IGNORE INTO commands VALUES(?,?)", (command_id, encoded))
            cursor = self.db.execute("INSERT INTO deliveries(command_id) VALUES(?)", (command_id,))
            self.event('enqueued', {'id': cursor.lastrowid, 'command_id': command_id})
            return cursor.lastrowid

    def claim(self, lease_seconds=1.0, max_attempts=5):
        if lease_seconds <= 0 or max_attempts < 1:
            raise ValueError("lease and max attempts must be positive")
        now = time.time()
        with self.transaction():
            exhausted = self.db.execute(
                "SELECT * FROM deliveries WHERE state IN ('pending','inflight') AND available_at<=? AND attempts>=?",
                (now, max_attempts),
            ).fetchall()
            for row in exhausted:
                self.db.execute("UPDATE deliveries SET state='dead', token=NULL WHERE id=?", (row['id'],))
                self.event('dead_lettered', row, reason='attempt limit reached')
            row = self.db.execute(
                "SELECT d.*, c.payload FROM deliveries d JOIN commands c ON c.id=d.command_id "
                "WHERE d.state IN ('pending','inflight') AND d.available_at<=? ORDER BY d.id LIMIT 1", (now,),
            ).fetchone()
            if row is None:
                return None
            delivery = dict(row)
            delivery.update(token=uuid.uuid4().hex, attempts=row['attempts'] + 1)
            self.db.execute(
                "UPDATE deliveries SET state='inflight',token=?,attempts=?,available_at=? WHERE id=?",
                (delivery['token'], delivery['attempts'], now + lease_seconds, row['id']),
            )
            self.event('claimed', delivery, attempt=delivery['attempts'])
            return delivery

    def owns(self, delivery):
        return self.db.execute(
            "SELECT 1 FROM deliveries WHERE id=? AND token=? AND state='inflight' AND available_at>?",
            (delivery['id'], delivery['token'], time.time()),
        ).fetchone() is not None

    def execute(self, delivery, during_execute=lambda: None):
        with self.transaction():
            if not self.owns(delivery):
                return False
            if self.db.execute("SELECT 1 FROM executions WHERE command_id=?", (delivery['command_id'],)).fetchone():
                self.event('duplicate_suppressed', delivery)
                return True
            payload = json.loads(delivery['payload'])
            if not isinstance(payload, dict) or payload.get('action') != 'ping' or not isinstance(payload.get('spacecraft'), str) or not payload['spacecraft']:
                raise ValueError("expected action='ping' and a nonempty spacecraft string")
            self.db.execute(
                "INSERT INTO spacecraft VALUES(?,1) ON CONFLICT(id) DO UPDATE SET commands_executed=commands_executed+1",
                (payload['spacecraft'],),
            )
            during_execute()
            self.db.execute("INSERT INTO executions VALUES(?,?,?)", (delivery['command_id'], delivery['payload'], time.time()))
            self.event('executed', delivery)
            return True

    def ack(self, delivery):
        with self.transaction():
            if not self.owns(delivery):
                return False
            if not self.db.execute("SELECT 1 FROM executions WHERE command_id=?", (delivery['command_id'],)).fetchone():
                raise ValueError("cannot acknowledge an unprocessed command")
            self.db.execute("UPDATE deliveries SET state='acked',token=NULL WHERE id=?", (delivery['id'],))
            self.event('acknowledged', delivery)
            return True

    def retry(self, delivery, error, max_attempts=5, backoff=0.05):
        with self.transaction():
            if not self.owns(delivery):
                return False
            dead = delivery['attempts'] >= max_attempts
            delay = min(backoff * 2 ** min(delivery['attempts'] - 1, 20), 30)
            self.db.execute(
                "UPDATE deliveries SET state=?,token=NULL,available_at=?,last_error=? WHERE id=?",
                ('dead' if dead else 'pending', time.time() + delay, str(error), delivery['id']),
            )
            self.event('dead_lettered' if dead else 'retry_scheduled', delivery, error=str(error))
            return True

    def stats(self):
        counts = {state: 0 for state in ('pending', 'inflight', 'acked', 'dead')}
        counts.update(dict(self.db.execute("SELECT state,count(*) FROM deliveries GROUP BY state")))
        counts['unique_commands'] = self.db.execute("SELECT count(*) FROM commands").fetchone()[0]
        counts['executions'] = self.db.execute("SELECT count(*) FROM executions").fetchone()[0]
        counts['simulated_effects'] = self.db.execute("SELECT coalesce(sum(commands_executed),0) FROM spacecraft").fetchone()[0]
        counts['duplicate_suppressions'] = self.db.execute("SELECT count(*) FROM events WHERE event='duplicate_suppressed'").fetchone()[0]
        return counts
