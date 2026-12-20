"""SQLite storage + correctness logic for the Central Server:
deduplication, missing-sequence gap detection, and delayed-message flagging.
"""

import json
import os
import sqlite3
import threading

from common.config import DELAYED_THRESHOLD_MS, SERVER_DB_PATH

_SCHEMA = """
CREATE TABLE IF NOT EXISTS readings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sensor_id TEXT NOT NULL,
    seq_num INTEGER NOT NULL,
    msg_type TEXT NOT NULL,
    metric TEXT NOT NULL,
    value REAL NOT NULL,
    created_at_ms INTEGER NOT NULL,
    received_at_ms INTEGER NOT NULL,
    delayed INTEGER NOT NULL DEFAULT 0,
    buffered_at_gateway INTEGER NOT NULL DEFAULT 0,
    UNIQUE (sensor_id, seq_num)
);
CREATE TABLE IF NOT EXISTS missing_gaps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sensor_id TEXT NOT NULL,
    seq_num INTEGER NOT NULL,
    detected_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_missing_gaps_sensor_seq
    ON missing_gaps (sensor_id, seq_num);
"""


class ServerStorage:
    def __init__(self, db_path=SERVER_DB_PATH):
        parent = os.path.dirname(db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

        self._seen = set()           # (sensor_id, seq_num) already accepted
        self._expected_seq = {}      # sensor_id -> next expected seq_num
        self.duplicate_count = 0
        self.gaps_filled = 0         # "missing" seq numbers that arrived late after all
        self._load_seen_from_db()

    def _load_seen_from_db(self):
        cur = self._conn.execute("SELECT sensor_id, seq_num FROM readings")
        for sensor_id, seq_num in cur.fetchall():
            self._seen.add((sensor_id, seq_num))
            self._expected_seq[sensor_id] = max(self._expected_seq.get(sensor_id, 0), seq_num + 1)

    def ingest(self, msg: dict, received_at_ms: int) -> dict:
        """Apply dedup / gap / delay logic to one incoming message.

        Returns a dict describing what happened:
          {"status": "duplicate"} or
          {"status": "accepted", "delayed": bool, "missing": [seq,...],
           "filled_gap": bool}

        "missing" lists sequence numbers skipped over by this message (it
        arrived ahead of them). "filled_gap" is True when this message is
        itself one of those earlier skipped numbers finally turning up (e.g.
        routine readings arriving after alerts that jumped the replay queue);
        its row is then removed from missing_gaps, so missing_gaps only ever
        holds numbers that are still genuinely absent.
        """
        sensor_id = msg["sensor_id"]
        seq_num = msg["seq_num"]
        key = (sensor_id, seq_num)

        with self._lock:
            if key in self._seen:
                self.duplicate_count += 1
                return {"status": "duplicate"}

            self._seen.add(key)

            expected = self._expected_seq.get(sensor_id, 1)
            missing = []
            if seq_num > expected:
                missing = list(range(expected, seq_num))
                for gap_seq in missing:
                    self._conn.execute(
                        "INSERT INTO missing_gaps (sensor_id, seq_num, detected_at_ms) VALUES (?, ?, ?)",
                        (sensor_id, gap_seq, received_at_ms),
                    )
            self._expected_seq[sensor_id] = max(expected, seq_num + 1)

            # A number below the high-water mark that was never seen before is
            # a late arrival. If we had flagged it as missing, un-flag it.
            filled_gap = False
            if seq_num < expected:
                cur = self._conn.execute(
                    "DELETE FROM missing_gaps WHERE sensor_id=? AND seq_num=?",
                    (sensor_id, seq_num),
                )
                if cur.rowcount > 0:
                    filled_gap = True
                    self.gaps_filled += cur.rowcount

            delay = received_at_ms - msg["created_at_ms"]
            delayed = delay > DELAYED_THRESHOLD_MS

            self._conn.execute(
                "INSERT INTO readings (sensor_id, seq_num, msg_type, metric, value, created_at_ms, "
                "received_at_ms, delayed, buffered_at_gateway) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    sensor_id,
                    seq_num,
                    msg["msg_type"],
                    msg["metric"],
                    msg["value"],
                    msg["created_at_ms"],
                    received_at_ms,
                    int(delayed),
                    int(bool(msg.get("buffered_at_gateway"))),
                ),
            )
            self._conn.commit()

            return {"status": "accepted", "delayed": delayed, "missing": missing, "filled_gap": filled_gap}

    # ---------------- Dashboard read queries ----------------

    def latest_per_sensor(self):
        with self._lock:
            cur = self._conn.execute(
                "SELECT r.sensor_id, r.seq_num, r.msg_type, r.metric, r.value, r.created_at_ms, "
                "r.received_at_ms, r.delayed "
                "FROM readings r "
                "JOIN (SELECT sensor_id, MAX(id) AS max_id FROM readings GROUP BY sensor_id) latest "
                "ON r.sensor_id = latest.sensor_id AND r.id = latest.max_id"
            )
            cols = ["sensor_id", "seq_num", "msg_type", "metric", "value", "created_at_ms", "received_at_ms", "delayed"]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def recent_alerts(self, limit=20):
        with self._lock:
            cur = self._conn.execute(
                "SELECT sensor_id, seq_num, metric, value, created_at_ms, received_at_ms "
                "FROM readings WHERE msg_type='ALERT' ORDER BY id DESC LIMIT ?",
                (limit,),
            )
            cols = ["sensor_id", "seq_num", "metric", "value", "created_at_ms", "received_at_ms"]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def missing_gaps(self, limit=50):
        with self._lock:
            cur = self._conn.execute(
                "SELECT sensor_id, seq_num, detected_at_ms FROM missing_gaps ORDER BY id DESC LIMIT ?",
                (limit,),
            )
            cols = ["sensor_id", "seq_num", "detected_at_ms"]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def delayed_messages(self, limit=50):
        with self._lock:
            cur = self._conn.execute(
                "SELECT sensor_id, seq_num, created_at_ms, received_at_ms FROM readings "
                "WHERE delayed=1 ORDER BY id DESC LIMIT ?",
                (limit,),
            )
            cols = ["sensor_id", "seq_num", "created_at_ms", "received_at_ms"]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def stats(self):
        with self._lock:
            total = self._conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
            gaps = self._conn.execute("SELECT COUNT(*) FROM missing_gaps").fetchone()[0]
            delayed = self._conn.execute("SELECT COUNT(*) FROM readings WHERE delayed=1").fetchone()[0]
            return {
                "total_received": total,
                "duplicate_count": self.duplicate_count,
                "missing_count": gaps,          # still absent right now
                "gaps_filled": self.gaps_filled,  # flagged missing, then arrived late
                "delayed_count": delayed,
            }

    def close(self):
        with self._lock:
            self._conn.close()
