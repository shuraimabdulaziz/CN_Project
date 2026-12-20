"""Store-and-forward SQLite buffer for the Edge Gateway.

Every message received from a sensor is written here with status PENDING
before anything is published to the broker. Once the broker PUBACKs
(QoS 1), the row is marked ACKED. WAL mode + a thread lock keep concurrent
reads (replay worker) and writes (ingest thread) from locking each other out.
"""

import json
import sqlite3
import threading

from common.config import GATEWAY_DB_PATH, GATEWAY_REPLAY_MODE

# SQL ORDER BY clauses for the two replay modes. Fixed strings, never built
# from user input.
_REPLAY_ORDER = {
    "priority": "priority DESC, seq_num ASC",
    "fifo": "id ASC",
}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sensor_id TEXT NOT NULL,
    seq_num INTEGER NOT NULL,
    priority INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    payload TEXT NOT NULL,
    mqtt_mid INTEGER,
    created_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_status_priority
    ON messages (status, priority, seq_num);
CREATE INDEX IF NOT EXISTS idx_messages_mid ON messages (mqtt_mid);
"""


class GatewayBuffer:
    def __init__(self, db_path=GATEWAY_DB_PATH):
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    def enqueue(self, msg: dict) -> int:
        """Insert a message as PENDING. Returns the row id."""
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO messages (sensor_id, seq_num, priority, status, payload, created_at_ms) "
                "VALUES (?, ?, ?, 'PENDING', ?, ?)",
                (msg["sensor_id"], msg["seq_num"], msg["priority"], json.dumps(msg), msg["created_at_ms"]),
            )
            self._conn.commit()
            return cur.lastrowid

    def mark_sent(self, row_id: int, mqtt_mid: int):
        """Mark a row as having been published with the given MQTT message id,
        awaiting PUBACK confirmation."""
        with self._lock:
            self._conn.execute(
                "UPDATE messages SET status='SENT', mqtt_mid=? WHERE id=? AND status='PENDING'",
                (mqtt_mid, row_id),
            )
            self._conn.commit()

    def mark_acked_by_id(self, row_id: int):
        with self._lock:
            self._conn.execute(
                "UPDATE messages SET status='ACKED' WHERE id=?",
                (row_id,),
            )
            self._conn.commit()

    def mark_acked_by_mid(self, mqtt_mid: int):
        with self._lock:
            self._conn.execute(
                "UPDATE messages SET status='ACKED' WHERE mqtt_mid=? AND status='SENT'",
                (mqtt_mid,),
            )
            self._conn.commit()

    def revert_unacked_to_pending(self):
        """On disconnect, anything still SENT (never PUBACKed) goes back to
        PENDING so the replay worker retries it."""
        with self._lock:
            self._conn.execute("UPDATE messages SET status='PENDING' WHERE status='SENT'")
            self._conn.commit()

    def fetch_pending_batch(self, limit=50):
        """Default ("priority" mode): alerts (priority 1) before routine
        (priority 0); within a priority, oldest sequence first. In "fifo" mode
        (tests only) it is plain arrival order."""
        order = _REPLAY_ORDER.get(GATEWAY_REPLAY_MODE, _REPLAY_ORDER["priority"])
        with self._lock:
            cur = self._conn.execute(
                f"SELECT id, payload FROM messages WHERE status='PENDING' "
                f"ORDER BY {order} LIMIT ?",
                (limit,),
            )
            return cur.fetchall()

    def pending_count(self) -> int:
        with self._lock:
            cur = self._conn.execute("SELECT COUNT(*) FROM messages WHERE status='PENDING'")
            return cur.fetchone()[0]

    def close(self):
        with self._lock:
            self._conn.close()
