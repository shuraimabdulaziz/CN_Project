"""Message packet format shared by sensors, gateway, and server.

Packet fields (per project spec):
  sensor_id, seq_num, msg_type (ROUTINE|ALERT), priority (0|1),
  metric, value, created_at_ms, buffered_at_gateway
"""

import json
import time

from common.config import MSG_TYPE_ALERT, MSG_TYPE_ROUTINE, PRIORITY_ALERT, PRIORITY_ROUTINE


def now_ms():
    return int(time.time() * 1000)


def make_reading(sensor_id, seq_num, metric, value, is_alert):
    return {
        "sensor_id": sensor_id,
        "seq_num": seq_num,
        "msg_type": MSG_TYPE_ALERT if is_alert else MSG_TYPE_ROUTINE,
        "priority": PRIORITY_ALERT if is_alert else PRIORITY_ROUTINE,
        "metric": metric,
        "value": value,
        "created_at_ms": now_ms(),
        "buffered_at_gateway": False,
    }


def encode(msg: dict) -> bytes:
    """Newline-delimited JSON frame for the raw-TCP sensor->gateway link."""
    return (json.dumps(msg) + "\n").encode("utf-8")


def decode(line: bytes) -> dict:
    return json.loads(line.decode("utf-8"))


def topic_for(msg: dict) -> str:
    from common.config import ALERT_TOPIC_PREFIX, TELEMETRY_TOPIC_PREFIX

    prefix = ALERT_TOPIC_PREFIX if msg["msg_type"] == MSG_TYPE_ALERT else TELEMETRY_TOPIC_PREFIX
    return f"{prefix}/{msg['sensor_id']}"
