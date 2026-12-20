"""Generic simulated sensor: connects to the Edge Gateway over raw TCP and
streams newline-delimited JSON readings at a configurable rate.

Run one process per sensor, e.g.:
    python -m sensors.sensor sensor_temp_01
"""

import random
import select
import socket
import sys
import time

sys.path.insert(0, ".")

from common.config import (
    GATEWAY_HOST,
    GATEWAY_SENSOR_PORT,
    SENSOR_ALERT_PROBABILITY,
    SENSOR_DEFS,
    SENSOR_NORMAL_INTERVAL_SEC,
    SENSOR_SLOW_INTERVAL_SEC,
)
from common.messages import encode, make_reading


def connect_with_retry(host, port, log_prefix):
    delay = 1
    while True:
        try:
            sock = socket.create_connection((host, port), timeout=5)
            print(f"{log_prefix} connected to gateway at {host}:{port}")
            return sock
        except OSError as exc:
            print(f"{log_prefix} gateway unreachable ({exc}); retrying in {delay}s")
            time.sleep(delay)
            delay = min(delay * 2, 10)


def run_sensor(sensor_id):
    if sensor_id not in SENSOR_DEFS:
        raise SystemExit(f"Unknown sensor_id {sensor_id!r}. Known: {list(SENSOR_DEFS)}")

    cfg = SENSOR_DEFS[sensor_id]
    metric = cfg["metric"]
    log_prefix = f"[{sensor_id}]"

    seq_num = 0
    interval = SENSOR_NORMAL_INTERVAL_SEC
    sock = connect_with_retry(GATEWAY_HOST, GATEWAY_SENSOR_PORT, log_prefix)
    recv_buf = b""

    try:
        while True:
            seq_num += 1
            if random.random() < SENSOR_ALERT_PROBABILITY:
                # Occasional abnormal spike: lands above the alert threshold
                # by 0.5x to 3x the sensor's normal jitter.
                value = round(cfg["alert_threshold"] + random.uniform(0.5, 3.0) * cfg["jitter"], 2)
            else:
                value = round(cfg["base"] + random.uniform(-cfg["jitter"], cfg["jitter"]), 2)
            is_alert = value >= cfg["alert_threshold"]
            msg = make_reading(sensor_id, seq_num, metric, value, is_alert)

            try:
                sock.sendall(encode(msg))
            except OSError as exc:
                print(f"{log_prefix} send failed ({exc}); reconnecting")
                sock.close()
                sock = connect_with_retry(GATEWAY_HOST, GATEWAY_SENSOR_PORT, log_prefix)
                recv_buf = b""
                continue

            kind = "ALERT" if is_alert else "routine"
            print(f"{log_prefix} seq={seq_num} {kind} {metric}={value}")

            # Optional adaptive rate control: gateway may send back a control
            # line telling this sensor to slow down / resume normal rate.
            # select() avoids touching the socket's blocking/timeout mode.
            readable, _, _ = select.select([sock], [], [], 0.05)
            if readable:
                try:
                    chunk = sock.recv(256)
                except OSError:
                    chunk = b""
                if chunk:
                    recv_buf += chunk
                    while b"\n" in recv_buf:
                        line, recv_buf = recv_buf.split(b"\n", 1)
                        directive = line.decode("utf-8").strip()
                        if directive == "SLOW":
                            interval = SENSOR_SLOW_INTERVAL_SEC
                            print(f"{log_prefix} gateway requested SLOW rate")
                        elif directive == "NORMAL":
                            interval = SENSOR_NORMAL_INTERVAL_SEC
                            print(f"{log_prefix} gateway requested NORMAL rate")

            time.sleep(interval)
    finally:
        sock.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python -m sensors.sensor <sensor_id>")
    run_sensor(sys.argv[1])
