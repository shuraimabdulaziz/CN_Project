"""Shared helpers for the integration tests.

Every test needs the same thing: a complete, throw-away copy of the system
(broker + shim + server/dashboard + gateway) that cannot interfere with a copy
you are running by hand. `Stack` does that:

  * it starts its OWN amqtt broker, so it never touches a Mosquitto service
    (and no stale MQTT sessions are left over between runs);
  * it shifts every port by a random offset (see IOT_PORT_OFFSET in
    common/config.py), so several stacks can run side by side and none of
    them collides with `python run_all.py` on the normal ports;
  * it keeps the databases in a temporary folder that is deleted afterwards,
    so your real data/ folder is never read or written;
  * it waits until each component is actually ready instead of sleeping for
    a fixed time.

Tests import this module FIRST, then use `Stack`, `TrafficGen` and friends.
"""

import csv
import json
import os
import random
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

# We want the *base* port numbers here; each Stack adds its own offset for the
# processes it launches.
os.environ.pop("IOT_PORT_OFFSET", None)

import paho.mqtt.client as mqtt  # noqa: E402

from common import config as BASE  # noqa: E402
from common.messages import encode, make_reading, topic_for  # noqa: E402

PYTHON = sys.executable
SENSOR_IDS = list(BASE.SENSOR_DEFS)
RESULTS_DIR = os.path.join(ROOT, "results")


# ---------------------------------------------------------------- utilities

def _port_free(port):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        s.close()


def _pick_offset():
    ports = [
        BASE.GATEWAY_SENSOR_PORT,
        BASE.BROKER_PORT,
        BASE.SHIM_PORT,
        BASE.SHIM_CONTROL_PORT,
        BASE.SERVER_DASHBOARD_PORT,
    ]
    for _ in range(500):
        offset = random.randrange(1000, 40000, 10)
        if all(_port_free(p + offset) for p in ports):
            return offset
    raise RuntimeError("could not find a free block of ports for the test stack")


def wait_port(port, timeout=40.0):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise TimeoutError(f"port {port} did not open within {timeout}s")


def mean(values):
    values = list(values)
    return sum(values) / len(values) if values else 0.0


def pct(part, whole):
    return 100.0 * part / whole if whole else 0.0


def write_csv(name, rows):
    """rows: list of dicts with the same keys. Written to results/<name>.csv."""
    if not rows:
        return None
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.join(RESULTS_DIR, name)
    cols = list(rows[0].keys())
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=cols)
        writer.writeheader()
        writer.writerows(rows)
    return path


# -------------------------------------------------------------------- Stack

class Stack:
    """One isolated copy of the system.

    gateway=False starts everything except the real gateway (used for the
    "no buffering" baseline, where the test publishes through the shim itself).
    """

    def __init__(self, label, publish_qos=1, subscribe_qos=None, replay_mode="priority", gateway=True):
        self.label = label
        self.with_gateway = gateway
        self.offset = _pick_offset()
        self.data_dir = tempfile.mkdtemp(prefix=f"iot_{label}_")
        self.log_dir = os.path.join(self.data_dir, "logs")
        os.makedirs(self.log_dir, exist_ok=True)

        self.gateway_port = BASE.GATEWAY_SENSOR_PORT + self.offset
        self.broker_port = BASE.BROKER_PORT + self.offset
        self.shim_port = BASE.SHIM_PORT + self.offset
        self.shim_control_port = BASE.SHIM_CONTROL_PORT + self.offset
        self.dashboard_port = BASE.SERVER_DASHBOARD_PORT + self.offset

        self.env = dict(os.environ)
        self.env.update(
            IOT_PORT_OFFSET=str(self.offset),
            IOT_DATA_DIR=self.data_dir,
            GATEWAY_PUBLISH_QOS=str(publish_qos),
            SERVER_SUBSCRIBE_QOS=str(publish_qos if subscribe_qos is None else subscribe_qos),
            GATEWAY_REPLAY_MODE=replay_mode,
            PYTHONUNBUFFERED="1",
        )
        self._procs = []
        self._logs = []

    # ---- lifecycle

    def _spawn(self, name, args):
        log = open(os.path.join(self.log_dir, f"{name}.log"), "w")
        self._logs.append(log)
        proc = subprocess.Popen([PYTHON] + args, cwd=ROOT, env=self.env, stdout=log, stderr=subprocess.STDOUT)
        self._procs.append((name, proc))
        return proc

    def start(self):
        try:
            self._spawn("broker", ["-m", "broker.amqtt_broker"])
            wait_port(self.broker_port)
            self._spawn("shim", ["-m", "shim.relay"])
            wait_port(self.shim_port)
            wait_port(self.shim_control_port)
            self._spawn("server", ["-m", "dashboard.app"])
            self._wait_dashboard()
            time.sleep(1.0)  # let the server's MQTT subscription finish
            if self.with_gateway:
                self._spawn("gateway", ["-m", "gateway.main"])
                wait_port(self.gateway_port)
                self._wait_gateway_linked()
        except Exception:
            self.stop(keep_data=True)
            raise
        return self

    def _wait_dashboard(self, timeout=40.0):
        end = time.time() + timeout
        while time.time() < end:
            try:
                self.state()
                return
            except Exception:
                time.sleep(0.3)
        raise TimeoutError("dashboard/server did not come up; see " + self.log_dir)

    def _wait_gateway_linked(self, timeout=40.0):
        """The shim reports how many connections it is relaying; the gateway's
        MQTT connection is the only one routed through it."""
        end = time.time() + timeout
        while time.time() < end:
            status = self.control("status")
            if status.startswith("OK ") and "conns=0" not in status:
                return
            time.sleep(0.3)
        raise TimeoutError("gateway never connected to the broker; see " + self.log_dir)

    def stop(self, keep_data=False):
        for _, proc in reversed(self._procs):
            try:
                proc.terminate()
            except OSError:
                pass
        for _, proc in reversed(self._procs):
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        for log in self._logs:
            log.close()
        self._procs, self._logs = [], []
        if not keep_data and not os.environ.get("KEEP_TEST_DATA"):
            shutil.rmtree(self.data_dir, ignore_errors=True)

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc):
        self.stop()

    # ---- control + observation

    def control(self, *args):
        """Send a command to the shim: sever / restore / loss N / delay MS / status."""
        line = " ".join(str(a) for a in args)
        with socket.create_connection(("127.0.0.1", self.shim_control_port), timeout=5) as s:
            s.sendall((line + "\n").encode("utf-8"))
            return s.recv(4096).decode("utf-8").strip()

    def state(self):
        url = f"http://127.0.0.1:{self.dashboard_port}/api/state"
        with urllib.request.urlopen(url, timeout=5) as r:
            return json.loads(r.read())

    def stats(self):
        return self.state()["stats"]

    def open_gateway_socket(self):
        return socket.create_connection(("127.0.0.1", self.gateway_port), timeout=5)

    def _db(self):
        return sqlite3.connect(os.path.join(self.data_dir, "server.db"), timeout=10)

    def delivered_count(self):
        conn = self._db()
        try:
            return conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
        finally:
            conn.close()

    def rows(self):
        """Every reading the server accepted:
        (sensor_id, seq_num, msg_type, created_at_ms, received_at_ms)."""
        conn = self._db()
        try:
            return conn.execute(
                "SELECT sensor_id, seq_num, msg_type, created_at_ms, received_at_ms FROM readings"
            ).fetchall()
        finally:
            conn.close()

    def has_duplicate_rows(self):
        conn = self._db()
        try:
            total = conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
            distinct = conn.execute(
                "SELECT COUNT(*) FROM (SELECT DISTINCT sensor_id, seq_num FROM readings)"
            ).fetchone()[0]
            return total != distinct
        finally:
            conn.close()

    def wait_delivered(self, expected, timeout):
        """Poll until the server holds `expected` readings or `timeout` passes.
        Returns True if everything arrived."""
        end = time.time() + timeout
        while time.time() < end:
            if self.delivered_count() >= expected:
                return True
            time.sleep(0.5)
        return self.delivered_count() >= expected


# ------------------------------------------------------------ traffic makers

class TrafficGen(threading.Thread):
    """Plays the part of the sensors: every tick, one routine reading per
    sensor, numbered 1, 2, 3... exactly like sensors/sensor.py, but with fixed
    values so the test knows precisely what was sent (`self.sent`).

    `sink(msg)` decides where each reading goes: into the real gateway over
    TCP, or into a naive no-buffer forwarder for the baseline.
    """

    def __init__(self, sink, rate_hz=1.0):
        super().__init__(daemon=True)
        self.sink = sink
        self.period = 1.0 / rate_hz
        self.sent = {}  # (sensor_id, seq_num) -> created_at_ms
        self._seq = {sid: 0 for sid in SENSOR_IDS}
        self._halt = threading.Event()  # (not "_stop": Thread uses that name internally)
        self.error = None

    def run(self):
        next_tick = time.time()
        try:
            while not self._halt.is_set():
                for sid in SENSOR_IDS:
                    self._seq[sid] += 1
                    cfg = BASE.SENSOR_DEFS[sid]
                    msg = make_reading(sid, self._seq[sid], cfg["metric"], cfg["base"], False)
                    self.sent[(sid, self._seq[sid])] = msg["created_at_ms"]
                    self.sink(msg)
                next_tick += self.period
                delay = next_tick - time.time()
                if delay > 0:
                    self._halt.wait(delay)
        except Exception as exc:  # surfaced by the test after stop()
            self.error = exc

    def stop(self):
        self._halt.set()
        self.join(timeout=5)
        if self.error:
            raise self.error


class NaiveForwarder:
    """The baseline: a 'gateway' with NO store-and-forward. It publishes every
    reading straight to the broker (through the shim) at QoS 0 and simply
    drops the reading if the link is down at that moment."""

    def __init__(self, shim_port):
        self.shim_port = shim_port
        self.connected = False
        self.dropped = 0
        self._lock = threading.Lock()
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="naive-gateway", clean_session=True)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect

    def _on_connect(self, client, userdata, flags, rc, properties):
        self.connected = not rc.is_failure

    def _on_disconnect(self, client, userdata, disconnect_flags, rc, properties):
        self.connected = False

    def start(self):
        self.client.connect_async("127.0.0.1", self.shim_port, keepalive=BASE.GATEWAY_KEEPALIVE_SEC)
        self.client.loop_start()
        end = time.time() + 30
        while not self.connected and time.time() < end:
            time.sleep(0.1)
        if not self.connected:
            raise TimeoutError("naive forwarder could not connect through the shim")
        return self

    def send(self, msg):
        if self.connected:
            self.client.publish(topic_for(msg), json.dumps(msg), qos=0)
        else:
            with self._lock:
                self.dropped += 1

    def stop(self):
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:
            pass


# ------------------------------------------------------------ result helpers

def delivery_summary(sent, rows):
    """Compare what was sent against what the server stored.

    sent: {(sensor_id, seq): created_ms}; rows: Stack.rows().
    """
    got = {(sid, seq): recv for sid, seq, _t, _c, recv in rows}
    delivered = [k for k in sent if k in got]
    return {
        "sent": len(sent),
        "delivered": len(delivered),
        "delivery_pct": pct(len(delivered), len(sent)),
        "lost": len(sent) - len(delivered),
        "received_at": got,
    }
