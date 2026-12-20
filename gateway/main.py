"""Edge Gateway.

- TCP server accepting sensor connections (newline-delimited JSON).
- Every incoming message is written to SQLite as PENDING before anything
  else happens (store-and-forward).
- A paho-mqtt client connects to the broker (via the disconnect shim) and
  publishes at QoS 1. On connect/reconnect, a background replay worker
  drains PENDING rows, alerts first, then routine, in sequence order.
- On disconnect, any SENT-but-not-yet-ACKED rows are reverted to PENDING so
  they get retried (duplicates are expected here and are handled by the
  server's dedup logic, per the project spec).
- Optional adaptive rate control: if the pending backlog grows past a
  threshold, sensors are told to slow down via a one-line directive on
  their TCP connection; told to resume once the backlog clears.
"""

import json
import socket
import sys
import threading
import time

sys.path.insert(0, ".")

import paho.mqtt.client as mqtt

from common.config import (
    GATEWAY_ADAPTIVE_BACKLOG_THRESHOLD,
    GATEWAY_KEEPALIVE_SEC,
    GATEWAY_MQTT_CLIENT_ID,
    GATEWAY_PUBLISH_QOS,
    GATEWAY_SENSOR_PORT,
    SHIM_HOST,
    SHIM_PORT,
    ensure_dirs,
)
from common.messages import topic_for
from gateway.buffer import GatewayBuffer

REPLAY_POLL_INTERVAL_SEC = 0.5
REPLAY_BATCH_SIZE = 50


class Gateway:
    def __init__(self):
        ensure_dirs()
        self.buffer = GatewayBuffer()
        self.connected = threading.Event()
        self.sensor_sockets_lock = threading.Lock()
        self.sensor_sockets = []  # for adaptive rate-control broadcast
        self.rate_mode = "NORMAL"

        self.mqtt_client = mqtt.Client(client_id=GATEWAY_MQTT_CLIENT_ID, clean_session=False)
        self.mqtt_client.on_connect = self._on_connect
        self.mqtt_client.on_disconnect = self._on_disconnect
        self.mqtt_client.on_publish = self._on_publish
        # row_id is tracked by mqtt mid (message id) assigned at publish time
        self._mid_to_rowid = {}
        self._early_acked_mids = set()
        self._mid_lock = threading.Lock()

    # ---------------- MQTT lifecycle ----------------

    def _on_connect(self, client, userdata, flags, rc, properties=None):
        if rc == 0:
            print("[gateway] connected to broker")
            self.connected.set()
        else:
            print(f"[gateway] broker connect failed rc={rc}")

    def _on_disconnect(self, client, userdata, rc, properties=None):
        print(f"[gateway] disconnected from broker (rc={rc}); buffering locally")
        self.connected.clear()
        with self._mid_lock:
            self._mid_to_rowid.clear()
            self._early_acked_mids.clear()
        self.buffer.revert_unacked_to_pending()

    def _on_publish(self, client, userdata, mid, reason_code=None, properties=None):
        with self._mid_lock:
            row_id = self._mid_to_rowid.pop(mid, None)
            if row_id is None and GATEWAY_PUBLISH_QOS != 0:
                self._early_acked_mids.add(mid)
        if row_id is not None:
            self.buffer.mark_acked_by_id(row_id)

    def start_mqtt(self):
        self.mqtt_client.connect_async(SHIM_HOST, SHIM_PORT, keepalive=GATEWAY_KEEPALIVE_SEC)
        self.mqtt_client.loop_start()

    # ---------------- Replay worker ----------------

    def replay_loop(self):
        while True:
            if self.connected.is_set():
                batch = self.buffer.fetch_pending_batch(REPLAY_BATCH_SIZE)
                for row_id, payload_json in batch:
                    if not self.connected.is_set():
                        break
                    msg = json.loads(payload_json)
                    msg["buffered_at_gateway"] = True
                    topic = topic_for(msg)
                    if GATEWAY_PUBLISH_QOS == 0:
                        self.mqtt_client.publish(topic, json.dumps(msg), qos=0)
                        self.buffer.mark_acked_by_id(row_id)
                    else:
                        result = self.mqtt_client.publish(topic, json.dumps(msg), qos=GATEWAY_PUBLISH_QOS)
                        already_acked = False
                        with self._mid_lock:
                            if result.mid in self._early_acked_mids:
                                self._early_acked_mids.discard(result.mid)
                                already_acked = True
                            else:
                                self._mid_to_rowid[result.mid] = row_id
                        if already_acked:
                            self.buffer.mark_acked_by_id(row_id)
                        else:
                            self.buffer.mark_sent(row_id, result.mid)

            self._check_adaptive_rate()
            time.sleep(REPLAY_POLL_INTERVAL_SEC)

    def _check_adaptive_rate(self):
        backlog = self.buffer.pending_count()
        if backlog > GATEWAY_ADAPTIVE_BACKLOG_THRESHOLD and self.rate_mode != "SLOW":
            self.rate_mode = "SLOW"
            self._broadcast_rate_directive("SLOW")
            print(f"[gateway] backlog={backlog} > {GATEWAY_ADAPTIVE_BACKLOG_THRESHOLD}; told sensors to SLOW")
        elif backlog == 0 and self.rate_mode != "NORMAL":
            self.rate_mode = "NORMAL"
            self._broadcast_rate_directive("NORMAL")
            print("[gateway] backlog cleared; told sensors to resume NORMAL rate")

    def _broadcast_rate_directive(self, directive):
        with self.sensor_sockets_lock:
            dead = []
            for sock in self.sensor_sockets:
                try:
                    sock.sendall((directive + "\n").encode("utf-8"))
                except OSError:
                    dead.append(sock)
            for sock in dead:
                self.sensor_sockets.remove(sock)

    # ---------------- Sensor ingest (raw TCP) ----------------

    def handle_sensor(self, conn, addr):
        with self.sensor_sockets_lock:
            self.sensor_sockets.append(conn)
        print(f"[gateway] sensor connected from {addr}")
        buf = b""
        try:
            while True:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    if not line.strip():
                        continue
                    msg = json.loads(line.decode("utf-8"))
                    self.buffer.enqueue(msg)
        except (ConnectionResetError, OSError):
            pass
        finally:
            with self.sensor_sockets_lock:
                if conn in self.sensor_sockets:
                    self.sensor_sockets.remove(conn)
            conn.close()
            print(f"[gateway] sensor disconnected {addr}")

    def run_tcp_server(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("0.0.0.0", GATEWAY_SENSOR_PORT))
        srv.listen(16)
        print(f"[gateway] listening for sensors on 0.0.0.0:{GATEWAY_SENSOR_PORT}")
        while True:
            conn, addr = srv.accept()
            threading.Thread(target=self.handle_sensor, args=(conn, addr), daemon=True).start()

    def run(self):
        self.start_mqtt()
        threading.Thread(target=self.replay_loop, daemon=True).start()
        self.run_tcp_server()


if __name__ == "__main__":
    Gateway().run()
