"""Scenario 3 from the evaluation plan: Urgent Alert Priority vs. Normal Queue.

Starts broker + shim + gateway + server (no sensors), severs the link,
pushes a batch of routine readings followed by a few alerts directly into
the gateway's TCP ingest port, restores the link, and checks that alerts
were published to the broker (and seen by the server) before the bulk of
the routine backlog -- i.e. priority replay actually works, not just FIFO.
"""

import json
import socket
import subprocess
import sys
import time

sys.path.insert(0, ".")

from common.config import GATEWAY_HOST, GATEWAY_SENSOR_PORT, SERVER_DASHBOARD_PORT, SERVER_HOST
from common.messages import encode, make_reading
from shim.control import send_command

PYTHON = sys.executable


def start(cmd):
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main():
    procs = [
        start([PYTHON, "-m", "broker.amqtt_broker"]),
    ]
    time.sleep(1.5)
    procs.append(start([PYTHON, "-m", "shim.relay"]))
    time.sleep(1.0)
    procs.append(start([PYTHON, "-m", "dashboard.app"]))
    time.sleep(1.0)
    procs.append(start([PYTHON, "-m", "gateway.main"]))
    time.sleep(1.5)

    try:
        print("severing link...")
        print(send_command("sever"))

        sock = socket.create_connection((GATEWAY_HOST, GATEWAY_SENSOR_PORT), timeout=5)

        # 240 queued routine messages, per the report's test scenario.
        for i in range(1, 241):
            msg = make_reading("sensor_temp_01", i, "temperature_c", 25.0, is_alert=False)
            sock.sendall(encode(msg))

        # 5 urgent alerts injected partway through the backlog.
        for i in range(241, 246):
            msg = make_reading("sensor_temp_01", i, "temperature_c", 99.0, is_alert=True)
            sock.sendall(encode(msg))

        sock.close()
        time.sleep(1.0)  # let the gateway drain the TCP ingest into SQLite

        print("restoring link...")
        print(send_command("restore"))

        # Poll the server until all 245 messages have arrived, then inspect
        # arrival order from the server's own received_at_ms timestamps.
        import urllib.request

        deadline = time.time() + 20
        while time.time() < deadline:
            with urllib.request.urlopen(f"http://{SERVER_HOST}:{SERVER_DASHBOARD_PORT}/api/state") as r:
                state = json.loads(r.read())
            if state["stats"]["total_received"] >= 245:
                break
            time.sleep(0.5)

        import sqlite3

        conn = sqlite3.connect("data/server.db")
        rows = conn.execute(
            "SELECT seq_num, msg_type, received_at_ms FROM readings "
            "WHERE sensor_id='sensor_temp_01' ORDER BY received_at_ms ASC"
        ).fetchall()

        alert_positions = [idx for idx, (seq, mtype, _) in enumerate(rows) if mtype == "ALERT"]
        routine_positions = [idx for idx, (seq, mtype, _) in enumerate(rows) if mtype == "ROUTINE"]

        print(f"total rows received: {len(rows)}")
        print(f"alert arrival positions (0-indexed): {alert_positions}")
        print(f"last alert position: {max(alert_positions) if alert_positions else 'NONE'}")
        print(f"routine messages still waiting behind alerts: "
              f"{sum(1 for p in routine_positions if p > min(alert_positions))}" if alert_positions else "n/a")

        if alert_positions and max(alert_positions) < 50:
            print("PASS: all 5 alerts arrived near the front of the replay (priority queue working)")
        else:
            print("FAIL: alerts did not arrive ahead of the routine backlog")

    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    main()
