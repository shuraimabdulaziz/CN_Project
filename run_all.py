"""Launcher: starts every component as a subprocess, in dependency order,
without Docker. Ctrl+C stops everything.

The MQTT broker itself is NOT started here: Mosquitto runs as a standing
Windows service (installed via `winget install EclipseFoundation.Mosquitto`,
listening on 127.0.0.1:1883 with anonymous access) on dev machines that have
it. This script just checks it's reachable before wiring up the rest of the
pipeline. If Mosquitto isn't available, fall back to `python -m
broker.amqtt_broker` (pip-installable, same wire protocol) -- see README.

Order: broker preflight -> shim -> dashboard/server -> gateway -> sensors.
"""

import socket
import subprocess
import sys
import time

sys.path.insert(0, ".")

from common.config import BROKER_HOST, BROKER_PORT

PYTHON = sys.executable

STEPS = [
    ("shim", [PYTHON, "-m", "shim.relay"], 1.0),
    ("dashboard+server", [PYTHON, "-m", "dashboard.app"], 1.0),
    ("gateway", [PYTHON, "-m", "gateway.main"], 1.0),
    ("sensors", [PYTHON, "-m", "sensors.run_all"], 0.0),
]


def check_broker_reachable():
    try:
        with socket.create_connection((BROKER_HOST, BROKER_PORT), timeout=3):
            return True
    except OSError:
        return False


def main():
    if not check_broker_reachable():
        print(f"[launcher] ERROR: no MQTT broker reachable at {BROKER_HOST}:{BROKER_PORT}")
        print("[launcher] Start Mosquitto (service should auto-start; check with "
              "`Get-Service mosquitto` / services.msc) or run the fallback broker:")
        print("[launcher]     python -m broker.amqtt_broker")
        raise SystemExit(1)
    print(f"[launcher] broker reachable at {BROKER_HOST}:{BROKER_PORT}")

    procs = []
    try:
        for name, cmd, settle_sec in STEPS:
            print(f"[launcher] starting {name}: {' '.join(cmd)}")
            proc = subprocess.Popen(cmd)
            procs.append((name, proc))
            time.sleep(settle_sec)

        print("[launcher] all components started. Dashboard: http://127.0.0.1:5000")
        print("[launcher] use `python -m shim.control sever|restore|loss N|delay MS|status` "
              "to simulate link conditions.")
        print("[launcher] press Ctrl+C to stop everything.")
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[launcher] stopping all components...")
    finally:
        for name, proc in reversed(procs):
            proc.terminate()
        for name, proc in reversed(procs):
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        print("[launcher] stopped.")


if __name__ == "__main__":
    main()
