"""Launcher: starts every component as a subprocess, in dependency order,
without Docker. Ctrl+C stops everything.

Order: broker -> shim -> dashboard/server -> gateway -> sensors.
"""

import subprocess
import sys
import time

PYTHON = sys.executable

STEPS = [
    ("broker", [PYTHON, "-m", "broker.amqtt_broker"], 1.5),
    ("shim", [PYTHON, "-m", "shim.relay"], 1.0),
    ("dashboard+server", [PYTHON, "-m", "dashboard.app"], 1.0),
    ("gateway", [PYTHON, "-m", "gateway.main"], 1.0),
    ("sensors", [PYTHON, "-m", "sensors.run_all"], 0.0),
]


def main():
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
