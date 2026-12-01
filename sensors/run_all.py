"""Spawns one subprocess per sensor defined in common.config.SENSOR_DEFS."""

import subprocess
import sys
import time

sys.path.insert(0, ".")

from common.config import SENSOR_DEFS


def main():
    procs = []
    for sensor_id in SENSOR_DEFS:
        proc = subprocess.Popen([sys.executable, "-m", "sensors.sensor", sensor_id])
        procs.append(proc)
        time.sleep(0.2)

    print(f"Started {len(procs)} sensors. Press Ctrl+C to stop all.")
    try:
        for proc in procs:
            proc.wait()
    except KeyboardInterrupt:
        for proc in procs:
            proc.terminate()


if __name__ == "__main__":
    main()
