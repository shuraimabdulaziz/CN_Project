"""Scenario 3 from the evaluation plan: Urgent Alert Priority vs. Normal Queue.

For each replay mode ("fifo" = plain oldest-first, "priority" = alerts first)
this test starts its own copy of the system, cuts the Gateway<->Broker link,
pushes 240 routine readings followed by 5 urgent alerts into the gateway,
restores the link and watches the backlog drain into the server.

What is measured, per mode:
  * how long after the backlog STARTS arriving each alert / routine message
    shows up ("recovery wait"). Measuring from the first arrival instead of
    from the restore command removes the MQTT client's reconnect delay, which
    is the same in both modes and would hide the difference;
  * the arrival positions of the alerts (0 = first message to arrive).

Pass criteria:
  1. priority mode: all 5 alerts are among the first 50 arrivals;
  2. priority mode: alerts wait at least 60% less than the average routine
     message (Objective 3 of the report);
  3. priority mode: alerts also wait at least 60% less than the same alerts
     do under plain FIFO replay;
  4. no data is lost in either mode, and no phantom 'missing' entries remain.

    python -m tests.test_priority_replay
"""

import socket
import sys
import time

from tests import harness as H
from common.messages import encode, make_reading

ROUTINE_COUNT = 240
ALERT_COUNT = 5
SENSOR = "sensor_temp_01"


def run_mode(mode):
    with H.Stack(f"prio_{mode}", replay_mode=mode) as stack:
        print(f"[{mode}] link up, severing...")
        stack.control("sever")
        time.sleep(1.0)

        sock = stack.open_gateway_socket()
        for i in range(1, ROUTINE_COUNT + 1):
            sock.sendall(encode(make_reading(SENSOR, i, "temperature_c", 25.0, False)))
        for i in range(ROUTINE_COUNT + 1, ROUTINE_COUNT + ALERT_COUNT + 1):
            sock.sendall(encode(make_reading(SENSOR, i, "temperature_c", 99.0, True)))
        sock.shutdown(socket.SHUT_WR)
        sock.settimeout(30)
        while sock.recv(4096):  # drain any SLOW/NORMAL directives until gateway closes
            pass
        sock.close()

        total = ROUTINE_COUNT + ALERT_COUNT
        print(f"[{mode}] restoring link, {total} messages queued on disk...")
        stack.control("restore")
        complete = stack.wait_delivered(total, timeout=90)
        time.sleep(1.0)

        rows = sorted(stack.rows(), key=lambda r: r[4])  # by received_at_ms
        stats = stack.stats()
        first_arrival = rows[0][4] if rows else 0
        alert_waits = [(r[4] - first_arrival) / 1000.0 for r in rows if r[2] == "ALERT"]
        routine_waits = [(r[4] - first_arrival) / 1000.0 for r in rows if r[2] == "ROUTINE"]
        alert_positions = [i for i, r in enumerate(rows) if r[2] == "ALERT"]

        return {
            "mode": mode,
            "delivered": len(rows),
            "complete": complete,
            "alert_positions": alert_positions,
            "alert_wait_mean_s": H.mean(alert_waits),
            "alert_wait_max_s": max(alert_waits) if alert_waits else 0.0,
            "routine_wait_mean_s": H.mean(routine_waits),
            "routine_wait_max_s": max(routine_waits) if routine_waits else 0.0,
            "duplicates_blocked": stats["duplicate_count"],
            "missing_left": stats["missing_count"],
            "gaps_filled": stats.get("gaps_filled", 0),
        }


def main():
    results = {m: run_mode(m) for m in ("fifo", "priority")}

    print()
    print(f"{'mode':<10}{'delivered':>10}{'alert wait mean':>17}{'alert wait max':>16}"
          f"{'routine wait mean':>19}{'alerts arrive at positions':>30}")
    for m, r in results.items():
        print(f"{m:<10}{r['delivered']:>10}{r['alert_wait_mean_s']:>16.2f}s{r['alert_wait_max_s']:>15.2f}s"
              f"{r['routine_wait_mean_s']:>18.2f}s{str(r['alert_positions']):>30}")
    print()

    fifo, prio = results["fifo"], results["priority"]
    total = ROUTINE_COUNT + ALERT_COUNT

    vs_routine = 100.0 * (1 - prio["alert_wait_mean_s"] / prio["routine_wait_mean_s"]) if prio["routine_wait_mean_s"] else 0.0
    vs_fifo = 100.0 * (1 - prio["alert_wait_mean_s"] / fifo["alert_wait_mean_s"]) if fifo["alert_wait_mean_s"] else 0.0
    print(f"Priority-mode alerts wait {vs_routine:.0f}% less than priority-mode routine messages")
    print(f"Priority-mode alerts wait {vs_fifo:.0f}% less than the same alerts under FIFO replay")
    print()

    checks = [
        ("priority: all alerts within the first 50 arrivals",
         len(prio["alert_positions"]) == ALERT_COUNT and max(prio["alert_positions"]) < 50),
        ("priority: alerts wait >= 60% less than routine (Objective 3)", vs_routine >= 60.0),
        ("priority: alerts wait >= 60% less than under FIFO", vs_fifo >= 60.0),
        ("no data lost in either mode", all(r["delivered"] == total for r in results.values())),
        ("no phantom 'missing' entries left in either mode", all(r["missing_left"] == 0 for r in results.values())),
    ]
    ok = True
    for name, passed in checks:
        print(f"  [{'PASS' if passed else 'FAIL'}] {name}")
        ok &= passed

    H.write_csv("priority_replay.csv", [
        {k: (str(v).replace(",", ";") if isinstance(v, list) else (round(v, 3) if isinstance(v, float) else v))
         for k, v in r.items()} for r in results.values()
    ])
    print()
    print("RESULT:", "PASS" if ok else "FAIL", "(details saved to results/priority_replay.csv)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
