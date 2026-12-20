"""Scenario 2 from the evaluation plan: Gateway Disconnection Recovery.

Cuts the Gateway<->Broker link for 30 s and for 60 s while four "sensors" keep
producing one reading per second each, and compares two designs:

  without_buffering  a naive gateway: publishes straight to the broker at
                     QoS 0 and drops a reading if the link is down right now;
  with_buffering     the real gateway: SQLite store-and-forward + replay +
                     server-side deduplication.

Timeline for each run:  10 s normal -> outage -> 10 s normal -> stop sensors
-> wait for the backlog to drain.

Measured: delivery success %, readings lost, 'missing' entries left on the
server after recovery, duplicates blocked, and recovery time (from the restore
command until every reading created before it has reached the server).

Pass criteria for with_buffering (Objectives 1 and 2 and the report's
correctness check): 100% delivered, 0 missing entries left, 0 duplicate rows
stored.

    python -m tests.test_disconnect_recovery                  # 30 s and 60 s
    python -m tests.test_disconnect_recovery --duration 30    # just one
"""

import argparse
import sys
import time

from tests import harness as H
from common.messages import encode

PRE_SEC = 10
POST_SEC = 10
RATE_HZ = 1.0  # one reading per sensor per second, as in the report


def run_once(outage_sec, design):
    buffered = design == "with_buffering"
    label = f"disc{outage_sec}_{'buf' if buffered else 'raw'}"
    stack = H.Stack(label, publish_qos=1, gateway=buffered)
    forwarder = None
    sock = None
    gen = None
    try:
        stack.start()
        if buffered:
            sock = stack.open_gateway_socket()
            sink = lambda m: sock.sendall(encode(m))  # noqa: E731
        else:
            forwarder = H.NaiveForwarder(stack.shim_port).start()
            sink = forwarder.send

        gen = H.TrafficGen(sink, rate_hz=RATE_HZ)
        start_ms = int(time.time() * 1000)
        gen.start()
        print(f"[{label}] {PRE_SEC}s normal traffic...")
        time.sleep(PRE_SEC)

        print(f"[{label}] SEVER for {outage_sec}s")
        stack.control("sever")
        sever_ms = int(time.time() * 1000)
        time.sleep(outage_sec)
        stack.control("restore")
        restore_ms = int(time.time() * 1000)
        print(f"[{label}] RESTORED, {POST_SEC}s more traffic...")
        time.sleep(POST_SEC)

        gen.stop()
        total_sent = len(gen.sent)
        drain = (90 if buffered else 5)
        print(f"[{label}] sensors stopped ({total_sent} readings sent), waiting up to {drain}s for delivery...")
        stack.wait_delivered(total_sent, timeout=drain)
        time.sleep(1.5)  # let late duplicates land so they are counted

        rows = stack.rows()
        stats = stack.stats()
        summary = H.delivery_summary(gen.sent, rows)
        got = summary["received_at"]

        # Arrival time of every reading, for the "message rate over time" graph.
        H.write_csv(f"disconnect_timeline_{outage_sec}s_{design}.csv", [
            {"received_s": round((recv - start_ms) / 1000.0, 3),
             "sever_s": round((sever_ms - start_ms) / 1000.0, 3),
             "restore_s": round((restore_ms - start_ms) / 1000.0, 3)}
            for recv in sorted(got.values())
        ])

        before_restore = [k for k, created in gen.sent.items() if created < restore_ms]
        if all(k in got for k in before_restore):
            recovery_s = max(0.0, (max(got[k] for k in before_restore) - restore_ms) / 1000.0)
        else:
            recovery_s = None  # some pre-restore readings never arrived

        return {
            "outage_s": outage_sec,
            "design": design,
            "sent": summary["sent"],
            "delivered": summary["delivered"],
            "delivery_pct": round(summary["delivery_pct"], 2),
            "lost": summary["lost"],
            "missing_left": stats["missing_count"],
            "gaps_filled": stats.get("gaps_filled", 0),
            "duplicates_blocked": stats["duplicate_count"],
            "duplicate_rows": stack.has_duplicate_rows(),
            "recovery_s": None if recovery_s is None else round(recovery_s, 1),
            "dropped_by_sender": getattr(forwarder, "dropped", 0),
        }
    finally:
        if gen is not None and gen.is_alive():
            try:
                gen.stop()
            except Exception:
                pass
        if sock is not None:
            sock.close()
        if forwarder is not None:
            forwarder.stop()
        stack.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int, action="append",
                        help="outage length in seconds; repeat for several (default: 30 and 60)")
    args = parser.parse_args()
    durations = args.duration or [30, 60]

    results = []
    for d in durations:
        for design in ("without_buffering", "with_buffering"):
            results.append(run_once(d, design))

    print()
    print(f"{'outage':<8}{'design':<20}{'sent':>6}{'delivered':>11}{'success':>9}{'lost':>6}"
          f"{'missing':>9}{'dups blocked':>14}{'recovery':>10}")
    for r in results:
        rec = "never" if r["recovery_s"] is None else f"{r['recovery_s']}s"
        print(f"{str(r['outage_s']) + 's':<8}{r['design']:<20}{r['sent']:>6}{r['delivered']:>11}"
              f"{r['delivery_pct']:>8}%{r['lost']:>6}{r['missing_left']:>9}{r['duplicates_blocked']:>14}{rec:>10}")
    print()

    ok = True
    for r in results:
        if r["design"] != "with_buffering":
            continue
        checks = [
            (f"{r['outage_s']}s outage: 100% of readings delivered", r["delivered"] == r["sent"]),
            (f"{r['outage_s']}s outage: 0 'missing' entries left", r["missing_left"] == 0),
            (f"{r['outage_s']}s outage: 0 duplicate rows stored", not r["duplicate_rows"]),
        ]
        for name, passed in checks:
            print(f"  [{'PASS' if passed else 'FAIL'}] {name}")
            ok &= passed

    H.write_csv("disconnect_recovery.csv", results)
    print()
    print("RESULT:", "PASS" if ok else "FAIL", "(details saved to results/disconnect_recovery.csv)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
