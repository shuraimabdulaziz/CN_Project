"""Scenario 1 from the evaluation plan: QoS comparison under packet loss.

For packet loss of 0%, 10% and 20% (each with 100 ms of added delay) the real
gateway publishes at MQTT QoS 0, 1 and 2 and the server subscribes at the same
QoS, so the QoS under test is the QoS actually used end to end.

Per run: 4 sensors x 1 reading/s for SEND_SEC seconds with the bad link
active, then SETTLE_SEC more seconds with the bad link still active, then the
numbers are taken. After that the link is healed and we wait (up to HEAL_SEC)
to see how many of the missing readings eventually arrive.

Measured: delivery success % (within the test window, and after healing),
duplicates the server had to drop, and average latency (created -> received).

Notes on what to expect and why:
  * QoS 0 has no retries, so lost packets are lost for good.
  * QoS 1 and 2 recover, but not instantly: this gateway only retries after it
    notices a broken connection (keep-alive timeout), so recovery arrives in
    bursts and shows up as higher latency.
  * The loss is random, so numbers vary a little from run to run; use
    --trials 3 (or more) and compare averages.

    python -m tests.test_qos_comparison
    python -m tests.test_qos_comparison --loss 20 --qos 1 --qos 2
    python -m tests.test_qos_comparison --trials 3 --send 30
"""

import argparse
import sys
import time

from tests import harness as H
from common.messages import encode

DELAY_MS = 100
SEND_SEC = 30
SETTLE_SEC = 30
HEAL_SEC = 40


def run_once(qos, loss, trial, send_sec, settle_sec, heal_sec):
    label = f"qos{qos}_loss{loss}_t{trial}"
    with H.Stack(label, publish_qos=qos, subscribe_qos=qos) as stack:
        stack.control("delay", DELAY_MS)
        stack.control("loss", loss)
        sock = stack.open_gateway_socket()
        gen = H.TrafficGen(lambda m: sock.sendall(encode(m)), rate_hz=1.0)
        gen.start()
        print(f"[{label}] sending for {send_sec}s with {loss}% loss + {DELAY_MS}ms delay...")
        time.sleep(send_sec)
        gen.stop()
        sent = dict(gen.sent)
        print(f"[{label}] {len(sent)} readings sent; settling {settle_sec}s with the bad link still on...")
        stack.wait_delivered(len(sent), timeout=settle_sec)  # returns early if everything arrived
        time.sleep(1.0)

        rows = stack.rows()
        summary = H.delivery_summary(sent, rows)
        got = summary["received_at"]
        latencies = [(got[k] - sent[k]) for k in sent if k in got]
        dups_in_window = stack.stats()["duplicate_count"]

        print(f"[{label}] healing the link, waiting up to {heal_sec}s for stragglers...")
        stack.control("loss", 0)
        stack.control("delay", 0)
        stack.wait_delivered(len(sent), timeout=heal_sec)
        time.sleep(1.0)
        final = H.delivery_summary(sent, stack.rows())
        final_stats = stack.stats()
        sock.close()

        return {
            "qos": qos,
            "loss_pct": loss,
            "trial": trial,
            "sent": summary["sent"],
            "delivered_in_window": summary["delivered"],
            "success_in_window_pct": round(summary["delivery_pct"], 1),
            "duplicates_in_window": dups_in_window,
            "avg_latency_ms": round(H.mean(latencies)),
            "delivered_after_heal": final["delivered"],
            "success_after_heal_pct": round(final["delivery_pct"], 1),
            "duplicates_total": final_stats["duplicate_count"],
            "missing_left": final_stats["missing_count"],
        }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--qos", type=int, action="append", choices=[0, 1, 2], help="repeatable; default 0 1 2")
    parser.add_argument("--loss", type=int, action="append", help="packet loss %%, repeatable; default 0, 10 and 20")
    parser.add_argument("--trials", type=int, default=1)
    parser.add_argument("--send", type=int, default=SEND_SEC, help="seconds of traffic per run")
    parser.add_argument("--settle", type=int, default=SETTLE_SEC)
    parser.add_argument("--heal", type=int, default=HEAL_SEC)
    args = parser.parse_args()
    qos_levels = args.qos or [0, 1, 2]
    losses = args.loss or [0, 10, 20]

    results = []
    for loss in losses:
        for qos in qos_levels:
            for trial in range(1, args.trials + 1):
                results.append(run_once(qos, loss, trial, args.send, args.settle, args.heal))

    print()
    print(f"{'loss':<6}{'QoS':<5}{'trial':<6}{'sent':>6}{'in window':>11}{'success':>9}{'dups':>6}"
          f"{'latency':>10}{'after heal':>12}{'success':>9}")
    for r in results:
        print(f"{str(r['loss_pct']) + '%':<6}{r['qos']:<5}{r['trial']:<6}{r['sent']:>6}"
              f"{r['delivered_in_window']:>11}{r['success_in_window_pct']:>8}%{r['duplicates_in_window']:>6}"
              f"{str(r['avg_latency_ms']) + 'ms':>10}{r['delivered_after_heal']:>12}{r['success_after_heal_pct']:>8}%")
    print()

    # Sanity checks on the *shape* of the result. Random loss makes exact
    # numbers vary, so these only assert what must hold for the system to
    # be behaving sensibly.
    ok = True

    def avg(key, qos, loss):
        vals = [r[key] for r in results if r["qos"] == qos and r["loss_pct"] == loss]
        return sum(vals) / len(vals) if vals else None

    for loss in losses:
        if 0 in qos_levels and loss == 0:
            a = avg("success_after_heal_pct", 0, loss)
            passed = a == 100.0
            print(f"  [{'PASS' if passed else 'FAIL'}] 0% loss: QoS 0 delivers everything on a clean link ({a}%)")
            ok &= passed
        elif 0 in qos_levels:
            a = avg("success_after_heal_pct", 0, loss)
            passed = a is not None and a < 100.0
            print(f"  [{'PASS' if passed else 'FAIL'}] {loss}% loss: QoS 0 loses messages permanently (after heal: {a}%)")
            ok &= passed
        for q in (1, 2):
            if q in qos_levels:
                a = avg("success_after_heal_pct", q, loss)
                passed = a is not None and a == 100.0
                print(f"  [{'PASS' if passed else 'FAIL'}] {loss}% loss: QoS {q} eventually delivers everything (after heal: {a}%)")
                ok &= passed
        if 0 in qos_levels and 1 in qos_levels:
            a0, a1 = avg("success_in_window_pct", 0, loss), avg("success_in_window_pct", 1, loss)
            passed = a0 is not None and a1 is not None and a1 >= a0
            print(f"  [{'PASS' if passed else 'FAIL'}] {loss}% loss: QoS 1 delivers at least as many as QoS 0 in the window ({a1}% vs {a0}%)")
            ok &= passed

    H.write_csv("qos_comparison.csv", results)
    print()
    print("RESULT:", "PASS" if ok else "FAIL", "(details saved to results/qos_comparison.csv)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
