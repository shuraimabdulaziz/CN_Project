"""Baseline from the evaluation plan: 4 sensors on a clean link.

Runs the plain QoS 0 sender with no buffering next to the real gateway, so
the cost of store-and-forward on a healthy network is visible too. Every tenth
gas reading is sent as an alert to measure alert latency.

    python -m tests.test_baseline
"""

import argparse
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from tests import harness as H
from common.config import MSG_TYPE_ALERT, PRIORITY_ALERT
from common.messages import encode

ALERT_SENSOR = "sensor_gas_01"
ALERT_EVERY = 10


def run_once(design, duration):
    buffered = design == "with_buffering"
    with H.Stack(f"base_{design}", publish_qos=1, gateway=buffered) as stack:
        if buffered:
            sock = stack.open_gateway_socket()
            deliver = lambda msg: sock.sendall(encode(msg))  # noqa: E731
        else:
            forwarder = H.NaiveForwarder(stack.shim_port).start()
            deliver = forwarder.send

        def sink(msg):
            if msg["sensor_id"] == ALERT_SENSOR and msg["seq_num"] % ALERT_EVERY == 0:
                msg.update(msg_type=MSG_TYPE_ALERT, priority=PRIORITY_ALERT, value=160.0)
            deliver(msg)

        gen = H.TrafficGen(sink)
        gen.start()
        time.sleep(duration)
        gen.stop()
        stack.wait_delivered(len(gen.sent), timeout=10)
        time.sleep(1)

        rows = stack.rows()
        summary = H.delivery_summary(gen.sent, rows)
        latency = [received - created for _, _, _, created, received in rows]
        alert_latency = [received - created for _, _, kind, created, received in rows if kind == MSG_TYPE_ALERT]
        result = {
            "design": design,
            "sent": summary["sent"],
            "delivered": summary["delivered"],
            "delivery_pct": round(summary["delivery_pct"], 1),
            "duplicates": stack.stats()["duplicate_count"],
            "alerts": len(alert_latency),
            "avg_latency_ms": round(H.mean(latency), 1),
            "avg_alert_latency_ms": round(H.mean(alert_latency), 1),
            "max_alert_latency_ms": max(alert_latency, default=0),
        }
        if buffered:
            sock.close()
        else:
            forwarder.stop()
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int, default=60, help="seconds of traffic")
    args = parser.parse_args()

    designs = ["without_buffering", "with_buffering"]
    with ThreadPoolExecutor(len(designs)) as pool:
        results = list(pool.map(lambda design: run_once(design, args.duration), designs))

    ok = True
    for r in results:
        print(f"{r['design']:<18} {r['delivered']}/{r['sent']} delivered, {r['duplicates']} duplicates, "
              f"latency {r['avg_latency_ms']} ms, alert latency {r['avg_alert_latency_ms']} ms")
        ok &= r["delivery_pct"] == 100.0 and r["duplicates"] == 0

    H.write_csv("baseline.csv", results)
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
