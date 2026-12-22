"""Draws the three graphs planned in the Submission 1 evaluation plan from the
CSVs the tests save in results/:

  1. qos_comparison.png     delivery rate and duplicates for QoS 0 / 1 / 2
  2. disconnect_rate_*.png  messages received per second before, during and
                            after a gateway disconnect
  3. alert_latency.png      alert vs routine wait, FIFO vs priority replay

Run the tests first, then:
    python -m tests.plot_results
"""

import csv
import glob
import os
from collections import Counter, defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS_DIR = os.path.join(ROOT, "results")


def read_csv(name):
    path = os.path.join(RESULTS_DIR, name)
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def save(fig, name):
    path = os.path.join(RESULTS_DIR, name)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print("wrote", path)


def plot_qos():
    rows = read_csv("qos_comparison.csv")
    if not rows:
        print("skip QoS graph: run python -m tests.test_qos_comparison first")
        return
    # Average over trials.
    groups = defaultdict(list)
    for r in rows:
        groups[(int(r["loss_pct"]), int(r["qos"]))].append(r)
    losses = sorted({k[0] for k in groups})
    qos_levels = sorted({k[1] for k in groups})

    def avg(loss, qos, key):
        vals = [float(r[key]) for r in groups.get((loss, qos), [])]
        return sum(vals) / len(vals) if vals else 0.0

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))
    width = 0.8 / len(qos_levels)
    for i, qos in enumerate(qos_levels):
        xs = [j + (i - (len(qos_levels) - 1) / 2) * width for j in range(len(losses))]
        ax1.bar(xs, [avg(l, qos, "success_in_window_pct") for l in losses], width, label=f"QoS {qos}")
        ax2.bar(xs, [avg(l, qos, "duplicates_total") for l in losses], width, label=f"QoS {qos}")
    for ax in (ax1, ax2):
        ax.set_xticks(range(len(losses)))
        ax.set_xticklabels([f"{l}% loss + 100 ms" for l in losses])
        ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.1), ncol=3)
    ax1.set_ylabel("Delivered during the test window (%)")
    ax1.set_ylim(0, 105)
    ax1.set_title("Delivery rate by QoS")
    ax2.set_ylabel("Duplicates caught by the server")
    ax2.set_title("Duplicates by QoS")
    save(fig, "qos_comparison.png")


def plot_disconnect_rate():
    paths = sorted(glob.glob(os.path.join(RESULTS_DIR, "disconnect_timeline_*.csv")))
    if not paths:
        print("skip disconnect graph: run python -m tests.test_disconnect_recovery first")
        return
    by_outage = defaultdict(dict)
    for path in paths:
        name = os.path.basename(path)[len("disconnect_timeline_"):-len(".csv")]
        outage, design = name.split("_", 1)
        by_outage[outage][design] = read_csv(os.path.basename(path))

    for outage, designs in by_outage.items():
        fig, ax = plt.subplots(figsize=(9, 4.5))
        sever = restore = None
        for design, rows in sorted(designs.items()):
            if not rows:
                continue
            sever, restore = float(rows[0]["sever_s"]), float(rows[0]["restore_s"])
            per_sec = Counter(int(float(r["received_s"])) for r in rows)
            end = max(per_sec) + 1
            xs = list(range(end))
            ax.plot(xs, [per_sec.get(x, 0) for x in xs], label=design.replace("_", " "), drawstyle="steps-post")
        if sever is not None:
            ax.axvspan(sever, restore, color="grey", alpha=0.2, label="link down")
        ax.set_xlabel("Time since start (s)")
        ax.set_ylabel("Readings received per second")
        ax.set_title(f"Server receive rate around a {outage} gateway disconnect")
        ax.legend()
        save(fig, f"disconnect_rate_{outage}.png")


def plot_alert_latency():
    rows = read_csv("priority_replay.csv")
    if not rows:
        print("skip alert graph: run python -m tests.test_priority_replay first")
        return
    modes = [r["mode"] for r in rows]
    alert = [float(r["alert_wait_mean_s"]) for r in rows]
    routine = [float(r["routine_wait_mean_s"]) for r in rows]
    fig, ax = plt.subplots(figsize=(7, 4.5))
    xs = range(len(modes))
    ax.bar([x - 0.2 for x in xs], alert, 0.4, label="urgent alerts")
    ax.bar([x + 0.2 for x in xs], routine, 0.4, label="routine readings")
    ax.set_xticks(list(xs))
    ax.set_xticklabels([f"{m.upper()} replay" for m in modes])
    ax.set_ylabel("Mean wait after reconnect (s)")
    ax.set_title("Alert latency: FIFO vs priority replay")
    ax.legend()
    save(fig, "alert_latency.png")


if __name__ == "__main__":
    plot_qos()
    plot_disconnect_rate()
    plot_alert_latency()
