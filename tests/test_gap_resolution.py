"""Unit test for the false-missing-gap fix in server/storage.py.

No network, no broker: it feeds messages straight into ServerStorage in a
chosen order and checks what ends up in missing_gaps.

    python -m tests.test_gap_resolution
"""

import os
import shutil
import sys
import tempfile

sys.path.insert(0, ".")

from common.messages import make_reading  # noqa: E402
from server.storage import ServerStorage  # noqa: E402

SENSOR = "sensor_temp_01"


def reading(seq, alert=False):
    return make_reading(SENSOR, seq, "temperature_c", 99.0 if alert else 25.0, alert)


def fresh_storage():
    folder = tempfile.mkdtemp(prefix="iot_gaptest_")
    return ServerStorage(db_path=os.path.join(folder, "server.db")), folder


def gap_seqs(storage):
    return sorted(g["seq_num"] for g in storage.missing_gaps(limit=100000))


def check(name, condition, detail=""):
    print(f"  [{'PASS' if condition else 'FAIL'}] {name} {detail}".rstrip())
    return condition


def main():
    ok = True

    print("Case 1: alerts jump ahead of a routine backlog, then the backlog arrives")
    storage, folder = fresh_storage()
    try:
        now = 1_000_000
        for seq in range(241, 246):                 # alerts 241-245 arrive first
            storage.ingest(reading(seq, alert=True), now)
        ok &= check("240 numbers flagged missing while the backlog is outstanding",
                    len(gap_seqs(storage)) == 240, f"(got {len(gap_seqs(storage))})")
        for seq in range(1, 241):                   # routine backlog arrives late
            storage.ingest(reading(seq), now + 10)
        ok &= check("every flagged number cleared once it arrives", gap_seqs(storage) == [],
                    f"(still missing: {gap_seqs(storage)[:5]}...)")
        ok &= check("gaps_filled counts the 240 late arrivals", storage.stats()["gaps_filled"] == 240,
                    f"(got {storage.stats()['gaps_filled']})")
        ok &= check("all 245 readings stored", storage.stats()["total_received"] == 245)
    finally:
        storage.close()
        shutil.rmtree(folder, ignore_errors=True)

    print("Case 2: a number that is genuinely lost must STAY flagged")
    storage, folder = fresh_storage()
    try:
        for seq in (1, 2, 4, 5):                    # 3 never arrives
            storage.ingest(reading(seq), 2_000_000)
        ok &= check("seq 3 is reported missing", gap_seqs(storage) == [3], f"(got {gap_seqs(storage)})")
        ok &= check("nothing was 'filled'", storage.stats()["gaps_filled"] == 0)
    finally:
        storage.close()
        shutil.rmtree(folder, ignore_errors=True)

    print("Case 3: a duplicate of a late arrival is dropped and does not disturb the counts")
    storage, folder = fresh_storage()
    try:
        storage.ingest(reading(1), 3_000_000)
        storage.ingest(reading(4), 3_000_000)       # 2 and 3 flagged
        storage.ingest(reading(2), 3_000_001)       # fills 2
        dup = storage.ingest(reading(2), 3_000_002)  # QoS 1 retry of the same message
        ok &= check("duplicate rejected", dup["status"] == "duplicate")
        ok &= check("only seq 3 is still missing", gap_seqs(storage) == [3], f"(got {gap_seqs(storage)})")
        ok &= check("duplicate counted once", storage.stats()["duplicate_count"] == 1)
        ok &= check("gaps_filled is 1, not 2", storage.stats()["gaps_filled"] == 1,
                    f"(got {storage.stats()['gaps_filled']})")
    finally:
        storage.close()
        shutil.rmtree(folder, ignore_errors=True)

    print("Case 4: a late arrival that was never flagged is simply accepted")
    storage, folder = fresh_storage()
    try:
        storage.ingest(reading(1), 4_000_000)        # sets expected=2
        res = storage.ingest(reading(0), 4_000_001)  # below expected, never flagged
        ok &= check("unflagged late arrival accepted", res["status"] == "accepted")
        ok &= check("unflagged late arrival reports filled_gap=False", res["filled_gap"] is False)
        ok &= check("gaps_filled remains 0", storage.stats()["gaps_filled"] == 0)
        ok &= check("no gaps left", gap_seqs(storage) == [])
    finally:
        storage.close()
        shutil.rmtree(folder, ignore_errors=True)

    print("Case 5: starting mid-stream flags 1..4, and each late arrival reports filled_gap=True")
    storage, folder = fresh_storage()
    try:
        storage.ingest(reading(5), 5_000_000)        # flags 1-4
        results = [storage.ingest(reading(seq), 5_000_001) for seq in (1, 2, 3, 4)]
        ok &= check("all four late arrivals reported filled_gap=True", all(r["filled_gap"] for r in results))
        ok &= check("no gaps left", gap_seqs(storage) == [])
    finally:
        storage.close()
        shutil.rmtree(folder, ignore_errors=True)

    print()
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
