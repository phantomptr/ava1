#!/usr/bin/env python3
"""Deal the ava1-ctest test files across CI shards by measured run time.

Usage: ctest-shard.py SHARD COUNT [tsan]  (SHARD is 1-based; tsan: the times under ThreadSanitizer)

Prints `--test <name>` argument pairs, one token per line, for cargo test.

Used by the ctest, sanitize and tsan jobs in .github/workflows/ci.yml. The files are dealt longest
first, each to the shard with the least time so far (the classic LPT schedule), so the shards come
out close to each other.

Every shard computes the same assignment from the same sorted file list, so the shards together
still run every file exactly once. A file missing from WEIGHTS (added after the table was
measured) still runs, under a default weight, with a notice in the job's log: add it to the table,
or a long one makes its shard the job everything waits for.
"""

import pathlib
import sys

# Seconds per test binary under `cargo test -- --test-threads=1` on ubuntu-24.04: (the mean of the
# plain and the ASan + UBSan runs, under ThreadSanitizer). Measured from CI runs 51681924188,
# 51685815190, 51699517517 and 51704179062 (2026-12-24).
WEIGHTS = {
    "admission": (1, 1), "aead": (2, 7), "apply": (16, 24), "apply_perf": (19, 39),
    "apply_timing": (0, 2), "audit_1019": (14, 16), "audit_1022": (14, 15),
    "audit_1036_c2c": (8, 16), "audit_1036_copy": (18, 36), "audit_1036_download": (1, 2), "audit_1036_recv": (47, 90),
    "audit_1036_runs": (16, 32), "audit_1036_send": (14, 28), "ordered_small_window": (15, 40), "drives": (0, 0), "b3": (10, 17),
    "conformance": (1, 5), "copy": (32, 95), "copy_leftovers": (32, 160), "damage": (98, 337), "data_hooks": (1, 2),
    "breaking_link": (26, 40), "download": (76, 210), "fd_limit": (0, 0), "fdlimit": (42, 149), "fix_round": (19, 23),
    "fix_round2": (2, 2), "frame_budget": (25, 95), "frame_pool": (0, 0), "governor": (53, 63),
    "journal": (0, 0), "lane_sockbuf": (0, 0), "lf_slots_wedge": (56, 229), "log_small": (8, 8),
    "log_small_engine": (2, 3), "log_small_fail": (30, 32), "log_small_settle": (4, 5),
    "log_small_upload": (1, 2), "manifest": (0, 0), "noise": (1, 4), "parked": (60, 216),
    "perf_upload": (0, 0), "prealloc_reopen": (3, 7), "ranges": (0, 0), "readback": (131, 490),
    "recv": (16, 22), "recv_cases": (30, 31), "resume_perf": (0, 0), "rpc_fail": (1, 1),
    "scaling": (20, 41), "send": (4, 7), "send_timing": (0, 0), "server": (44, 50),
    "session_end": (8, 14), "small_memory": (16, 21), "source_changed": (12, 26),
    "stall": (18, 18), "torn_sweep": (50, 52), "trust": (0, 0), "tune": (0, 0),
    "upload": (73, 194), "wire_upload": (27, 48),
}
DEFAULT_WEIGHT = (15, 40)
# Each file is also its own test binary to compile and link before anything runs, which the
# measured times above leave out; charge it so the shard with the many tiny files is not overfilled.
PER_FILE_COST = 2

TESTS_DIR = pathlib.Path(__file__).resolve().parents[2] / "crates" / "ava1-ctest" / "tests"


def main() -> int:
    if len(sys.argv) not in (3, 4) or sys.argv[3:] not in ([], ["tsan"]):
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 2
    shard, count = int(sys.argv[1]), int(sys.argv[2])
    kind = len(sys.argv) - 3
    if not 1 <= shard <= count:
        print(f"shard {shard} is outside 1..{count}", file=sys.stderr)
        return 2

    names = sorted(p.stem for p in TESTS_DIR.glob("*.rs"))
    if not names:
        print(f"no test files under {TESTS_DIR}", file=sys.stderr)
        return 1
    unweighted = [n for n in names if n not in WEIGHTS]
    if unweighted:
        print(f"::notice::ctest-shard: no measured time for {', '.join(unweighted)}; "
              f"assuming {DEFAULT_WEIGHT[kind]} s each", file=sys.stderr)

    loads = [0] * count
    assigned = [[] for _ in range(count)]
    # Longest first; ties by name so every shard computes the same deal.
    for name in sorted(names, key=lambda n: (-WEIGHTS.get(n, DEFAULT_WEIGHT)[kind], n)):
        i = min(range(count), key=lambda k: (loads[k], k))
        loads[i] += WEIGHTS.get(name, DEFAULT_WEIGHT)[kind] + PER_FILE_COST
        assigned[i].append(name)

    mine = sorted(assigned[shard - 1])
    if not mine:
        print(f"::error::shard {shard} got no test files", file=sys.stderr)
        return 1
    print(f"shard {shard} of {count}: {len(mine)} of {len(names)} test files, "
          f"~{loads[shard - 1]} s estimated (shards: {', '.join(f'{x} s' for x in loads)})",
          file=sys.stderr)
    for name in mine:
        print("--test")
        print(name)
    return 0


if __name__ == "__main__":
    sys.exit(main())
