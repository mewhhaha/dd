"""Reproduce the standalone six-round comparisons in the ScriptW update report."""

import csv
from math import comb, isfinite
from pathlib import Path
from statistics import median

BEFORE, AFTER = "7a07ae5", "3ecd899"
CASES = (
    ("update", "Hono cart", "start_ms"),
    ("update", "Durable counter", "p95_ms"),
    ("update", "Solid SSR", "p95_ms"),
    ("warm", "Hono cart", "start_ms"),
)


def paired_changes(rows, series, workload, metric):
    """Match by revision within each round, independent of CSV row order."""
    values = {}
    for row in rows:
        if (row["series"], row["server"], row["workload"]) != (series, "standalone", workload):
            continue
        key = int(row["round"]), row["dd"]
        if key in values:
            raise ValueError(f"{series} {workload}: duplicate observation {key}")
        value = float(row[metric])
        if not isfinite(value) or value <= 0:
            raise ValueError(f"{series} {workload}: invalid {metric} for {key}")
        values[key] = value

    rounds = range(1, 7)
    expected = {(i, rev) for i in rounds for rev in (BEFORE, AFTER)}
    if values.keys() != expected:
        raise ValueError(f"{series} {workload}: missing or unexpected keys {expected ^ values.keys()}")
    return [100 * (values[i, AFTER] / values[i, BEFORE] - 1) for i in rounds]


def sign_test(changes):
    """Exact two-sided binomial test, excluding ties."""
    up = sum(x > 0 for x in changes)
    down = sum(x < 0 for x in changes)
    n = up + down
    tail = sum(comb(n, i) for i in range(min(up, down) + 1))
    return min(1.0, 2 * tail / 2**n)


def main():
    with Path(__file__).with_name("scriptw-update.csv").open(newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for series, workload, metric in CASES:
        changes = paired_changes(rows, series, workload, metric)
        slower = sum(x > 0 for x in changes)
        print(f"{series} {workload} {metric}: median {median(changes):+.2f}%, "
              f"range [{min(changes):+.2f}%, {max(changes):+.2f}%], "
              f"slower {slower}/{len(changes)}, p={sign_test(changes):.5f}")


if __name__ == "__main__":
    main()
