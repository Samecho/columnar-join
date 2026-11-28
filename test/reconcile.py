import csv
import io
import json
import random
import subprocess
import sys
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

BUDGET = 24 * 1024


def input_files(path, skew):
    rng = random.Random(991)
    num_dim, num_fact = 30_000, 120_000
    dim_keys = [None if i % 41 == 0 else 7 if skew and i < 3500 else rng.randrange(13_000) for i in range(num_dim)]
    fact_keys = [None if i % 43 == 0 else 7 if skew and i < 5000 else rng.randrange(16_000) for i in range(num_fact)]
    groups = [None if i % 13 == 0 else i % 128 for i in range(num_dim)]
    amounts = [None if i % 17 == 0 else rng.randrange(-250, 5200) for i in range(num_fact)]
    accepted = [None if i % 19 == 0 else i % 7 != 0 for i in range(num_fact)]

    dim = path / "dimension.parquet"
    fact = path / "fact.parquet"
    pq.write_table(pa.table({"key": dim_keys, "grp": groups}), dim, row_group_size=9000)
    pq.write_table(pa.table({"key": fact_keys, "amount": amounts, "accepted": accepted}), fact, row_group_size=11000)
    return dim, fact


def reconcile(dim, fact):
    with duckdb.connect() as connection:
        result = connection.execute("""
            SELECT d.grp, count(*), count(f.amount), sum(f.amount)
            FROM read_parquet(?) f
            JOIN read_parquet(?) d ON d.key = f.key
            WHERE f.accepted
            GROUP BY d.grp
        """, [str(fact), str(dim)]).fetchall()
    return {row[0]: tuple(row[1:]) for row in result}


def verify(binary, mode, dim, fact, expected):
    args = [binary, mode, str(dim), str(fact)]
    if mode == "spill":
        args.append(str(BUDGET))
    process = subprocess.run(args, capture_output=True, text=True, check=True)
    rows = csv.DictReader(io.StringIO(process.stdout))
    actual = {}
    for row in rows:
        group = int(row["grp"]) if row["grp"] else None
        amount = int(row["sum_amount"]) if row["sum_amount"] else None
        actual[group] = (int(row["count_all"]), int(row["count_amount"]), amount)
    assert actual == expected, (mode, actual.keys() ^ expected.keys())
    stats = json.loads(process.stderr)
    if mode == "spill":
        assert stats["index_bytes"] <= BUDGET
        assert stats["spill_bytes"] > 0
    return stats


def main():
    binary, destination = sys.argv[1], Path(sys.argv[2])
    destination.mkdir(exist_ok=True)
    report = {"spill_budget_bytes": BUDGET, "cases": {}}
    for case in ("even", "skew"):
        directory = destination / case
        directory.mkdir(exist_ok=True)
        dim, fact = input_files(directory, skew=case == "skew")
        expected = reconcile(dim, fact)
        results = {mode: [] for mode in ("row", "batch", "spill")}
        for i in range(3):
            for mode in results if i % 2 == 0 else reversed(results):
                results[mode].append(verify(binary, mode, dim, fact, expected))
        report["cases"][case] = {
            "groups": len(expected),
            "join_rows": sum(group[0] for group in expected.values()),
            "modes": results,
        }
    (destination / "results.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
