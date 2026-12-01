import csv
import json
from common import BUCKET, ROOT, client


def load(method, k):
    with (ROOT / "results" / method / f"skills_{k}.csv").open(
        encoding="utf-8-sig", newline=""
    ) as f:
        r = csv.reader(f)
        next(r)
        return {tuple(row[:-1]): int(row[-1]) for row in r}


def main():
    verification = {}
    for k in (1, 2, 3):
        a, b = load("mapreduce", k), load("duckdb", k)
        differences = sum(a.get(key) != b.get(key) for key in a.keys() | b.keys())
        assert differences == 0, (k, differences)
        verification[str(k)] = {
            "unique": len(a),
            "occurrences": sum(a.values()),
            "differences": differences,
            "identical_files": (
                ROOT / "results/mapreduce" / f"skills_{k}.csv"
            ).read_bytes()
            == (ROOT / "results/duckdb" / f"skills_{k}.csv").read_bytes(),
        }
    fail = ROOT / "results/mapreduce-failure"
    if fail.exists():
        for k in (1, 2, 3):
            assert load("mapreduce", k) == load("mapreduce-failure", k)
        verification["mapper_failure"] = (
            "Exactly matches the normal MapReduce result for all three stack sizes"
        )
    if (ROOT / "results/duckdb-optimized").exists():
        for k in (1, 2, 3):
            assert load("mapreduce", k) == load("duckdb-optimized", k)
        verification["optimized"] = (
            "Exactly matches the normal MapReduce result for all three stack sizes"
        )
    (ROOT / "evidence/verification.json").write_text(
        json.dumps(verification, indent=2), encoding="utf-8"
    )
    s3 = client()
    for method in ["mapreduce", "duckdb"]:
        for k in (1, 2, 3):
            data = (ROOT / "results" / method / f"skills_{k}.csv").read_bytes()
            key = f"php/results/{method}/skills_{k}.csv"
            s3.put_object(
                Bucket=BUCKET, Key=key, Body=data, ContentType="text/csv; charset=utf-8"
            )
    print(json.dumps(verification, ensure_ascii=False, indent=2), flush=True)
    objects = []
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix="php/"
    ):
        objects.extend(
            {"key": v["Key"], "bytes": v["Size"]} for v in page.get("Contents", [])
        )
    (ROOT / "evidence/s3-objects.json").write_text(
        json.dumps(objects, indent=2), encoding="utf-8"
    )
    print("Saved six verified result tables to s3://hh-lake/php/results/", flush=True)


if __name__ == "__main__":
    main()
