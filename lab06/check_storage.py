"""Reopen the saved catalog and check both actual Iceberg snapshots in S3."""

import argparse
import json

from pipeline import ROOT, catalog_for, save
from verify import assert_number, load_gold


def main():
    args = argparse.Namespace(
        warehouse="s3://vkedu-lab06/warehouse",
        endpoint="http://host.docker.internal:19000",
    )
    catalog = catalog_for(args)
    gold = catalog.load_table("gold.skill_salaries")
    silver = catalog.load_table("silver.php_vacancies")
    partitions = silver.inspect.partitions().to_pylist()
    checks = []
    for label, snapshot, filename in (
        ("hw3", gold.snapshot_by_name("hw3"), "gold30.csv"),
        ("current", gold.current_snapshot(), "gold10.csv"),
    ):
        expected = load_gold(ROOT / "results" / filename)
        rows = gold.scan(snapshot_id=snapshot.snapshot_id).to_arrow().to_pylist()
        assert len(rows) == len(expected)
        for row in rows:
            key = (len(row["skills"]), *row["skills"])
            previous = expected[key]
            for name in (
                "vacancies",
                "salary_count",
                "salary_median",
                "hw3_salary_count",
                "hw3_salary_median",
                "min_salary_count",
            ):
                left = previous[name]
                value = None if left in (None, "", "null") else float(left)
                assert_number(row[name], value, f"{label}: {key}: {name}")
        checks.append(
            {
                "version": label,
                "snapshot_id": snapshot.snapshot_id,
                "rows": len(rows),
                "all_exported_metrics_match": True,
            }
        )
    save(
        "evidence/storage-verification.json",
        {
            "fresh_process_catalog_read": True,
            "silver_partitions": len(partitions),
            "silver_rows": sum(p["record_count"] for p in partitions),
            "versions": checks,
        },
    )


if __name__ == "__main__":
    main()
