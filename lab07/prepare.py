"""Select the newest unique descriptions from the actual HW6 Silver table."""

import argparse
import hashlib
import json
import os
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import In
from pyiceberg.types import StringType


ROOT = Path(__file__).resolve().parent


def catalog_for(hw6, endpoint):
    return SqlCatalog(
        "vkedu",
        **{
            "uri": f"sqlite:///{hw6 / 'catalog/lakehouse.db'}",
            "warehouse": "s3://vkedu-lab06/warehouse",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": endpoint,
            "s3.access-key-id": os.environ["RUSTFS_ACCESS_KEY"],
            "s3.secret-access-key": os.environ["RUSTFS_SECRET_KEY"],
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false",
        },
    )


def digest(rows, fields):
    values = [
        {name: row[name] for name in fields}
        for row in sorted(rows, key=lambda row: row["vacancy_id"])
    ]
    data = json.dumps(values, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def prepare(args):
    catalog = catalog_for(args.hw6, args.endpoint)
    silver = catalog.load_table("silver.php_vacancies")
    before_snapshot = silver.current_snapshot().snapshot_id
    original = silver.scan().to_arrow()
    original_fields = [name for name in original.column_names if name != "description"]
    before_rows = original.to_pylist()
    ids = {int(row["vacancy_id"]) for row in before_rows}
    assert len(ids) == len(before_rows), "Silver contains duplicate vacancy IDs"
    before_digest = digest(before_rows, original_fields)

    # HW6 did not need descriptions for salary statistics. Restore this column
    # from its own Bronze table, preserving every existing Silver value.
    if "description" not in original.column_names:
        bronze = catalog.load_table("bronze.vacancies")
        raw = bronze.scan(
            selected_fields=("vacancy_id", "description"),
            row_filter=In("vacancy_id", {str(value) for value in ids}),
        ).to_arrow()
        descriptions = {}
        for row in raw.to_pylist():
            vacancy_id = int(row["vacancy_id"])
            previous = descriptions.get(vacancy_id)
            if previous is not None:
                assert previous == row["description"], "Conflicting Bronze descriptions"
            descriptions[vacancy_id] = row["description"]
        assert set(descriptions) == ids, "Some Silver vacancies are missing from Bronze"
        description_values = [descriptions[row["vacancy_id"]] for row in before_rows]
        assert all(isinstance(value, str) and value for value in description_values)
        with silver.update_schema() as update:
            update.add_column("description", StringType())
        enriched = original.append_column("description", pa.array(description_values, pa.string()))
        silver.overwrite(enriched)

    # Reopen the real table rather than selecting from an intermediate Python join.
    silver = catalog.load_table("silver.php_vacancies")
    rows = silver.scan().to_arrow().to_pylist()
    assert digest(rows, original_fields) == before_digest
    assert len(rows) == len(before_rows)
    assert all(row["published_date"] is not None for row in rows)
    ordered = sorted(rows, key=lambda row: (row["published_date"], row["vacancy_id"]), reverse=True)
    seen = set()
    unique = []
    duplicates = 0
    for row in ordered:
        description = row["description"]
        # Deduplication is exact, before HTML cleanup, case folding or inference.
        if description in seen:
            duplicates += 1
            continue
        seen.add(description)
        unique.append(row)
    assert len(unique) >= args.count
    selected = unique[:args.count]
    source = [
        {
            "vacancy_id": int(row["vacancy_id"]),
            "name": row["name"],
            "description": row["description"],
            "published_date": row["published_date"].isoformat(),
        }
        for row in selected
    ]
    assert len({row["description"] for row in source}) == args.count
    assert len({row["vacancy_id"] for row in source}) == args.count
    (ROOT / "results").mkdir(exist_ok=True)
    (ROOT / "evidence").mkdir(exist_ok=True)
    output = ROOT / "results/source.json"
    output.write_text(json.dumps(source, ensure_ascii=False, indent=2), encoding="utf-8")
    longest = sorted(source, key=lambda row: (len(row["description"]), row["vacancy_id"]), reverse=True)[:20]
    evidence = {
        "source_table": "silver.php_vacancies",
        "catalog": str(args.hw6 / "catalog/lakehouse.db"),
        "silver_snapshot_before": before_snapshot,
        "silver_snapshot_after": silver.current_snapshot().snapshot_id,
        "description_restored_from": "bronze.vacancies",
        "existing_silver_fields_preserved": True,
        "existing_silver_fields_sha256": before_digest,
        "silver_rows": len(rows),
        "unique_description_rows": len(unique),
        "exact_duplicate_descriptions_removed": duplicates,
        "ordering": "published_date DESC, vacancy_id DESC",
        "deduplication": "Exact original description, keep first after sorting",
        "selected_count": len(source),
        "selected_vacancy_ids": [row["vacancy_id"] for row in source],
        "newest_publication": source[0]["published_date"],
        "oldest_selected_publication": source[-1]["published_date"],
        "source_file_sha256": hashlib.sha256(output.read_bytes()).hexdigest(),
        "top20_longest": [
            {"vacancy_id": row["vacancy_id"], "description_chars": len(row["description"])}
            for row in longest
        ],
        "partition_spec": str(silver.spec()),
    }
    (ROOT / "evidence/preparation.json").write_text(
        json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps({key: value for key, value in evidence.items()
                      if key not in ("selected_vacancy_ids", "top20_longest")},
                     ensure_ascii=False, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--hw6", type=Path, default=Path("/hw6"))
    parser.add_argument("--endpoint", default=os.environ.get("S3_ENDPOINT", "http://host.docker.internal:19000"))
    parser.add_argument("--count", type=int, default=150)
    args = parser.parse_args()
    if args.count < 150:
        parser.error("The assignment requires at least 150 vacancies")
    prepare(args)


if __name__ == "__main__":
    main()
