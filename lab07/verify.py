"""Independently verify selection, persisted answers, timings and Kafka recovery."""

import argparse
import csv
import datetime as dt
import hashlib
import json
import math
import os
from collections import Counter
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from pyiceberg.catalog.sql import SqlCatalog


ROOT = Path(__file__).resolve().parent
ANSWER_COLUMNS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]
GRADES = {"junior", "middle", "senior", "lead"}
FORMATS = {"офис", "гибрид", "удалённо", "не указано"}


def load(name):
    return json.loads((ROOT / name).read_text(encoding="utf-8-sig"))


def json_lines(name):
    return [json.loads(line) for line in (ROOT / name).read_text(encoding="utf-8").splitlines()
            if line.strip()]


def timestamp(value):
    return dt.datetime.fromisoformat(value).timestamp()


def catalog_for(path, endpoint):
    return SqlCatalog("vkedu", **{
        "uri": f"sqlite:///{path}",
        "warehouse": "s3://vkedu-lab06/warehouse",
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "s3.endpoint": endpoint,
        "s3.access-key-id": os.environ["RUSTFS_ACCESS_KEY"],
        "s3.secret-access-key": os.environ["RUSTFS_SECRET_KEY"],
        "s3.region": "us-east-1",
        "s3.force-virtual-addressing": "false",
    })


def verify_selection(catalog, source):
    silver = catalog.load_table("silver.php_vacancies")
    rows = silver.scan().to_arrow().to_pylist()
    ordered = sorted(rows, key=lambda row: (row["published_date"], row["vacancy_id"]), reverse=True)
    unique = []
    descriptions = set()
    for row in ordered:
        if row["description"] not in descriptions:
            descriptions.add(row["description"])
            unique.append(row)
    expected = [
        {"vacancy_id": int(row["vacancy_id"]), "name": row["name"],
         "description": row["description"], "published_date": row["published_date"].isoformat()}
        for row in unique[:len(source)]
    ]
    assert len(source) >= 150
    assert source == expected, "Prepared source differs from the newest exact-deduplicated Silver rows"
    assert len({row["vacancy_id"] for row in source}) == len(source)
    assert len({row["description"] for row in source}) == len(source)

    preparation = load("evidence/preparation.json")
    fields = [name for name in rows[0] if name != "description"]
    old = silver.scan(snapshot_id=preparation["silver_snapshot_before"], selected_fields=tuple(fields)).to_arrow().to_pylist()
    old_by_id = {row["vacancy_id"]: row for row in old}
    current_by_id = {row["vacancy_id"]: {name: row[name] for name in fields} for row in rows}
    assert old_by_id == current_by_id, "Existing Silver values changed while restoring descriptions"
    digest_rows = [current_by_id[key] for key in sorted(current_by_id)]
    digest = hashlib.sha256(json.dumps(digest_rows, ensure_ascii=False, sort_keys=True, default=str).encode()).hexdigest()
    assert digest == preparation["existing_silver_fields_sha256"]
    return {"source_count": len(source), "silver_rows": len(rows),
            "source_order_and_dedup_valid": True, "silver_existing_fields_preserved": True}


def verify_answers(catalog, source):
    table = catalog.load_table("streaming.answers")
    data = table.scan().to_arrow()
    assert data.column_names == ANSWER_COLUMNS, "Iceberg columns do not match answer messages"
    rows = data.to_pylist()
    counts = Counter(row["vacancy_id"] for row in rows)
    expected = {row["vacancy_id"] for row in source}
    missing = sorted(expected - set(counts))
    extra = sorted(set(counts) - expected)
    duplicates = sorted(key for key, count in counts.items() if count > 1)
    assert not missing and not extra and not duplicates
    assert len(rows) == len(source)
    schema = Draft202012Validator(load("schemas/answers.json"), format_checker=FormatChecker())
    for row in rows:
        schema.validate(row)
        assert row["grade"] in GRADES and row["work_format"] in FORMATS
        assert row["model"] == "qwen2.5-coder:7b"
    with (ROOT / "results/answers.csv").open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == ANSWER_COLUMNS
        exported = list(reader)
    for row in exported:
        row["vacancy_id"] = int(row["vacancy_id"])
    sort_key = lambda row: row["vacancy_id"]
    assert sorted(exported, key=sort_key) == sorted(rows, key=sort_key)
    assert sorted(load("results/answers.json"), key=sort_key) == sorted(rows, key=sort_key)
    return {"iceberg_rows": len(rows), "unique_ids": len(counts), "missing_ids": missing,
            "unexpected_ids": extra, "duplicate_ids": duplicates, "export_columns": ANSWER_COLUMNS,
            "export_matches_iceberg": True, "enum_values_valid": True, "model_name_valid": True,
            "grade_counts": dict(Counter(row["grade"] for row in rows)),
            "format_counts": dict(Counter(row["work_format"] for row in rows)),
            "answer_snapshot_id": table.current_snapshot().snapshot_id}


def verify_benchmark(source, decision):
    benchmark = load("evidence/model-benchmark.json")
    longest = sorted(source, key=lambda row: (-len(row["description"]), -row["vacancy_id"]))[:20]
    assert len(benchmark["results"]) == benchmark["sample_size"] == 20
    assert [row["vacancy_id"] for row in benchmark["results"]] == [row["vacancy_id"] for row in longest]
    size, overlap = benchmark["chunk_chars"], benchmark["chunk_overlap"]
    assert 0 <= overlap < size
    full_seconds = chunk_seconds = 0
    changed = 0
    for vacancy, record in zip(longest, benchmark["results"]):
        text = vacancy["description"]
        expected_lengths = []
        start = 0
        while start < len(text):
            end = min(start + size, len(text))
            expected_lengths.append(end - start)
            if end == len(text):
                break
            start = end - overlap
        assert record["description_chars"] == record["full_timing"]["description_chars"] == len(text)
        assert record["chunk_count"] == len(expected_lengths) >= 2
        assert [part["timing"]["description_chars"] for part in record["chunk_results"]] == expected_lengths
        assert record["full_timing"]["prompt_eval_count"] < benchmark["context_tokens"]
        assert record["full_format"] in FORMATS and record["chunked_format"] in FORMATS
        assert record["changed"] == (record["full_format"] != record["chunked_format"])
        changed += record["changed"]
        full_seconds += record["full_timing"]["seconds"]
        chunk_seconds += record["chunked_seconds"]
    assert benchmark["changed_answers"] == changed
    assert math.isclose(benchmark["full_seconds"], full_seconds)
    assert math.isclose(benchmark["chunked_seconds"], chunk_seconds)
    assert math.isclose(benchmark["time_factor"], chunk_seconds / full_seconds)
    first_started = next(row for row in decision if row["event"] == "started")
    assert timestamp(benchmark["finished_at"]) < timestamp(first_started["at"])
    policy = load("evidence/model-policy.json")
    assert policy["chunked"] is False
    assert all(row["chunked"] == "false" for row in decision if row["event"] == "started")
    return {"benchmark_selection_valid": True, "benchmark_completed_before_stream": True,
            "benchmark_changed_answers": changed, "benchmark_time_factor": benchmark["time_factor"]}


def verify_runtime(source, decision):
    producer = json_lines("evidence/producer.jsonl")
    delivered = [row for row in producer if row["event"] == "delivered"]
    assert [row["vacancy_id"] for row in delivered] == [row["vacancy_id"] for row in source]
    assert [row["offset"] for row in delivered] == list(range(len(source)))
    committed = [row for row in decision if row["event"] == "committed"]
    assert [row["input_offset"] for row in committed] == list(range(len(source)))
    assert [row["vacancy_id"] for row in committed] == [row["vacancy_id"] for row in source]
    for row in committed:
        assert row["committed_offset"] == row["input_offset"] + 1
        assert row["lag"] == max(0, row["topic_high_watermark"] - row["committed_offset"])

    restart = load("evidence/restart.json")
    assert restart["signal"] == "SIGKILL"
    pause = restart["restarted_epoch"] - restart["stopped_epoch"]
    assert pause >= 120
    assert 0 < restart["committed_before_stop"] < len(source)
    previous_offset = restart["after_stop"]["groups"][0]["partitions"][0]["current_offset"]
    after = [row for row in decision if timestamp(row["at"]) >= restart["restarted_epoch"]]
    first_received = next(row for row in after if row["event"] == "received")
    assert first_received["offset"] == previous_offset
    assert restart["resume_matches_committed_offset"] is True
    first_assigned = next(row for row in after if row["event"] == "assigned")
    assert first_assigned["partitions"][0]["committed_offset"] == previous_offset
    final = load("evidence/groups-final.json")
    for group in final["groups"]:
        assert group["lag"] == sum(p["log_end_offset"] - p["current_offset"] for p in group["partitions"]) == 0

    metrics = load("evidence/metrics.json")
    received = [row for row in decision if row["event"] == "received"]
    wall = timestamp(committed[-1]["at"]) - timestamp(received[0]["at"])
    active = wall - restart["pause_seconds"]
    assert metrics["processed"] == len(source)
    assert abs(metrics["elapsed_wall_seconds"] - wall) < 0.002
    assert abs(metrics["active_wall_seconds"] - active) < 0.002
    assert abs(metrics["vacancies_per_minute_active"] - len(source) / active * 60) < 0.002
    samples = json_lines("evidence/lag.jsonl")
    for sample in samples:
        for group in sample["groups"]:
            assert group["lag"] == sum(p["lag"] for p in group["partitions"])
            assert all(p["lag"] == max(0, p["log_end_offset"] - p["current_offset"]) for p in group["partitions"])
    assert metrics["max_decision_lag"] == max(row["groups"][0]["lag"] for row in samples)
    return {"restart_resume_valid": True, "restart_pause_seconds": round(pause, 3),
            "producer_delivered": len(delivered), "committed_records": len(committed),
            "resumed_input_offset": previous_offset,
            "final_decision_lag": final["groups"][0]["lag"], "final_sink_lag": final["groups"][1]["lag"]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", type=Path, default=ROOT / "catalog/lakehouse.db")
    parser.add_argument("--endpoint", default=os.environ.get("S3_ENDPOINT", "http://host.docker.internal:19000"))
    args = parser.parse_args()
    catalog = catalog_for(args.catalog, args.endpoint)
    source = load("results/source.json")
    decision = json_lines("evidence/decision.jsonl")
    result = {}
    result.update(verify_selection(catalog, source))
    result.update(verify_answers(catalog, source))
    result.update(verify_benchmark(source, decision))
    result.update(verify_runtime(source, decision))
    result["all_passed"] = True
    (ROOT / "evidence/verification.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
