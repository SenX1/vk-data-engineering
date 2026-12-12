"""Persist Kafka answers in the HW6 catalog, replaying safely after failures."""

import argparse
import csv
import json
import os
import time
from pathlib import Path

import pyarrow as pa
from confluent_kafka import TopicPartition
from pyiceberg.catalog.sql import SqlCatalog

from common import (
    ANSWER_COLUMNS,
    ANSWERS_TOPIC,
    ROOT,
    Shutdown,
    commit_processed,
    consumer,
    log,
    read_message,
    validator,
)


ARROW_SCHEMA = pa.schema(
    [
        pa.field("vacancy_id", pa.int64()),
        pa.field("grade", pa.string()),
        pa.field("work_format", pa.string()),
        pa.field("model", pa.string()),
        pa.field("answered_at", pa.string()),
    ]
)


def open_table(args):
    if not args.catalog.is_file():
        raise FileNotFoundError("The existing HW6 SQLite catalog is required")
    catalog = SqlCatalog(
        "vkedu",
        **{
            "uri": f"sqlite:///{args.catalog}",
            "warehouse": args.warehouse,
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": args.endpoint,
            "s3.access-key-id": os.environ["RUSTFS_ACCESS_KEY"],
            "s3.secret-access-key": os.environ["RUSTFS_SECRET_KEY"],
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false",
        },
    )
    catalog.create_namespace_if_not_exists("streaming")
    identifier = ("streaming", "answers")
    if catalog.table_exists(identifier):
        table = catalog.load_table(identifier)
    else:
        table = catalog.create_table(identifier, schema=ARROW_SCHEMA)
    log(
        "sink",
        "table_opened",
        table="streaming.answers",
        catalog=str(args.catalog),
        location=table.location(),
    )
    return table


def export_results(table, duplicates):
    rows = sorted(
        table.scan().to_arrow().to_pylist(), key=lambda row: row["vacancy_id"]
    )
    assert len({row["vacancy_id"] for row in rows}) == len(rows)
    assert all(set(row) == set(ANSWER_COLUMNS) for row in rows)
    directory = ROOT / "results"
    directory.mkdir(exist_ok=True)
    with (directory / "answers.csv").open(
        "w", encoding="utf-8-sig", newline=""
    ) as handle:
        writer = csv.DictWriter(handle, fieldnames=ANSWER_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    (directory / "answers.json").write_text(
        json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    summary = {
        "table": "streaming.answers",
        "rows": len(rows),
        "unique_vacancy_ids": len({row["vacancy_id"] for row in rows}),
        "duplicates_skipped_this_run": duplicates,
        "columns": ANSWER_COLUMNS,
        "snapshot_id": (
            table.current_snapshot().snapshot_id if table.current_snapshot() else None
        ),
        "snapshots": table.inspect.snapshots().to_pylist(),
    }
    (ROOT / "evidence/sink-summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    log("sink", "exported", rows=len(rows), snapshot_id=summary["snapshot_id"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--catalog", type=Path, default=Path("/hw6/catalog/lakehouse.db")
    )
    parser.add_argument("--warehouse", default="s3://vkedu-lab06/warehouse")
    parser.add_argument("--endpoint", default="http://host.docker.internal:19000")
    parser.add_argument("--target", type=int, default=150)
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--flush-seconds", type=float, default=2)
    parser.add_argument("--idle-timeout", type=float, default=900)
    args = parser.parse_args()
    table = open_table(args)
    seen = set(
        table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist()
    )
    source = consumer(os.environ.get("SINK_GROUP", "lab07-sink"), "lab07-sink")
    source.subscribe([ANSWERS_TOPIC])
    schema = validator("answers")
    shutdown = Shutdown()
    batch = []
    batch_ids = set()
    offsets = {}
    duplicates = 0
    last_message = last_flush = time.monotonic()

    def flush_batch():
        nonlocal last_flush
        if not offsets:
            return
        if batch:
            # This single writer persists first; input offsets are committed only
            # afterwards. Replayed records are detected from Iceberg on restart.
            table.append(pa.Table.from_pylist(batch, schema=ARROW_SCHEMA))
            seen.update(batch_ids)
        committed = commit_processed(source, offsets=list(offsets.values()))
        log(
            "sink",
            "committed",
            appended=len(batch),
            total_unique=len(seen),
            duplicates_skipped=duplicates,
            offsets=[{"partition": p.partition, "offset": p.offset} for p in committed],
            snapshot_id=(
                table.current_snapshot().snapshot_id
                if table.current_snapshot()
                else None
            ),
        )
        batch.clear()
        batch_ids.clear()
        offsets.clear()
        last_flush = time.monotonic()

    log("sink", "started", existing_rows=len(seen), target=args.target)
    try:
        while not shutdown.requested and len(seen) < args.target:
            message = source.poll(0.5)
            if message is not None:
                answer = read_message(message, schema)
                if answer is not None:
                    last_message = time.monotonic()
                    identifier = answer["vacancy_id"]
                    offsets[(message.topic(), message.partition())] = TopicPartition(
                        message.topic(), message.partition(), message.offset() + 1
                    )
                    if identifier in seen or identifier in batch_ids:
                        duplicates += 1
                        log(
                            "sink",
                            "duplicate_skipped",
                            vacancy_id=identifier,
                            partition=message.partition(),
                            offset=message.offset(),
                        )
                    else:
                        batch.append(answer)
                        batch_ids.add(identifier)
            if (
                len(batch) >= args.batch_size
                or time.monotonic() - last_flush >= args.flush_seconds
                or len(seen) + len(batch_ids) >= args.target
            ):
                flush_batch()
            if time.monotonic() - last_message > args.idle_timeout:
                raise TimeoutError(
                    f"Sink idle with {len(seen)} of {args.target} answers"
                )
        flush_batch()
        export_results(table, duplicates)
    except Exception as error:
        log("sink", "failed", error=str(error), total_unique=len(seen))
        raise
    finally:
        source.close()
        log("sink", "stopped", total_unique=len(seen))


if __name__ == "__main__":
    main()
