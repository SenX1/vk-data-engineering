"""Send the prepared Silver sample to Kafka, one acknowledged record at a time."""

import argparse
import json
import time
from pathlib import Path

from common import ROOT, VACANCIES_TOPIC, log, now, producer, send_confirmed, validator


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, default=ROOT / "results/source.json")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--interval", type=float, default=0)
    args = parser.parse_args()
    source = json.loads(args.source.read_text(encoding="utf-8-sig"))
    if not isinstance(source, list):
        raise ValueError("The source file must contain a JSON array of vacancies")
    if args.limit:
        source = source[: args.limit]
    identifiers = [row["vacancy_id"] for row in source]
    if len(identifiers) != len(set(identifiers)):
        raise ValueError("Prepared source contains duplicate vacancy_id values")
    schema = validator("vacancies")
    client = producer("lab07-producer")
    started = time.monotonic()
    log("producer", "started", rows=len(source), topic=VACANCIES_TOPIC)
    for index, row in enumerate(source, 1):
        value = {
            "vacancy_id": int(row["vacancy_id"]),
            "name": row["name"],
            "description": row["description"],
            "sent_at": now(),
        }
        schema.validate(value)
        sent = send_confirmed(client, VACANCIES_TOPIC, value)
        log(
            "producer",
            "delivered",
            count=index,
            vacancy_id=value["vacancy_id"],
            partition=sent.partition(),
            offset=sent.offset(),
            sent_at=value["sent_at"],
        )
        if args.interval:
            time.sleep(args.interval)
    log(
        "producer",
        "completed",
        rows=len(source),
        seconds=round(time.monotonic() - started, 3),
    )


if __name__ == "__main__":
    main()
