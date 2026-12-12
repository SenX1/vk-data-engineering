"""Shared configuration, message validation and durable Kafka delivery."""

import json
import os
import signal
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from jsonschema import Draft202012Validator, FormatChecker


ROOT = Path(__file__).resolve().parent
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
VACANCIES_TOPIC = os.environ.get("VACANCIES_TOPIC", "vacancies")
ANSWERS_TOPIC = os.environ.get("ANSWERS_TOPIC", "answers")
MODEL = os.environ.get("LLM_MODEL", "qwen2.5-coder:7b")
ANSWER_COLUMNS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def log(service, event, **fields):
    record = {"at": now(), "service": service, "event": event, **fields}
    text = json.dumps(record, ensure_ascii=False, default=str)
    print(text, flush=True)
    directory = ROOT / "evidence"
    directory.mkdir(exist_ok=True)
    with (directory / f"{service}.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(text + "\n")


def validator(name):
    schema = json.loads((ROOT / "schemas" / f"{name}.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=FormatChecker())


def read_message(message, schema):
    if message.error():
        if message.error().code() == KafkaError._PARTITION_EOF:
            return None
        raise KafkaException(message.error())
    value = json.loads(message.value().decode("utf-8"))
    schema.validate(value)
    return value


def producer(client_id):
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "client.id": client_id,
            "enable.idempotence": True,
            "acks": "all",
            "delivery.timeout.ms": 120_000,
            "compression.type": "gzip",
        }
    )


def send_confirmed(client, topic, value):
    """Return only after the broker acknowledges this record, or raise."""
    delivered = []

    def report(error, message):
        delivered.append((error, message))

    client.produce(
        topic,
        key=str(value["vacancy_id"]).encode("ascii"),
        value=json.dumps(value, ensure_ascii=False).encode("utf-8"),
        on_delivery=report,
    )
    remaining = client.flush(120)
    if remaining or not delivered:
        raise TimeoutError("Kafka did not acknowledge the produced record")
    error, message = delivered[0]
    if error is not None:
        raise KafkaException(error)
    return message


def consumer(group, client_id):
    return Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group,
            "client.id": client_id,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
            "max.poll.interval.ms": 900_000,
            "session.timeout.ms": 45_000,
        }
    )


def commit_processed(client, *, message=None, offsets=None):
    arguments = {"asynchronous": False}
    if message is not None:
        arguments["message"] = message
    else:
        arguments["offsets"] = offsets
    committed = client.commit(**arguments)
    for partition in committed:
        if partition.error is not None:
            raise KafkaException(partition.error)
    return committed


class Shutdown:
    """SIGTERM finishes the current record; SIGKILL is handled by replay."""

    def __init__(self):
        self.requested = False
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)

    def stop(self, signum, frame):
        self.requested = True


def elapsed_seconds(iso_time):
    start = datetime.fromisoformat(iso_time.replace("Z", "+00:00"))
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - start).total_seconds()
