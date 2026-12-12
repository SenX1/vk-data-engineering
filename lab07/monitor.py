"""Kafka group lag from committed offsets and broker high watermarks."""

import argparse
import json
import time

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from common import BOOTSTRAP, ROOT, now


def snapshot():
    groups = []
    for group, topic in (("lab07-decision", "vacancies"), ("lab07-sink", "answers")):
        client = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": group,
                "enable.auto.commit": False,
            }
        )
        try:
            metadata = client.list_topics(topic, timeout=15)
            partitions = [
                TopicPartition(topic, p) for p in metadata.topics[topic].partitions
            ]
            offsets = client.committed(partitions, timeout=15)
            rows = []
            for partition in offsets:
                low, high = client.get_watermark_offsets(partition, timeout=15)
                committed = partition.offset if partition.offset >= 0 else low
                rows.append(
                    {
                        "partition": partition.partition,
                        "current_offset": committed,
                        "log_end_offset": high,
                        "lag": max(0, high - committed),
                    }
                )
            groups.append(
                {
                    "group": group,
                    "topic": topic,
                    "partitions": rows,
                    "lag": sum(p["lag"] for p in rows),
                }
            )
        finally:
            client.close()
    return {"at": now(), "groups": groups}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["setup", "once", "watch"])
    parser.add_argument("--interval", type=float, default=3)
    args = parser.parse_args()
    if args.stage == "setup":
        admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
        futures = admin.create_topics(
            [
                NewTopic("vacancies", 1, 1),
                NewTopic("answers", 1, 1),
            ]
        )
        for topic, future in futures.items():
            future.result(30)
            print("Created topic", topic, "partitions=1 replication=1", flush=True)
        return
    while True:
        for attempt in range(6):
            try:
                value = snapshot()
                break
            except KafkaException as error:
                print(
                    json.dumps(
                        {
                            "at": now(),
                            "event": "offset_query_retry",
                            "attempt": attempt + 1,
                            "error": str(error),
                        }
                    ),
                    flush=True,
                )
                if attempt == 5:
                    raise
                time.sleep(1)
        text = json.dumps(value, ensure_ascii=False)
        print(text, flush=True)
        if args.stage == "once":
            return
        directory = ROOT / "evidence"
        with (directory / "lag.jsonl").open("a", encoding="utf-8") as output:
            output.write(text + "\n")
        (directory / "lag-latest.json").write_text(text, encoding="utf-8")
        if (directory / "monitor-stop").exists():
            return
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
