"""Classify a vacancy, acknowledge its answer, then commit the input offset."""

import argparse
import os
import time

from confluent_kafka import TopicPartition

from common import (
    ANSWERS_TOPIC,
    MODEL,
    VACANCIES_TOPIC,
    Shutdown,
    commit_processed,
    consumer,
    elapsed_seconds,
    log,
    now,
    producer,
    read_message,
    send_confirmed,
    validator,
)
from model import classify


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-messages", type=int, default=0)
    parser.add_argument("--idle-timeout", type=float, default=900)
    args = parser.parse_args()
    group = os.environ.get("DECISION_GROUP", "lab07-decision")
    input_schema = validator("vacancies")
    answer_schema = validator("answers")
    source = consumer(group, "lab07-decision")
    output = producer("lab07-answers")
    shutdown = Shutdown()
    processed = 0
    last_message = time.monotonic()
    started = last_message

    def assigned(client, partitions):
        client.assign(partitions)
        offsets = client.committed(partitions, timeout=15)
        log(
            "decision",
            "assigned",
            group=group,
            partitions=[
                {
                    "topic": p.topic,
                    "partition": p.partition,
                    "committed_offset": p.offset,
                }
                for p in offsets
            ],
        )

    source.subscribe([VACANCIES_TOPIC], on_assign=assigned)
    log(
        "decision",
        "started",
        group=group,
        model=MODEL,
        chunked=os.environ.get("LLM_CHUNKED", "false"),
    )
    try:
        while not shutdown.requested:
            message = source.poll(1)
            if message is None:
                if time.monotonic() - last_message > args.idle_timeout:
                    log("decision", "idle_timeout", processed=processed)
                    break
                continue
            vacancy = read_message(message, input_schema)
            if vacancy is None:
                continue
            last_message = time.monotonic()
            log(
                "decision",
                "received",
                vacancy_id=vacancy["vacancy_id"],
                partition=message.partition(),
                offset=message.offset(),
            )
            inference_started = time.monotonic()
            for attempt in range(1, 4):
                try:
                    prediction = classify(vacancy)
                    answer = {
                        "vacancy_id": vacancy["vacancy_id"],
                        "grade": prediction["grade"],
                        "work_format": prediction["work_format"],
                        "model": MODEL,
                        "answered_at": now(),
                    }
                    answer_schema.validate(answer)
                    break
                except Exception as error:
                    log(
                        "decision",
                        "inference_error",
                        vacancy_id=vacancy["vacancy_id"],
                        attempt=attempt,
                        error=str(error),
                    )
                    if attempt == 3:
                        raise
                    time.sleep(attempt * 2)
            inference_seconds = time.monotonic() - inference_started
            sent = send_confirmed(output, ANSWERS_TOPIC, answer)
            # A crash before this commit replays at most the uncommitted record.
            # Therefore the sink also deduplicates persisted vacancy identifiers.
            commit_processed(source, message=message)
            processed += 1
            _, high = source.get_watermark_offsets(
                TopicPartition(message.topic(), message.partition()),
                timeout=15,
            )
            log(
                "decision",
                "committed",
                processed=processed,
                vacancy_id=vacancy["vacancy_id"],
                input_offset=message.offset(),
                partition=message.partition(),
                committed_offset=message.offset() + 1,
                topic_high_watermark=high,
                lag=max(0, high - message.offset() - 1),
                answer_partition=sent.partition(),
                answer_offset=sent.offset(),
                inference_seconds=round(inference_seconds, 4),
                end_to_end_seconds=round(elapsed_seconds(vacancy["sent_at"]), 4),
                active_seconds=round(time.monotonic() - started, 4),
            )
            last_message = time.monotonic()
            if args.max_messages and processed >= args.max_messages:
                break
    except Exception as error:
        log("decision", "failed", error=str(error), processed=processed)
        raise
    finally:
        output.flush(120)
        source.close()
        log(
            "decision",
            "stopped",
            processed=processed,
            seconds=round(time.monotonic() - started, 3),
        )


if __name__ == "__main__":
    main()
