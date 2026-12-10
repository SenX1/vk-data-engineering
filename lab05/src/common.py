import csv
import itertools
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
for path in [ROOT / ".deps", ROOT.parent / "02/.deps"]:
    if path.exists():
        sys.path.insert(0, str(path))

import boto3
from botocore.config import Config

BUCKET = "hh-lake"
RAW_KEY = "php/it_vacancies_2024.csv"
SEGMENT_KEY = "php/php_vacancies.csv"
PATTERN = r"(^|[^a-zа-яё0-9])php([0-9]+(\.[0-9]+)*)?([^a-zа-яё0-9]|$)"
RX = re.compile(PATTERN, re.I)
FIELDS = [
    "vacancy_id",
    "name",
    "role",
    "area",
    "salary_from",
    "salary_to",
    "currency",
    "gross",
    "key_skills",
]
REGIONS = ["Москва", "Санкт-Петербург", "Новосибирск"]


def credentials():
    env = {}
    env_path = ROOT / ".env"
    if env_path.exists():
        for line in env_path.read_text().splitlines():
            if "=" not in line:
                continue
            key, value = line.split("=", 1)
            env[key] = value

    access_key = os.environ.get("RUSTFS_ACCESS_KEY", env.get("RUSTFS_ACCESS_KEY"))
    secret_key = os.environ.get("RUSTFS_SECRET_KEY", env.get("RUSTFS_SECRET_KEY"))
    return access_key, secret_key


def client():
    access_key, secret_key = credentials()
    if not access_key or not secret_key:
        raise RuntimeError("Set RustFS credentials in .env or environment")

    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT", "http://127.0.0.1:19000"),
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 2},
            connect_timeout=5,
            read_timeout=120,
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def matches(row):
    if row["role"] != "Программист, разработчик":
        return False
    return RX.search(row["name"].lower()) is not None


def skills(text):
    unique_skills = {
        item.strip(" ").lower() for item in (text or "").split(";") if item.strip(" ")
    }
    return tuple(sorted(unique_skills))


def combos(stack, stack_size):
    return itertools.combinations(stack, stack_size)


def save_counts(counts, method):
    output_dir = ROOT / "results" / method
    output_dir.mkdir(exist_ok=True, parents=True)

    for stack_size in (1, 2, 3):
        output_path = output_dir / f"skills_{stack_size}.csv"
        with output_path.open("w", encoding="utf-8-sig", newline="") as output_file:
            writer = csv.writer(output_file)
            columns = [f"skill{index}" for index in range(1, stack_size + 1)]
            writer.writerow([*columns, "vacancies"])

            for combination, count in sorted(counts.items()):
                if combination[0] == stack_size:
                    writer.writerow([*combination[1:], count])


def summary(counts):
    result = {}
    for stack_size in (1, 2, 3):
        values = [
            count
            for combination, count in counts.items()
            if combination[0] == stack_size
        ]
        result[str(stack_size)] = {
            "unique": len(values),
            "occurrences": sum(values),
        }
    return result
