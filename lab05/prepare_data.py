import argparse
import concurrent.futures
import csv
import hashlib
import json
import os
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config

ROOT = Path(__file__).resolve().parent
BUCKET = "hh-lake"


def make_client(endpoint):
    settings = dict(
        line.split("=", 1)
        for line in (ROOT / ".env").read_text().splitlines()
        if "=" in line
    )
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=settings["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=settings["RUSTFS_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def split_file(source):
    output_dir = ROOT / "data"
    output_dir.mkdir(exist_ok=True)
    paths = [output_dir / f"part-{index}.csv" for index in range(4)]
    files = [path.open("w", encoding="utf-8", newline="") for path in paths]
    counts = [0, 0, 0, 0]
    csv.field_size_limit(16 * 1024 * 1024)

    try:
        with source.open(encoding="utf-8-sig", newline="") as input_file:
            reader = csv.DictReader(input_file)
            writers = [
                csv.DictWriter(file, fieldnames=reader.fieldnames) for file in files
            ]
            for writer in writers:
                writer.writeheader()
            for index, row in enumerate(reader):
                part = index % 4
                writers[part].writerow(row)
                counts[part] += 1
    finally:
        for file in files:
            file.close()

    result = [
        {"file": path.name, "rows": count, "bytes": path.stat().st_size}
        for path, count in zip(paths, counts)
    ]
    (ROOT / "evidence/partitions.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2), flush=True)


def migrate(source_endpoint, target_endpoint):
    source = make_client(source_endpoint)
    target = make_client(target_endpoint)
    transfer = TransferConfig(multipart_chunksize=32 * 1024 * 1024, max_concurrency=1)
    all_objects = []

    for bucket in ["vkedu-lab02", "hh-lake"]:
        try:
            target.head_bucket(Bucket=bucket)
        except Exception:
            target.create_bucket(Bucket=bucket)
        objects = []
        for page in source.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            objects.extend(page.get("Contents", []))

        def copy_object(item):
            response = source.get_object(Bucket=bucket, Key=item["Key"])
            try:
                target.upload_fileobj(
                    response["Body"], bucket, item["Key"], Config=transfer
                )
            finally:
                response["Body"].close()
            size = target.head_object(Bucket=bucket, Key=item["Key"])["ContentLength"]
            assert size == item["Size"]
            return {"bucket": bucket, "key": item["Key"], "bytes": size}

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            for item in executor.map(copy_object, objects):
                all_objects.append(item)
        print("Migrated", bucket, len(objects), "objects", flush=True)

    for path in sorted((ROOT / "data").glob("part-*.csv")):
        target.upload_file(
            str(path), BUCKET, f"php/lab05/input/{path.name}", Config=transfer
        )
        print("Uploaded partition", path.name, path.stat().st_size, flush=True)

    checksums = {}
    key = "php/it_vacancies_2024.csv"
    for label, s3 in [("before", source), ("after", target)]:
        response = s3.get_object(Bucket=BUCKET, Key=key)
        digest = hashlib.sha256()
        for chunk in response["Body"].iter_chunks(4 * 1024 * 1024):
            digest.update(chunk)
        response["Body"].close()
        checksums[label] = digest.hexdigest()
    assert checksums["before"] == checksums["after"]
    result = {"copied_objects": all_objects, "csv_sha256": checksums}
    (ROOT / "evidence/migration.json").write_text(json.dumps(result, indent=2))
    print("CSV SHA-256 matches before and after migration", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["split", "migrate"])
    parser.add_argument(
        "--input", type=Path, default=Path.home() / "Downloads/it_vacancies_2024.csv"
    )
    parser.add_argument("--source", default="http://127.0.0.1:19000")
    parser.add_argument("--target", default="http://127.0.0.1:19010")
    args = parser.parse_args()
    if args.stage == "split":
        split_file(args.input)
    else:
        migrate(args.source, args.target)


if __name__ == "__main__":
    main()
