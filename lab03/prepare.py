import csv
import io
import json
import hashlib
import argparse
from pathlib import Path
from common import BUCKET, FIELDS, RAW_KEY, ROOT, SEGMENT_KEY, client, matches
from boto3.s3.transfer import TransferConfig


def main():
    s3 = client()
    try:
        s3.head_bucket(Bucket=BUCKET)
    except Exception:
        s3.create_bucket(Bucket=BUCKET)
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input", type=Path, default=Path.home() / "Downloads/it_vacancies_2024.csv"
    )
    source = parser.parse_args().input
    print("Upload raw CSV to s3://" + BUCKET + "/" + RAW_KEY, flush=True)
    s3.upload_file(
        str(source),
        BUCKET,
        RAW_KEY,
        Config=TransferConfig(multipart_chunksize=32 * 1024 * 1024, max_concurrency=2),
    )
    csv.field_size_limit(16 * 1024 * 1024)
    output = io.StringIO(newline="")
    w = csv.DictWriter(output, fieldnames=FIELDS)
    w.writeheader()
    total = selected = 0
    with source.open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            total += 1
            if matches(row):
                selected += 1
                w.writerow({k: row[k] for k in FIELDS})
    data = output.getvalue().encode("utf-8")
    s3.put_object(
        Bucket=BUCKET, Key=SEGMENT_KEY, Body=data, ContentType="text/csv; charset=utf-8"
    )
    out = {
        "all_rows": total,
        "php_rows": selected,
        "raw_bytes": source.stat().st_size,
        "segment_bytes": len(data),
        "segment_sha256": hashlib.sha256(data).hexdigest(),
        "raw_uri": f"s3://{BUCKET}/{RAW_KEY}",
        "segment_uri": f"s3://{BUCKET}/{SEGMENT_KEY}",
    }
    (ROOT / "evidence/preparation.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(out, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
