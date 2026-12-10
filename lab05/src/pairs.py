import argparse
import collections
import csv
import io
import json
import resource
import time
from pathlib import Path

from common import client, combos, matches, skills


def memory_peak():
    paths = [
        Path("/sys/fs/cgroup/memory.peak"),
        Path("/sys/fs/cgroup/memory/memory.max_usage_in_bytes"),
    ]
    for path in paths:
        if path.exists():
            return int(path.read_text().strip())
    return None


def count_chunk(rows):
    counts = collections.Counter()
    selected = 0
    for row in rows:
        if matches(row):
            selected += 1
            counts.update(combos(skills(row["key_skills"]), 2))
    return counts, selected


def top_pairs(counts):
    ordered = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    return [
        {"skill1": pair[0], "skill2": pair[1], "vacancies": count}
        for pair, count in ordered[:10]
    ]


def save_result(s3, bucket, key, counts):
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(["skill1", "skill2", "vacancies"])
    for pair, count in sorted(counts.items()):
        writer.writerow([*pair, count])
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=output.getvalue().encode("utf-8-sig"),
        ContentType="text/csv; charset=utf-8",
    )


def count_file(s3, args):
    response = s3.get_object(Bucket=args.bucket, Key=args.input_key)
    stream = io.TextIOWrapper(response["Body"], encoding="utf-8-sig", newline="")
    csv.field_size_limit(16 * 1024 * 1024)
    counts = collections.Counter()
    chunk = []
    total_rows = selected_rows = 0

    for row in csv.DictReader(stream):
        total_rows += 1
        chunk.append({name: row[name] for name in ("name", "role", "key_skills")})
        if len(chunk) == args.chunk_rows:
            partial, selected = count_chunk(chunk)
            counts.update(partial)
            selected_rows += selected
            chunk = []

    if chunk:
        partial, selected = count_chunk(chunk)
        counts.update(partial)
        selected_rows += selected

    stream.close()
    return counts, {"read_rows": total_rows, "selected_rows": selected_rows}


def merge_files(s3, args):
    counts = collections.Counter()
    for key in args.input_keys:
        response = s3.get_object(Bucket=args.bucket, Key=key)
        stream = io.TextIOWrapper(response["Body"], encoding="utf-8-sig", newline="")
        for row in csv.DictReader(stream):
            counts[(row["skill1"], row["skill2"])] += int(row["vacancies"])
        stream.close()
    return counts, {"input_results": len(args.input_keys)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["count", "merge"])
    parser.add_argument("--bucket", default="hh-lake")
    parser.add_argument("--input-key")
    parser.add_argument("--input-keys", nargs="+")
    parser.add_argument("--output-key", required=True)
    parser.add_argument("--chunk-rows", type=int, default=512)
    args = parser.parse_args()

    started = time.perf_counter()
    s3 = client()
    print(json.dumps({"status": "started", "mode": args.mode}), flush=True)
    if args.mode == "count":
        counts, stats = count_file(s3, args)
    else:
        counts, stats = merge_files(s3, args)

    save_result(s3, args.bucket, args.output_key, counts)
    stats.update(
        {
            "bucket": args.bucket,
            "input_key": args.input_key,
            "output_key": args.output_key,
            "unique_pairs": len(counts),
            "pair_occurrences": sum(counts.values()),
            "seconds": round(time.perf_counter() - started, 3),
            "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
            "cgroup_peak_bytes": memory_peak(),
            "top_10": top_pairs(counts),
        }
    )
    print(json.dumps(stats, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
