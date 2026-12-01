import io
import concurrent.futures
import math
import csv
import collections
import json
import sys
from common import (
    BUCKET,
    FIELDS,
    RAW_KEY,
    ROOT,
    client,
    combos,
    matches,
    save_counts,
    skills,
    summary,
)


def mapper(chunk, fail=False):
    if fail:
        raise RuntimeError("Simulated mapper failure before returning its result")
    counts = collections.Counter()
    n = with_skills = 0
    expected = [0, 0, 0]
    regions = collections.Counter()
    for row in chunk:
        if not matches(row):
            continue
        n += 1
        regions[row["area"]] += 1
        stack = skills(row["key_skills"])
        with_skills += bool(stack)
        for k in (1, 2, 3):
            expected[k - 1] += math.comb(len(stack), k) if len(stack) >= k else 0
            counts.update((k, *x) for x in combos(stack, k))
    return counts, n, with_skills, expected, regions


def run(workers=4, chunk_size=512, inject_failure=False):
    s3 = client()
    body = s3.get_object(Bucket=BUCKET, Key=RAW_KEY)["Body"]
    stream = io.TextIOWrapper(body, encoding="utf-8-sig", newline="")
    csv.field_size_limit(16 * 1024 * 1024)
    reader = csv.DictReader(stream)
    counts = collections.Counter()
    n = with_skills = read_rows = chunk_count = retries = 0
    expected = [0, 0, 0]
    regions = collections.Counter()

    def chunks():
        nonlocal read_rows, chunk_count
        chunk = []
        for row in reader:
            read_rows += 1
            chunk.append({k: row[k] for k in FIELDS})
            if len(chunk) == chunk_size:
                chunk_count += 1
                yield chunk
                chunk = []
        if chunk:
            chunk_count += 1
            yield chunk

    iterator = iter(chunks())
    pending = {}
    finished = False
    fault_sent = False
    with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as pool:
        while pending or not finished:
            while not finished and len(pending) < workers * 2:
                try:
                    chunk = next(iterator)
                except StopIteration:
                    finished = True
                    break
                fail = inject_failure and not fault_sent
                if fail:
                    fault_sent = True
                future = pool.submit(mapper, chunk, fail)
                pending[future] = (chunk, 0)
            if not pending:
                break
            done, _ = concurrent.futures.wait(
                pending, return_when=concurrent.futures.FIRST_COMPLETED
            )
            for future in done:
                chunk, attempt = pending.pop(future)
                try:
                    part, num, ws, exp, reg = future.result()
                except RuntimeError:
                    if attempt >= 1:
                        raise
                    retries += 1
                    pending[pool.submit(mapper, chunk, False)] = (chunk, 1)
                    continue
                # Only a successfully completed chunk is reduced, exactly once.
                counts.update(part)
                n += num
                with_skills += ws
                regions.update(reg)
                expected = [a + b for a, b in zip(expected, exp)]
    stream.close()
    stats = {
        "method": "mapreduce",
        "read_rows": read_rows,
        "selected_rows": n,
        "with_skills": with_skills,
        "workers": workers,
        "chunk_rows": chunk_size,
        "chunks": chunk_count,
        "mapper_retries": retries,
        "counts": summary(counts),
        "combination_formula_totals": expected,
        "regions": dict(regions),
    }
    assert [stats["counts"][str(k)]["occurrences"] for k in (1, 2, 3)] == expected
    return counts, stats


if __name__ == "__main__":
    counts, stats = run(inject_failure="--fail" in sys.argv)
    save_counts(counts, "mapreduce-failure" if "--fail" in sys.argv else "mapreduce")
    dest = (
        ROOT
        / "evidence"
        / ("mapreduce-failure.json" if "--fail" in sys.argv else "mapreduce.json")
    )
    dest.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(stats, ensure_ascii=False, indent=2), flush=True)
