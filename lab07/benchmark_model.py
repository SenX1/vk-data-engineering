"""Before streaming, compare full/chunked format inference on 20 longest texts."""

import argparse
import datetime as dt
import json
import os
import time
import urllib.request
from pathlib import Path

from model import ask, chunks, merge_formats


ROOT = Path(__file__).resolve().parent


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, default=ROOT / "results/source.json")
    parser.add_argument("--output", type=Path, default=ROOT / "evidence/model-benchmark.json")
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    source = json.loads(args.source.read_text(encoding="utf-8"))
    if len(source) < 150:
        raise ValueError("At least 150 real silver vacancies are required")
    ordered = sorted(source, key=lambda row: (-len(row["description"]), -int(row["vacancy_id"])))
    if args.smoke:
        started = time.perf_counter()
        answer, timing = ask(ordered[0])
        result = {"vacancy_id": ordered[0]["vacancy_id"], "answer": answer,
                  "timing": timing, "wall_seconds": time.perf_counter() - started}
        write(ROOT / "evidence/model-smoke.json", result)
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return

    # Warm up both the model and the JSON-only format question before timed runs.
    ask({"name": "Тест", "description": "Офисный формат работы."}, fields=("work_format",))
    results = []
    started_at = dt.datetime.now(dt.timezone.utc).isoformat()
    for index, vacancy in enumerate(ordered[:20]):
        full, full_timing = ask(vacancy, fields=("work_format",))
        part_results = []
        started = time.perf_counter()
        for part in chunks(vacancy["description"]):
            answer, timing = ask(vacancy, description=part, fields=("work_format",))
            part_results.append({"answer": answer["work_format"], "timing": timing})
        chunk_seconds = time.perf_counter() - started
        merged = merge_formats([part["answer"] for part in part_results])
        row = {
            "vacancy_id": vacancy["vacancy_id"],
            "name": vacancy["name"],
            "description_chars": len(vacancy["description"]),
            "full_format": full["work_format"],
            "full_timing": full_timing,
            "chunk_count": len(part_results),
            "chunk_results": part_results,
            "chunked_format": merged,
            "chunked_seconds": chunk_seconds,
            "changed": full["work_format"] != merged,
        }
        results.append(row)
        write(ROOT / "evidence/model-benchmark-progress.json", results)
        print(json.dumps({"finished": index + 1, **{key: row[key] for key in (
            "vacancy_id", "description_chars", "full_format", "chunked_format",
            "changed", "chunk_count", "chunked_seconds")}}, ensure_ascii=False), flush=True)

    full_seconds = sum(row["full_timing"]["seconds"] for row in results)
    chunk_seconds = sum(row["chunked_seconds"] for row in results)
    changed = sum(row["changed"] for row in results)
    result = {
        "started_at": started_at,
        "finished_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "model": os.environ.get("LLM_MODEL", "qwen2.5-coder:7b"),
        "context_tokens": int(os.environ.get("LLM_CONTEXT", "16384")),
        "temperature": 0,
        "seed": 42,
        "sample_size": len(results),
        "selection": "20 longest descriptions from the prepared silver sample",
        "chunk_chars": int(os.environ.get("LLM_CHUNK_CHARS", "2000")),
        "chunk_overlap": int(os.environ.get("LLM_CHUNK_OVERLAP", "200")),
        "changed_answers": changed,
        "full_seconds": full_seconds,
        "chunked_seconds": chunk_seconds,
        "time_factor": chunk_seconds / full_seconds,
        "accuracy_claim": "Answer changes are measured; no labeled truth set was used.",
        "results": results,
    }
    write(args.output, result)
    print(json.dumps({key: value for key, value in result.items() if key != "results"}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
