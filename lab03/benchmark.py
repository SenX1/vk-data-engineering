import sys
import subprocess
import time
import json
import os
from common import ROOT
import psutil


def measure(method, attempt):
    script = ROOT / ("mapreduce.py" if method == "mapreduce" else "duckdb_job.py")
    log = ROOT / "evidence" / f"{method}-run-{attempt}.txt"
    t = time.perf_counter()
    peak = 0
    with log.open("w", encoding="utf-8") as output:
        args = [sys.executable, "-u", str(script)] + (
            ["--optimized"] if method == "duckdb-optimized" else []
        )
        proc = subprocess.Popen(
            args,
            stdout=output,
            stderr=subprocess.STDOUT,
            env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        )
        monitor = psutil.Process(proc.pid)
        while proc.poll() is None:
            try:
                family = [monitor] + monitor.children(recursive=True)
                used = 0
                for p in family:
                    try:
                        used += p.memory_info().rss
                    except psutil.Error:
                        pass
                peak = max(peak, used)
            except psutil.Error:
                pass
            time.sleep(0.02)
        elapsed = time.perf_counter() - t
    if proc.returncode:
        raise RuntimeError(f"{method} failed, see {log}")
    return {
        "method": method,
        "attempt": attempt,
        "seconds": round(elapsed, 3),
        "peak_rss_bytes": peak,
        "peak_rss_mb": round(peak / 1e6, 2),
        "exit_code": proc.returncode,
    }


def main():
    optimized_only = "--optimized-only" in sys.argv
    measurements = (
        json.loads((ROOT / "evidence/benchmark.json").read_text())
        if optimized_only
        else []
    )
    for i in range(1, 4):
        for method in (
            ["duckdb-optimized"] if optimized_only else ["mapreduce", "duckdb"]
        ):
            print(f"START {method} attempt {i}", flush=True)
            row = measure(method, i)
            measurements.append(row)
            print(json.dumps(row), flush=True)
            (ROOT / "evidence/benchmark.json").write_text(
                json.dumps(measurements, indent=2)
            )


if __name__ == "__main__":
    main()
