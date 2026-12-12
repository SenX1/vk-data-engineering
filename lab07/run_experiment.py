"""Run the Kafka pipeline and force a measured interruption of its decision service."""

import argparse
import datetime as dt
import json
import os
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
EVIDENCE = ROOT / "evidence"
IMAGE = "vkedu-streaming:lab07"
HW6_ROOT = Path(
    os.environ.get(
        "HW6_ROOT",
        str(
            ROOT.parent / "lab06"
            if (ROOT.parent / "lab06").exists()
            else ROOT.parent / "06"
        ),
    )
)


def write(name, value):
    (EVIDENCE / name).write_text(
        json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def command(args, check=True):
    result = subprocess.run(
        args,
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    with (EVIDENCE / "commands.log").open("a", encoding="utf-8") as output:
        output.write("$ " + " ".join(map(str, args)) + "\n")
        output.write(result.stdout + result.stderr + "\n")
    if check and result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    return result


def base(name, detached=False):
    args = ["docker", "run", "--name", name]
    if detached:
        args.append("-d")
    args += [
        "--network",
        "vkedu-lab07",
        "--memory",
        "1g",
        "--env-file",
        str(ROOT / ".env"),
        "--mount",
        f"type=bind,source={ROOT},target=/work",
        "--mount",
        f"type=bind,source={HW6_ROOT},target=/hw6",
        "-e",
        "KAFKA_BOOTSTRAP_SERVERS=kafka:9092",
        "-e",
        "OLLAMA_URL=http://host.docker.internal:11434",
        "-e",
        "LLM_MODEL=qwen2.5-coder:7b",
        "-e",
        "LLM_CONTEXT=16384",
    ]
    return args


def records(service):
    path = EVIDENCE / (service + ".jsonl")
    if not path.exists():
        return []
    values = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            values.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return values


def kafka_snapshot():
    result = command(
        ["docker", "exec", "vkedu-lab07-monitor", "python", "monitor.py", "once"]
    )
    values = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    return next(value for value in reversed(values) if "groups" in value)


def timestamp(value):
    return dt.datetime.fromisoformat(value).timestamp()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--chunked", action="store_true")
    parser.add_argument("--pause-seconds", type=float, default=120)
    args = parser.parse_args()
    assert args.pause_seconds >= 120
    if (EVIDENCE / "decision.jsonl").exists():
        raise RuntimeError(
            "This experiment already has decision logs; use fresh topics/groups and output files for a repeat"
        )
    stop_file = EVIDENCE / "monitor-stop"
    if stop_file.exists():
        stop_file.unlink()
    setup = base("vkedu-lab07-setup") + ["--rm", IMAGE, "python", "monitor.py", "setup"]
    command(setup)
    command(
        base("vkedu-lab07-monitor", True)
        + [IMAGE, "python", "-u", "monitor.py", "watch"]
    )
    command(
        base("vkedu-lab07-sink", True)
        + [IMAGE, "python", "-u", "sink.py", "--target", "150"]
    )
    model_command = base("vkedu-lab07-decision", True)
    model_command += [
        "-e",
        "LLM_CHUNKED=" + str(args.chunked).lower(),
        IMAGE,
        "python",
        "-u",
        "decision_service.py",
    ]
    command(model_command)
    command(
        base("vkedu-lab07-producer")
        + [
            "--rm",
            IMAGE,
            "python",
            "-u",
            "producer.py",
            "--source",
            "results/source.json",
        ]
    )
    write(
        "experiment-start.json",
        {
            "at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "chunked": args.chunked,
            "target": 150,
        },
    )
    deadline = time.monotonic() + 3600
    last_progress = -1
    interruption = None
    while time.monotonic() < deadline:
        events = records("decision")
        committed = [r for r in events if r["event"] == "committed"]
        if any(r["event"] == "failed" for r in events):
            raise RuntimeError(
                "Decision service failed; inspect evidence/decision.jsonl"
            )
        count = len(committed)
        if count // 10 != last_progress:
            last_progress = count // 10
            print("Committed vacancies:", count, flush=True)
        if interruption is None and count >= 75:
            before = kafka_snapshot()
            stopped = time.time()
            command(["docker", "kill", "--signal", "SIGKILL", "vkedu-lab07-decision"])
            after_stop = kafka_snapshot()
            print("Decision service killed; waiting 120 seconds", flush=True)
            while time.time() - stopped < args.pause_seconds:
                time.sleep(2)
            before_restart = kafka_snapshot()
            command(["docker", "start", "vkedu-lab07-decision"])
            restarted = time.time()
            interruption = {
                "signal": "SIGKILL",
                "committed_before_stop": count,
                "last_committed_input_offset": committed[-1]["input_offset"],
                "stopped_epoch": stopped,
                "restarted_epoch": restarted,
                "pause_seconds": round(restarted - stopped, 3),
                "before_stop": before,
                "after_stop": after_stop,
                "before_restart": before_restart,
            }
            write("restart.json", interruption)
        summary_path = EVIDENCE / "sink-summary.json"
        if summary_path.exists():
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            if summary.get("rows") == 150:
                break
        state = command(
            ["docker", "inspect", "vkedu-lab07-sink", "--format", "{{.State.Status}}"],
            check=False,
        )
        if state.stdout.strip() == "exited" and not summary_path.exists():
            raise RuntimeError("Sink exited before exporting results")
        time.sleep(2)
    else:
        raise TimeoutError("The experiment exceeded one hour")
    command(["docker", "stop", "--time", "10", "vkedu-lab07-decision"])
    final = kafka_snapshot()
    write("groups-final.json", final)
    stop_file.write_text("done", encoding="utf-8")
    command(["docker", "stop", "--time", "10", "vkedu-lab07-monitor"])
    for name in ("decision", "sink", "monitor"):
        result = command(["docker", "logs", "vkedu-lab07-" + name], check=False)
        (EVIDENCE / (name + "-console.log")).write_text(
            result.stdout + result.stderr, encoding="utf-8"
        )
    events = records("decision")
    committed = [r for r in events if r["event"] == "committed"]
    received = [r for r in events if r["event"] == "received"]
    after_restart = [
        r for r in events if timestamp(r["at"]) >= interruption["restarted_epoch"]
    ]
    first_received = next(r for r in after_restart if r["event"] == "received")
    interruption["first_received_after_restart"] = first_received
    interruption["resume_matches_committed_offset"] = (
        first_received["offset"]
        == interruption["after_stop"]["groups"][0]["partitions"][0]["current_offset"]
    )
    assert interruption["resume_matches_committed_offset"]
    write("restart.json", interruption)
    wall = timestamp(committed[-1]["at"]) - timestamp(received[0]["at"])
    active = wall - interruption["pause_seconds"]
    samples = [
        json.loads(line)
        for line in (EVIDENCE / "lag.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    write(
        "metrics.json",
        {
            "processed": len(committed),
            "elapsed_wall_seconds": round(wall, 3),
            "pause_seconds": interruption["pause_seconds"],
            "active_wall_seconds": round(active, 3),
            "vacancies_per_minute_active": round(len(committed) / active * 60, 3),
            "vacancies_per_minute_with_pause": round(len(committed) / wall * 60, 3),
            "sum_inference_seconds": round(
                sum(r["inference_seconds"] for r in committed), 3
            ),
            "max_decision_lag": max(s["groups"][0]["lag"] for s in samples),
            "final_decision_lag": final["groups"][0]["lag"],
            "final_sink_lag": final["groups"][1]["lag"],
            "lag_samples": len(samples),
            "lag_definition": "sum(log_end_offset - committed_next_offset) over topic partitions",
        },
    )
    print("Experiment completed, see evidence/metrics.json", flush=True)


if __name__ == "__main__":
    main()
