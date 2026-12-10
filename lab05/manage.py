import argparse
import base64
import csv
import io
import json
import math
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
KUBECTL = ROOT / "tools/kubectl.exe"
if not KUBECTL.exists():
    KUBECTL = "kubectl"
KUBECONFIG = ROOT / ".kubeconfig"
NAMESPACE = "vkedu"
IMAGE = "vkedu-pairs:lab05"
EVIDENCE = ROOT / "evidence"
LOG = EVIDENCE / "commands.txt"


def note(message):
    print(message, flush=True)
    with LOG.open("a", encoding="utf-8") as output:
        output.write(message + "\n")


def command(args, *, quiet=False, input_text=None, check=True):
    arguments = [str(args[0])]
    for argument in args[1:]:
        value = str(argument)
        if value.startswith(str(ROOT) + os.sep):
            value = str(Path(value).relative_to(ROOT))
        arguments.append(value)
    result = subprocess.run(
        arguments,
        cwd=ROOT,
        input=input_text,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if not quiet:
        note("$ " + " ".join([Path(arguments[0]).stem, *arguments[1:]]))
        if result.stdout:
            note(result.stdout.rstrip())
        if result.stderr:
            note(result.stderr.rstrip())
    if check and result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    return result


def kube(args, **kwargs):
    return command([KUBECTL, "--kubeconfig", KUBECONFIG, *args], **kwargs)


def save_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def apply_manifest(name, manifest):
    path = ROOT / "manifests" / f"{name}.json"
    save_json(path, manifest)
    kube(["apply", "-f", path])


def setup():
    kube(["apply", "-f", ROOT / "manifests/namespace.yaml"])
    env = dict(
        line.split("=", 1)
        for line in (ROOT / ".env").read_text().splitlines()
        if "=" in line
    )
    secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {"name": "s3-credentials", "namespace": NAMESPACE},
        "type": "Opaque",
        "stringData": {
            "RUSTFS_ACCESS_KEY": env["RUSTFS_ACCESS_KEY"],
            "RUSTFS_SECRET_KEY": env["RUSTFS_SECRET_KEY"],
        },
    }
    kube(["apply", "-f", "-"], input_text=json.dumps(secret))
    kube(["get", "nodes", "-o", "wide"])
    kube(["describe", "node", "vkedu-worker"])


def job(
    name,
    endpoint,
    memory,
    cpu="500m",
    input_key="php/it_vacancies_2024.csv",
    output_key=None,
    priority=None,
    merge_keys=None,
    cpu_limit=None,
):
    arguments = ["python", "pairs.py"]
    arguments += (
        ["merge", "--input-keys", *merge_keys]
        if merge_keys
        else ["count", "--input-key", input_key]
    )
    arguments += ["--output-key", output_key or f"php/lab05/{name}.csv"]
    pod = {
        "restartPolicy": "Never",
        "nodeSelector": {"lab": "vkedu-worker"},
        "containers": [
            {
                "name": "pairs",
                "image": IMAGE,
                "imagePullPolicy": "Never",
                "command": arguments,
                "envFrom": [{"secretRef": {"name": "s3-credentials"}}],
                "env": [{"name": "S3_ENDPOINT", "value": endpoint}],
                "resources": {
                    "requests": {"cpu": cpu, "memory": "16Mi"},
                    "limits": {"cpu": cpu_limit or cpu, "memory": memory},
                },
            }
        ],
    }
    if priority:
        pod["priorityClassName"] = priority
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "namespace": NAMESPACE},
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": 240,
            "template": {"metadata": {"labels": {"experiment": name}}, "spec": pod},
        },
    }


def wait_job(name, timeout=260):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = kube(
            ["get", "pods", "-n", NAMESPACE, "-l", f"job-name={name}", "-o", "json"],
            quiet=True,
        )
        pods = json.loads(response.stdout)["items"]
        if pods and pods[0].get("status", {}).get("phase") in ("Succeeded", "Failed"):
            pod = pods[0]
            save_json(EVIDENCE / f"{name}-pod.json", pod)
            kube(["get", "pod", pod["metadata"]["name"], "-n", NAMESPACE, "-o", "wide"])
            logs = kube(["logs", f"job/{name}", "-n", NAMESPACE], check=False)
            (EVIDENCE / f"{name}.log").write_text(
                logs.stdout + logs.stderr, encoding="utf-8"
            )
            return pod, logs.stdout
        time.sleep(1)
    raise TimeoutError(name)


def result_from_logs(logs):
    decoder = json.JSONDecoder()
    remaining = logs.strip()
    while remaining:
        value, end = decoder.raw_decode(remaining)
        if "top_10" in value:
            return value
        remaining = remaining[end:].strip()
    raise ValueError("No result in application logs")


def memory_experiment(endpoint):
    apply_manifest("job-oom", job("pairs-oom", endpoint, "32Mi"))
    pod, _ = wait_job("pairs-oom")
    statuses = pod["status"].get("containerStatuses", [])
    reasons = [
        item.get("state", {}).get("terminated", {}).get("reason") for item in statuses
    ]
    note("Memory failure reasons: " + json.dumps(reasons))
    if "OOMKilled" not in reasons:
        raise RuntimeError("The low-memory experiment did not produce OOMKilled")

    apply_manifest("job-profile", job("pairs-profile", endpoint, "512Mi"))
    pod, logs = wait_job("pairs-profile")
    if pod["status"]["phase"] != "Succeeded":
        raise RuntimeError("Profile job failed")
    result = result_from_logs(logs)
    peak = max(result["peak_rss_bytes"], result.get("cgroup_peak_bytes") or 0)
    limit_mib = math.ceil(peak * 1.3 / (32 * 1024 * 1024)) * 32
    chosen = f"{limit_mib}Mi"
    save_json(
        EVIDENCE / "memory-selection.json",
        {
            "profile_peak_bytes": peak,
            "safety_factor": 1.3,
            "rounding_bytes": 32 * 1024 * 1024,
            "selected_limit": chosen,
        },
    )
    apply_manifest("job-fitted", job("pairs-fitted", endpoint, chosen))
    pod, logs = wait_job("pairs-fitted")
    assert pod["status"]["phase"] == "Succeeded"
    save_json(ROOT / "results/fitted.json", result_from_logs(logs))
    kube(["get", "events", "-n", NAMESPACE, "--sort-by=.metadata.creationTimestamp"])


def parallel_experiment(endpoint):
    memory = json.loads((EVIDENCE / "memory-selection.json").read_text())[
        "selected_limit"
    ]
    started = time.monotonic()
    for index in range(4):
        name = f"pairs-part-{index}"
        manifest = job(
            name,
            endpoint,
            memory,
            cpu="250m",
            cpu_limit="500m",
            input_key=f"php/lab05/input/part-{index}.csv",
            output_key=f"php/lab05/partial/part-{index}.csv",
        )
        apply_manifest(f"job-part-{index}", manifest)

    kube(["get", "pods", "-n", NAMESPACE, "-o", "wide"])
    workers = []
    for index in range(4):
        pod, logs = wait_job(f"pairs-part-{index}")
        assert pod["status"]["phase"] == "Succeeded"
        workers.append(result_from_logs(logs))

    merge_keys = [f"php/lab05/partial/part-{index}.csv" for index in range(4)]
    apply_manifest(
        "job-merge",
        job(
            "pairs-merge",
            endpoint,
            memory,
            merge_keys=merge_keys,
            output_key="php/lab05/final/pairs.csv",
        ),
    )
    pod, logs = wait_job("pairs-merge")
    assert pod["status"]["phase"] == "Succeeded"
    save_json(
        ROOT / "results/parallel.json",
        {
            "workers": workers,
            "merged": result_from_logs(logs),
            "wall_seconds": round(time.monotonic() - started, 3),
        },
    )


def holder(name, cpu, namespace=NAMESPACE, priority=None):
    spec = {
        "restartPolicy": "Never",
        "terminationGracePeriodSeconds": 0,
        "nodeSelector": {"lab": "vkedu-worker"},
        "containers": [
            {
                "name": "reservation",
                "image": IMAGE,
                "imagePullPolicy": "Never",
                "command": ["python", "-c", "import time; time.sleep(600)"],
                "resources": {
                    "requests": {"cpu": cpu, "memory": "32Mi"},
                    "limits": {"cpu": cpu, "memory": "64Mi"},
                },
            }
        ],
    }
    if priority:
        spec["priorityClassName"] = priority
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": namespace},
        "spec": spec,
    }


def wait_running(name, namespace=NAMESPACE):
    kube(
        [
            "wait",
            "pod/" + name,
            "-n",
            namespace,
            "--for=condition=Ready",
            "--timeout=90s",
        ]
    )


def scheduling_experiment(endpoint):
    memory = json.loads((EVIDENCE / "memory-selection.json").read_text())[
        "selected_limit"
    ]
    apply_manifest("cpu-reservation", holder("cpu-reservation", "1500m"))
    wait_running("cpu-reservation")
    apply_manifest("job-waiting", job("pairs-waiting", endpoint, memory, cpu="1000m"))

    found = False
    for _ in range(60):
        response = kube(
            [
                "get",
                "pods",
                "-n",
                NAMESPACE,
                "-l",
                "job-name=pairs-waiting",
                "-o",
                "json",
            ],
            quiet=True,
        )
        pods = json.loads(response.stdout)["items"]
        if pods:
            conditions = pods[0].get("status", {}).get("conditions", [])
            if any(
                "Insufficient cpu" in item.get("message", "") for item in conditions
            ):
                save_json(EVIDENCE / "waiting-insufficient-cpu.json", pods[0])
                kube(["describe", "pod", pods[0]["metadata"]["name"], "-n", NAMESPACE])
                found = True
                break
        time.sleep(1)
    assert found, "CPU shortage was not observed"
    kube(["delete", "pod", "cpu-reservation", "-n", NAMESPACE])
    pod, _ = wait_job("pairs-waiting")
    assert pod["status"]["phase"] == "Succeeded"

    kube(["apply", "-f", ROOT / "manifests/priorities.yaml"])
    apply_manifest(
        "priority-low", holder("priority-low", "1500m", priority="vkedu-low")
    )
    wait_running("priority-low")
    before = kube(["get", "pod", "priority-low", "-n", NAMESPACE, "-o", "json"])
    save_json(EVIDENCE / "priority-low-before.json", json.loads(before.stdout))
    apply_manifest(
        "job-priority-high",
        job(
            "pairs-priority-high",
            endpoint,
            memory,
            cpu="1500m",
            priority="vkedu-high",
        ),
    )
    pod, _ = wait_job("pairs-priority-high")
    assert pod["status"]["phase"] == "Succeeded"
    events = kube(["get", "events", "-n", NAMESPACE, "-o", "json"])
    event_data = json.loads(events.stdout)
    save_json(EVIDENCE / "priority-events.json", event_data)
    preemptions = [
        item
        for item in event_data["items"]
        if item.get("reason") in ("Preempted", "Preempting")
    ]
    note("Preemption events: " + json.dumps(preemptions, ensure_ascii=False))
    assert preemptions, "Preemption was not observed"
    kube(["get", "pod", "priority-low", "-n", NAMESPACE, "-o", "wide"], check=False)
    kube(["delete", "pod", "priority-low", "-n", NAMESPACE, "--ignore-not-found=true"])


def quota_experiment():
    kube(["apply", "-f", ROOT / "manifests/quota.yaml"])
    apply_manifest(
        "quota-first", holder("quota-first", "300m", namespace="vkedu-quota")
    )
    wait_running("quota-first", namespace="vkedu-quota")
    second = holder("quota-second", "300m", namespace="vkedu-quota")
    path = ROOT / "manifests/quota-second.json"
    save_json(path, second)
    response = kube(["apply", "-f", path], check=False)
    assert response.returncode != 0 and "exceeded quota" in response.stderr
    (EVIDENCE / "quota-rejection.txt").write_text(response.stderr, encoding="utf-8")
    kube(["describe", "resourcequota", "experiment", "-n", "vkedu-quota"])
    kube(["get", "pods", "-n", "vkedu-quota", "-o", "wide"])
    kube(["delete", "pod", "quota-first", "-n", "vkedu-quota"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "stage", choices=["setup", "memory", "parallel", "scheduling", "quota"]
    )
    parser.add_argument("--endpoint")
    args = parser.parse_args()
    EVIDENCE.mkdir(exist_ok=True, parents=True)
    if args.stage == "setup":
        setup()
    elif args.stage == "memory":
        memory_experiment(args.endpoint)
    elif args.stage == "parallel":
        parallel_experiment(args.endpoint)
    elif args.stage == "scheduling":
        scheduling_experiment(args.endpoint)
    else:
        quota_experiment()


if __name__ == "__main__":
    main()
