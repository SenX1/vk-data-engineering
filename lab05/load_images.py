import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent
IMAGES = ["vkedu-pairs:lab05", "vkedu-rustfs:lab05", "alpine:3.21"]


def main():
    archive = ROOT / "tools/workload-images.tar"
    archive.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["docker", "save", "-o", str(archive), *IMAGES], check=True)

    for node in ["vkedu-control-plane", "vkedu-worker"]:
        with archive.open("rb") as source:
            result = subprocess.run(
                [
                    "docker",
                    "exec",
                    "--privileged",
                    "-i",
                    node,
                    "ctr",
                    "--namespace=k8s.io",
                    "images",
                    "import",
                    "--platform",
                    "linux/amd64",
                    "--digests",
                    "-",
                ],
                stdin=source,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        if result.returncode:
            raise RuntimeError(result.stderr.decode("utf-8", errors="replace"))
        print("Imported local images into", node, flush=True)


if __name__ == "__main__":
    main()
