"""Mount controllers omitted by Docker Desktop in nested kind nodes."""

import subprocess


SCRIPT = """
set -eu
missing=''
for controller in $(cut -d: -f2 /proc/self/cgroup | tr ',' '\n'); do
    case "$controller" in name=*|'') continue ;; esac
    if ! mountpoint -q "/sys/fs/cgroup/$controller"; then
        missing="$missing $controller"
    fi
done
if [ -n "$missing" ]; then
    mount -o remount,rw /sys/fs/cgroup
    for controller in $missing; do
        mkdir -p "/sys/fs/cgroup/$controller"
        mount -t cgroup -o "$controller" cgroup "/sys/fs/cgroup/$controller"
        echo "Mounted $controller"
    done
    mount -o remount,ro /sys/fs/cgroup
fi
"""


if __name__ == "__main__":
    for node in ("vkedu-control-plane", "vkedu-worker"):
        subprocess.run(["docker", "exec", node, "sh", "-c", SCRIPT], check=True)
