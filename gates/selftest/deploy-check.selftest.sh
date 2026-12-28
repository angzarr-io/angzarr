#!/usr/bin/env bash
# What a machine lacks for the test cluster (scripts/deploy-check.sh), on a copy of
# what it reads. Why: each lack is one that this machine does not have, so nothing
# but this sees that it is said, and that a machine with none is let through.
set -euo pipefail
top=$(cd "$(dirname "$0")/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL deploy-check self-test: $*" >&2; exit 1; }

# The programs, answering as a rootless machine's do.
mkdir "$tmp/bin"
for tool in podman docker kind kubectl; do printf '#!/bin/sh\n' > "$tmp/bin/$tool"; done
printf '#!/bin/sh\necho "[name=seccomp name=rootless]"\n' > "$tmp/bin/docker"
printf '#!/bin/sh\n[ "$1" = -un ] && echo someone || echo 1000\n' > "$tmp/bin/id"
chmod +x "$tmp"/bin/*
export PATH=$tmp/bin:$PATH
unset XDG_RUNTIME_DIR

machine() {
    rm -rf "$tmp/root"
    slice=$tmp/root/sys/fs/cgroup/user.slice/user-1000.slice
    mkdir -p "$slice/user@1000.service" "$tmp/root/sys/module/nf_tables" \
        "$tmp/root/run/user/1000" "$tmp/root/proc/sys/fs/inotify"
    echo "cpuset cpu io memory pids" | tee "$slice/user@1000.service/cgroup.controllers" > "$tmp/root/sys/fs/cgroup/cgroup.controllers"
    echo 65536 > "$slice/pids.max"
    printf 'nodev\tsysfs\nnodev\toverlay\n' > "$tmp/root/proc/filesystems"
    echo 1024 > "$tmp/root/proc/sys/fs/inotify/max_user_instances"
    : > "$tmp/root/run/user/1000/bus"
}
check() { "$top/scripts/deploy-check.sh" "$1" "$tmp/root" 2>&1; }
# lacks <engine> <what it must say>: refused, with one sentence, that one.
lacks() {
    local said
    if said=$(check "$1"); then fail "$1: passed without: $2"; fi
    [[ $said == *"$2"* ]] || fail "$1: '$2' is not in: $said"
    [ "$(grep -cE '^(The|A|This|systemd|Docker|CONTAINER)' <<< "$said")" = 1 ] || fail "$1: more than '$2' is lacking: $said"
    machine
}

machine
for engine in podman docker; do
    said=$(check $engine) || fail "$engine: a machine that lacks nothing is refused: $said"
    [ -z "$said" ] || fail "$engine: a machine that lacks nothing is told: $said"
    echo "cpuset memory" > "$slice/user@1000.service/cgroup.controllers"
    lacks $engine "does not delegate these cgroup controllers to this user: cpu pids."
    echo 2048 > "$slice/pids.max"
    lacks $engine "may run 2048 processes"
    rm "$tmp/root/sys/fs/cgroup/cgroup.controllers"
    lacks $engine "needs v2 alone"
    rm -r "$tmp/root/run/user"
    lacks $engine "/run/user/1000 (XDG_RUNTIME_DIR) does not exist"
    rmdir "$tmp/root/sys/module/nf_tables"
    lacks $engine "neither nf_tables nor iptable_nat"
    echo "nodev sysfs" > "$tmp/root/proc/filesystems"
    lacks $engine "no overlay filesystem"
    echo 128 > "$tmp/root/proc/sys/fs/inotify/max_user_instances"
    lacks $engine "128 inotify instances"
done
rm "$tmp/root/run/user/1000/bus"
lacks podman "/run/user/1000/bus, does not exist"
rm "$slice/pids.max"
check docker > /dev/null || fail "a slice without a limit is refused"
printf '#!/bin/sh\nexit 1\n' > "$tmp/bin/docker"
lacks docker "daemon does not answer"
lacks nerdctl "must be podman or docker"

echo "ok   deploy-check self-test"
