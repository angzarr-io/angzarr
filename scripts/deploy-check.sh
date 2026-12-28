#!/usr/bin/env bash
# `just deploy::check`: what this machine lacks for a Kubernetes cluster in
# containers (kind), a sentence for each with what mends it. What needs root is for
# the machine's owner: nothing is changed here. Silent, and 0, when nothing lacks.
#
# Why: kind itself says of all of these only that its node did not come up, after
# minutes.
#
#   scripts/deploy-check.sh <engine> [<root>]   <root>: where /sys, /proc and /run
#                                               are looked for (its self-test)
set -euo pipefail
engine=$1 root=${2:-}
lacks=0
lack() { echo "$*" >&2; lacks=1; }

case "$engine" in
    podman | docker) ;;
    *) lack "CONTAINER_ENGINE is '$engine'; it must be podman or docker."; exit 1 ;;
esac
for tool in "$engine" kind kubectl; do
    command -v "$tool" > /dev/null || lack "The program '$tool' is not on PATH."
done

uid=$(id -u)
runtime=${XDG_RUNTIME_DIR:-/run/user/$uid}
rootless=
if [ "$engine" = podman ]; then
    [ "$uid" = 0 ] || rootless=1
elif command -v docker > /dev/null; then
    options=$(docker info --format '{{.SecurityOptions}}' 2> /dev/null) \
        || lack "Docker's daemon does not answer 'docker info': it is not running, or this user may not reach it."
    case "${options:-}" in *rootless*) rootless=1 ;; esac
fi

if [ ! -e "$root/sys/fs/cgroup/cgroup.controllers" ]; then
    lack "The kernel runs cgroup v1 or a mix of both; a cluster needs v2 alone. The owner adds systemd.unified_cgroup_hierarchy=1 to the kernel's command line."
elif [ -n "$rootless" ]; then
    user=$root/sys/fs/cgroup/user.slice/user-$uid.slice
    given=" $(cat "$user/user@$uid.service/cgroup.controllers" 2> /dev/null || true) "
    missing=
    for controller in cpu cpuset memory pids; do
        [[ $given == *" $controller "* ]] || missing+=" $controller"
    done
    [ -z "$missing" ] || lack "systemd does not delegate these cgroup controllers to this user:$missing. The owner runs:
  sudo mkdir -p /etc/systemd/system/user@.service.d && printf '[Service]\nDelegate=cpu cpuset io memory pids\n' | sudo tee /etc/systemd/system/user@.service.d/delegate.conf && sudo systemctl daemon-reload
and logs in again."
    most=$(cat "$user/pids.max" 2> /dev/null || echo max)
    [ "$most" = max ] || [ "$most" -ge 16384 ] || lack "This user may run $most processes and threads; the pods of a cluster need 16384 and more. The owner runs:
  sudo systemctl set-property user-$uid.slice TasksMax=65536"
fi

if [ -n "$rootless" ] && [ ! -d "$root$runtime" ]; then
    lack "The user's runtime directory $runtime (XDG_RUNTIME_DIR) does not exist: this user has no login session. The owner runs: sudo loginctl enable-linger $(id -un)"
elif [ "$engine" = podman ] && [ -n "$rootless" ] && [ ! -e "$root$runtime/bus" ]; then
    lack "systemd's bus for this user, $runtime/bus, does not exist: podman asks it for the cgroups of its containers. The owner installs dbus-user-session, and the user logs in again."
fi

# A rootless engine cannot load what its containers ask of the kernel.
if [ -n "$rootless" ] && [ ! -d "$root/sys/module/nf_tables" ] && [ ! -d "$root/sys/module/iptable_nat" ]; then
    lack "The kernel has neither nf_tables nor iptable_nat loaded, by which a node finds a Service's pods. The owner runs: sudo modprobe -a nf_tables nft_chain_nat nft_compat"
fi
[ -z "$rootless" ] || grep -qw overlay "$root/proc/filesystems" \
    || lack "The kernel has no overlay filesystem loaded, on which a node keeps its images. The owner runs: sudo modprobe overlay"

instances=$(cat "$root/proc/sys/fs/inotify/max_user_instances")
[ "$instances" -ge 256 ] || lack "A user may have $instances inotify instances; a node and its pods need 256 and more, or they end with 'too many open files'. The owner runs: sudo sysctl fs.inotify.max_user_instances=1024"

exit "$lacks"
