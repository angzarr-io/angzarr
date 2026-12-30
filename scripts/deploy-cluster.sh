#!/usr/bin/env bash
# The test cluster of distributed mode: one kind node, `angzarr-deploy`, or as
# DEPLOY_CLUSTER names it when it is made, on podman or docker, on a network of its own. Its kubeconfig is target/deploy/kubeconfig;
# the user's ~/.kube/config is neither read nor written.
#
#   scripts/deploy-cluster.sh <engine> up
#   scripts/deploy-cluster.sh <engine> load <image>...    from the engine's images
#   scripts/deploy-cluster.sh <engine> down               all that `up` made
#   scripts/deploy-cluster.sh <engine> run <command>...   with KUBECONFIG set
#   scripts/deploy-cluster.sh <engine> at <node port>     its address on this machine
#   scripts/deploy-cluster.sh <engine> kill <component> [pod] [container]
#                                                         the shop's: SIGKILL to its pods, or to the one,
#                                                         or to that container of them; "" is every pod
#   scripts/deploy-cluster.sh <engine> hang <component> [pod] [container]
#                                                         the same with SIGSTOP: they stand still
set -euo pipefail
cd "$(dirname "$0")/.."
engine=$1 command=$2
shift 2

# The node of kind 0.31, which later kinds take too. Kubernetes 1.36, for its
# MutatingAdmissionPolicy, needs kind 0.32 or later: 0.31 loads no image into it.
node=docker.io/kindest/node:v1.35.0@sha256:452d707d4862f52530247495d180205e029056831160e22870e37e3f6c1ac31f
state=$PWD/target/deploy
export KUBECONFIG=$state/kubeconfig
# The engine on which this worktree's cluster is, and its name, from before it is made
# until all of it is gone.
on=$(cat "$state/engine" 2> /dev/null || true)
name=$(cat "$state/name" 2> /dev/null || echo "${DEPLOY_CLUSTER:-angzarr-deploy}")
case "$command" in
    down) engine=${on:-$engine} ;;
    load | run | at | kill | hang)
        [ -n "$on" ] || { echo "No cluster of this worktree is up: run 'just deploy::up'." >&2; exit 1; }
        [ "$on" = "$engine" ] || { echo "The cluster is on $on, and this was asked with $engine: set CONTAINER_ENGINE=$on." >&2; exit 1; }
        ;;
esac
export KIND_EXPERIMENTAL_PROVIDER=$engine
export KIND_EXPERIMENTAL_PODMAN_NETWORK=$name KIND_EXPERIMENTAL_DOCKER_NETWORK=$name
# The kernel's own overlay in a rootless node too, not fuse-overlayfs, for which the
# node's containerd unpacks no archive. Rootless needs Linux 5.13 for it.
export KIND_EXPERIMENTAL_CONTAINERD_SNAPSHOTTER=overlayfs
export CONTAINERS_CONF_OVERRIDE=$PWD/deploy/cluster/containers.conf
# A shell without a login session, as an agent's or a service's, names neither.
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}
export DBUS_SESSION_BUS_ADDRESS=${DBUS_SESSION_BUS_ADDRESS:-unix:path=$XDG_RUNTIME_DIR/bus}

there() { kind get clusters 2> /dev/null | grep -qxF "$name"; }

case "$command" in
    up)
        scripts/deploy-check.sh "$engine"
        [ -z "$on" ] || { echo "This worktree's cluster is there already, on $on: 'just deploy::down' removes it." >&2; exit 1; }
        ! there || { echo "Another worktree's cluster $name is up on $engine; one runs at a time." >&2; exit 1; }
        mkdir -p "$state"
        echo "$engine" > "$state/engine"
        echo "$name" > "$state/name"
        kind create cluster --name "$name" --image "$node" --config deploy/cluster/kind.yaml --kubeconfig "$KUBECONFIG" --wait 180s \
            || { "$0" "$engine" down; exit 1; }
        ;;
    load)
        # By archive: `kind load docker-image` calls docker, whatever the provider.
        for image; do
            "$engine" image inspect "$image" > /dev/null 2>&1 || "$engine" pull "$image"
            rm -f "$state/image.tar"
            "$engine" save --output "$state/image.tar" "$image"
            kind load image-archive "$state/image.tar" --name "$name"
        done
        rm -f "$state/image.tar"
        ;;
    down)
        if [ -z "$on" ]; then
            ! there || { echo "The cluster $name on $engine is another worktree's: take it down there, or by 'kind delete cluster --name $name'." >&2; exit 1; }
            echo "no cluster of this worktree is up"
            exit 0
        fi
        # Its node's volume goes with it.
        kind delete cluster --name "$name" --kubeconfig "$KUBECONFIG"
        if "$engine" network inspect "$name" > /dev/null 2>&1; then "$engine" network rm "$name"; fi
        rm -rf "$state"
        ;;
    run) exec "$@" ;;
    at) "$engine" port "$name-control-plane" "$1/tcp" ;;
    kill | hang)
        signal=KILL
        [ "$command" = kill ] || signal=STOP
        # From the node: Kubernetes itself has a program told first, by SIGTERM.
        "$engine" exec "$name-control-plane" sh -euc '
            for pod in $(crictl pods --quiet --state ready --namespace shop --label "app.kubernetes.io/name=$1" ${2:+--name "^$2\$"}); do
                for container in $(crictl ps --quiet --pod "$pod" ${3:+--name "^$3\$"}); do
                    pids="${pids:-} $(crictl inspect --output go-template --template "{{.info.pid}}" "$container")"
                done
            done
            kill -"$0" $pids' "$signal" "$@"
        ;;
    *)
        echo "$command is none of up, load, down, run, at, kill and hang" >&2
        exit 2
        ;;
esac
