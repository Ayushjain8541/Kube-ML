#!/usr/bin/env bash
set -euo pipefail
umask 077
export KIND_EXPERIMENTAL_PROVIDER=docker

name=${KIND_CLUSTER_NAME:?set KIND_CLUSTER_NAME to a unique kubeml-* name}
if [[ ! $name =~ ^kubeml-[a-z0-9]+(-[a-z0-9]+)*$ || ${#name} -gt 45 ]]; then
    echo 'KIND_CLUSTER_NAME must be a DNS label starting with kubeml- (max 45 characters)' >&2
    exit 2
fi
state_root=${KIND_STATE_DIR:-${TMPDIR:-/tmp}/kubeml-kind-${UID}}
state=$state_root/$name
config=$state/kubeconfig
owner=$state/owned-cluster
node_image=kindest/node:v1.34.0@sha256:7416a61b42b1662ca6ca89f02028ac133a309a2a30ba309614e8ec94d976dc5a

# Do not provision or delete on a remote Docker context.
if [[ -n ${DOCKER_CONTEXT:-} || -z ${DOCKER_HOST:-} ]]; then
    endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}' "${DOCKER_CONTEXT:-$(docker context show)}")
else
    endpoint=$DOCKER_HOST
fi
if [[ $endpoint != unix://* || $endpoint == *$'\n'* ]]; then
    echo 'kind acceptance requires a local Unix Docker socket' >&2
    exit 2
fi
export DOCKER_HOST=$endpoint
unset DOCKER_CONTEXT
export KUBECONFIG=$config
kubectl_kind() { kubectl --kubeconfig "$config" --context "kind-$name" "$@"; }

daemon_id() {
    local id
    id=$(docker info --format '{{.ID}}') || return
    [[ -n $id && $id != *[[:space:]]* ]] || {
        echo 'cannot establish local Docker daemon identity' >&2
        return 1
    }
    printf '%s\n' "$id"
}

cluster_nodes() {
    docker ps --all --no-trunc --filter "label=io.x-k8s.kind.cluster=$name" --format '{{.Names}} {{.ID}}' | LC_ALL=C sort
}

capture_nodes() {
    local node id extra
    local expected=("$name-control-plane" "$name-worker" "$name-worker2")
    nodes=$(cluster_nodes) || return
    ids=()
    while read -r node id extra; do
        if [[ ${#ids[@]} -ge ${#expected[@]} || $node != "${expected[${#ids[@]}]}" ||
              ! $id =~ ^[a-f0-9]{64}$ || -n $extra ]]; then
            echo "unexpected node identity or membership for $name" >&2
            return 1
        fi
        ids+=("$id")
    done <<<"$nodes"
    [[ ${#ids[@]} == ${#expected[@]} ]] || {
        echo "incomplete node membership for $name" >&2
        return 1
    }
}

ownership_record() { printf '%s\n' "$name" "$endpoint" "$daemon" "$marker_name" "$nodes"; }

kind_config() {
    local role escaped
    # YAML double-quoted scalar: escape the two syntax characters, and keep
    # whitespace, # and quotes in the host path instead of YAML structure.
    escaped=${marker_path//\\/\\\\}
    escaped=${escaped//\"/\\\"}
    printf 'kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes:\n'
    for role in control-plane worker worker; do
        printf -- '- role: %s\n  extraMounts:\n  - hostPath: "%s"\n    containerPath: /run/kubeml-kind-owner\n    readOnly: true\n' "$role" "$escaped"
    done
}

verify_boot_mounts() {
    local id mount
    local format='{{range .Mounts}}{{if eq .Destination "/run/kubeml-kind-owner"}}{{printf "%s %s %t %s\n" .Type .Destination .RW .Source}}{{end}}{{end}}'
    for id in "${ids[@]}"; do
        mount=$(docker inspect --type container --format "$format" "$id") || return
        if [[ $mount != "bind /run/kubeml-kind-owner false $marker_path" ]]; then
            echo "refusing to claim $name: node $id lacks this invocation's read-only bind mount" >&2
            return 1
        fi
    done
}

cleanup_failed_up() {
    local status=$?
    trap - EXIT
    if [[ -f $owner ]]; then
        "$0" down || :
    else
        echo "no verified node ownership for $name; retaining unverified bootstrap resources" >&2
    fi
    exit "$status"
}

case ${1:-} in
    up)
        mkdir -p "$state_root"
        mkdir "$state" # Lock ownership; never adopt or overwrite existing state.
        trap 'rmdir "$state"' EXIT
        daemon=$(daemon_id)
        existing=$(cluster_nodes)
        if [[ -n $existing ]]; then
            echo "refusing to adopt existing kind cluster $name" >&2
            exit 1
        fi
        state_path=$(cd "$state" && pwd -P)
        # kind's Docker provider passes bind mounts in colon-delimited form.
        if [[ $state_path == *:* || $state_path == *[[:cntrl:]]* ]]; then
            echo 'kind state path cannot contain colons or control characters' >&2
            exit 2
        fi
        marker_path=$(mktemp -d "$state_path/owner-mount.XXXXXXXXXX")
        marker_name=${marker_path##*/}
        trap cleanup_failed_up EXIT
        # kind's own failed-bootstrap deletion resolves nodes by name. Do
        # not authorize that path before we can record an exact node set.
        kind_config | kind create cluster --retain --name "$name" --kubeconfig "$config" --image "$node_image" --wait 90s --config=-
        capture_nodes
        verify_boot_mounts
        [[ $(daemon_id) == "$daemon" ]] || { echo 'Docker daemon changed during kind creation' >&2; exit 1; }
        ownership_record > "$owner.new"
        mv -- "$owner.new" "$owner"
        [[ $(kubectl --kubeconfig "$config" config current-context) == "kind-$name" ]]
        kubectl_kind wait --for=condition=Ready --all nodes --timeout=90s
        kubectl_kind label nodes -l '!node-role.kubernetes.io/control-plane' scheduling.kubeml.io/pool=acceptance
        kubectl_kind get storageclass standard
        kind load docker-image --name "$name" kubeml-controller:e2e kubeml-pytorch:e2e kubeml-lora:e2e
        trap - EXIT
        printf 'Owned kind cluster %s; kubeconfig: %s\n' "$name" "$config"
        ;;
    down)
        [[ -f $owner ]] || {
            echo "refusing to delete cluster $name without recorded node ownership" >&2
            exit 1
        }
        record=$(<"$owner")
        marker_name=$(printf '%s\n' "$record" | sed -n '4p')
        if [[ ! $marker_name =~ ^owner-mount\.[[:alnum:]]{10}$ || ! -d $state/$marker_name || -L $state/$marker_name ]]; then
            echo "refusing to delete $name without its recorded boot marker" >&2
            exit 1
        fi
        daemon=$(daemon_id)
        capture_nodes
        [[ $record == "$(ownership_record)" ]] || {
            echo "refusing to delete $name: Docker endpoint, daemon or node set changed" >&2
            exit 1
        }
        # Use the verified immutable IDs, not names or a second kind lookup.
        docker rm --force --volumes "${ids[@]}"
        rmdir -- "$state/$marker_name"
        rm -f -- "$config" "$owner"
        rmdir "$state"
        ;;
    *) echo 'Usage: KIND_CLUSTER_NAME=kubeml-unique hack/kind.sh up|down' >&2; exit 2 ;;
esac
