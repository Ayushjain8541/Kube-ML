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
node_image=kindest/node:v1.34.0@sha256:7416a61b42b1662ca6ca89f02028ac133a309a2a30ba309614e8ec94d976dc5a

# Do not provision or delete on a remote Docker context.
endpoint=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}' "$(docker context show)")}
if [[ $endpoint != unix://* ]]; then
    echo 'kind acceptance requires a local Unix Docker socket' >&2
    exit 2
fi
export DOCKER_HOST=$endpoint
unset DOCKER_CONTEXT
export KUBECONFIG=$config
kubectl_kind() { kubectl --kubeconfig "$config" --context "kind-$name" "$@"; }

case ${1:-} in
    up)
        mkdir -p "$state_root"
        mkdir "$state" # Lock ownership; never adopt or overwrite existing state.
        trap 'rmdir "$state"' EXIT
        clusters=$(kind get clusters)
        if grep -Fxq "$name" <<<"$clusters"; then
            echo "refusing to adopt existing kind cluster $name" >&2
            exit 1
        fi
        printf '%s\n' "$name" > "$state/owned-cluster"
        trap '"$0" down' EXIT
        kind create cluster --name "$name" --kubeconfig "$config" --image "$node_image" --wait 90s --config=- <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
- role: worker
- role: worker
EOF
        [[ $(kubectl --kubeconfig "$config" config current-context) == "kind-$name" ]]
        kubectl_kind wait --for=condition=Ready --all nodes --timeout=90s
        kubectl_kind label nodes -l '!node-role.kubernetes.io/control-plane' scheduling.kubeml.io/pool=acceptance
        kubectl_kind get storageclass standard
        kind load docker-image --name "$name" kubeml-controller:e2e kubeml-pytorch:e2e kubeml-lora:e2e
        trap - EXIT
        printf 'Owned kind cluster %s; kubeconfig: %s\n' "$name" "$config"
        ;;
    down)
        [[ -f "$state/owned-cluster" && $(<"$state/owned-cluster") == "$name" ]] || {
            echo "refusing to delete cluster $name without this harness's ownership marker" >&2
            exit 1
        }
        kind delete cluster --name "$name" --kubeconfig "$config"
        rm -f -- "$config" "$state/owned-cluster"
        rmdir "$state"
        ;;
    *) echo 'Usage: KIND_CLUSTER_NAME=kubeml-unique hack/kind.sh up|down' >&2; exit 2 ;;
esac
