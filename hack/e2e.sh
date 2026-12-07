#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
root=$PWD

# Also provide the image preparation command for fresh benchmark clusters.
images() {
    local endpoint
    if [[ -n ${DOCKER_CONTEXT:-} || -z ${DOCKER_HOST:-} ]]; then
        endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}' "${DOCKER_CONTEXT:-$(docker context show)}")
    else
        endpoint=$DOCKER_HOST
    fi
    if [[ $endpoint != unix://* || $endpoint == *$'\n'* ]]; then
        echo 'kind acceptance requires a local Unix Docker socket' >&2
        return 2
    fi
    export DOCKER_HOST=$endpoint
    unset DOCKER_CONTEXT
    docker build -t kubeml-controller:e2e .
    docker build -f examples/pytorch/Dockerfile -t kubeml-pytorch:e2e .
    docker build -f examples/lora/Dockerfile -t kubeml-lora:e2e .
}

if [[ ${1:-} == images ]]; then
    [[ $# == 1 ]]
    images
    exit
fi
if [[ $# != 0 ]]; then
    echo 'Usage: hack/e2e.sh [images]' >&2
    exit 2
fi

case ${NEGATIVE_CONTROL:-} in
    ''|disable-fallback) ;;
    *) echo 'NEGATIVE_CONTROL must be empty or disable-fallback' >&2; exit 2 ;;
esac
selector=${TEST:-^TestKind}
state_root=${KIND_STATE_DIR:-${TMPDIR:-/tmp}/kubeml-kind-${UID}}
export KIND_CLUSTER_NAME=${KIND_CLUSTER_NAME:-kubeml-e2e-$(date +%s)-$$-$RANDOM}
export KUBEML_E2E_CONTEXT=kind-$KIND_CLUSTER_NAME
export KUBEML_E2E_KUBECONFIG=$state_root/$KIND_CLUSTER_NAME/kubeconfig
export KUBECONFIG=$KUBEML_E2E_KUBECONFIG
export KUBEML_E2E_ROOT=$root
export KUBEML_E2E_ARTIFACTS=${E2E_ARTIFACTS:-$state_root/artifacts/$KIND_CLUSTER_NAME}
mkdir -p "$KUBEML_E2E_ARTIFACTS"
KUBEML_E2E_ARTIFACTS=$(cd "$KUBEML_E2E_ARTIFACTS" && pwd)

if [[ ${E2E_SKIP_BUILD:-0} != 1 ]]; then
    images 2>&1 | tee "$KUBEML_E2E_ARTIFACTS/images.log"
fi
# Use a private scratch directory; neither CLI nor kubeconfig is archived.
scratch=$(mktemp -d)
cluster_owned=0
cleanup() {
    local status=$?
    trap - EXIT
    if ((cluster_owned)); then
        hack/kind.sh down 2>&1 | tee "$KUBEML_E2E_ARTIFACTS/teardown.log" || status=1
    fi
    rm -rf -- "$scratch"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
export KUBEML_E2E_CLI=$scratch/kubeml
"${GO:-go}" build -o "$KUBEML_E2E_CLI" ./cmd/kubeml
# Run creation in the current shell's foreground with no pipe/subshell around
# the ownership assignment, so a partial failure cannot adopt an older cluster.
if hack/kind.sh up >"$KUBEML_E2E_ARTIFACTS/bootstrap.log" 2>&1; then
    cluster_owned=1
    cat "$KUBEML_E2E_ARTIFACTS/bootstrap.log"
else
    cat "$KUBEML_E2E_ARTIFACTS/bootstrap.log"
    exit 1
fi
"${GO:-go}" test -tags=e2e -count=1 -v -timeout=15m ./test/e2e -run "$selector" 2>&1 | tee "$KUBEML_E2E_ARTIFACTS/tests.log"
# A misspelled filter is not successful verification.
if ! grep -Eq '^=== RUN +TestKind' "$KUBEML_E2E_ARTIFACTS/tests.log"; then
    echo "no kind test matched TEST=$selector" >&2
    exit 1
fi
