#!/usr/bin/env bash
set -euo pipefail
umask 077

usage() { echo 'Usage: hack/release-check.sh MAJOR.MINOR.PATCH' >&2; exit 2; }
[[ $# == 1 && $1 =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || usage
version=$1
cd "$(dirname "$0")/.."
root=$PWD
python=${PYTHON:-python3}
go=${GO:-go}
components=${RELEASE_COMPONENTS:-all}
case $components in all|packages|images) ;; *) usage ;; esac
prefix=ghcr.io/ayushjain8541/kube-ml
out=${RELEASE_OUTPUT_DIR:-$root/dist/v$version}
[[ $out = /* ]] || out=$root/$out
mkdir -p "$(dirname "$out")"
mkdir "$out" # Do not adopt or overwrite artifacts from another build.
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
source_name=kubeml-$version
source_archive=$scratch/$source_name.tar.gz

if [[ -n ${RELEASE_SOURCE_MANIFEST:-} ]]; then
    # Local only: a deliberate file list, not an archive of arbitrary untracked files.
    [[ -z ${RELEASE_SOURCE_REF:-} ]]
    revision=$("$python" hack/release-artifacts.py source "$version" "$RELEASE_SOURCE_MANIFEST" "$source_archive")
else
    ref=${RELEASE_SOURCE_REF:-HEAD}
    revision=$(git rev-parse --verify "$ref^{commit}")
    git archive --prefix="$source_name/" "$revision" | gzip -n > "$source_archive"
fi

tar -xzf "$source_archive" -C "$scratch"
cd "$scratch/$source_name"
"$python" hack/release-artifacts.py metadata "$version" "$prefix"

stage_packages() {
    cp "$source_archive" "$out/"
    local chart=$out/kubeml-$version.tgz platform system arch binary native
    helm lint charts/kubeml --strict -f charts/kubeml/ci/pool-values.yaml
    helm package charts/kubeml --destination "$out"
    helm template kubeml "$chart" --namespace kubeml --include-crds --kube-version 1.34.0 \
        -f charts/kubeml/ci/pool-values.yaml > "$scratch/install.yaml"
    grep -Fq "image: \"$prefix-controller:$version\"" "$scratch/install.yaml"
    grep -Fxq 'kind: ValidatingAdmissionPolicy' "$scratch/install.yaml"
    grep -Fxq 'kind: ValidatingAdmissionPolicyBinding' "$scratch/install.yaml"
    grep -Fxq '  name: trainingjobs.scheduling.kubeml.io' "$scratch/install.yaml"
    grep -Fxq '  name: trainingqueues.scheduling.kubeml.io' "$scratch/install.yaml"
    helm template kubeml "$chart" --namespace kubeml --kube-version 1.34.0 \
        -f charts/kubeml/ci/pool-values.yaml \
        --set metrics.inCluster.enabled=true,metrics.inCluster.tlsSecretName=metrics-tls > "$scratch/mtls.yaml"
    grep -Fxq 'kind: Service' "$scratch/mtls.yaml"
    grep -Fq 'secretName: "metrics-tls"' "$scratch/mtls.yaml"
    (
        cd python
        "$python" -c 'import sys; from setuptools.build_meta import build_wheel; build_wheel(sys.argv[1])' "$out"
    )
    "$python" hack/release-artifacts.py wheel "$version" "$out/kubeml-$version-py3-none-any.whl"
    native=$("$go" env GOHOSTOS GOHOSTARCH | paste -sd / -)
    for platform in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64; do
        system=${platform%/*}
        arch=${platform#*/}
        binary=$scratch/$system-$arch/kubeml
        mkdir -p "$(dirname "$binary")"
        CGO_ENABLED=0 GOOS=$system GOARCH=$arch "$go" build -trimpath -buildvcs=false \
            -ldflags "-X kubeml.dev/scheduler/internal/cli.version=$version" -o "$binary" ./cmd/kubeml
        "$go" version -m "$binary" > "$scratch/binary-metadata"
        grep -Fq "GOOS=$system" "$scratch/binary-metadata"
        grep -Fq "GOARCH=$arch" "$scratch/binary-metadata"
        if [[ $platform == "$native" ]]; then
            [[ $("$binary" version) == "$version" ]]
        fi
        tar -czf "$out/kubeml-$version-$system-$arch.tar.gz" -C "$(dirname "$binary")" kubeml
    done
}

stage_images() {
    local endpoint platform arch component image dockerfile archive
    local -a bases
    local go_base=golang:1.25.11=docker-image://docker.io/library/golang@sha256:f188e8c16ea47a8b22d2bdcf6d9bcd07b63ea7876c199749c07bf31e0ab33bad
    local controller_base=gcr.io/distroless/static-debian12:nonroot=docker-image://gcr.io/distroless/static-debian12@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
    local trainer_base=python:3.11-slim=docker-image://docker.io/library/python@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34
    if [[ -n ${DOCKER_CONTEXT:-} || -z ${DOCKER_HOST:-} ]]; then
        endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}' "${DOCKER_CONTEXT:-$(docker context show)}")
    else
        endpoint=$DOCKER_HOST
    fi
    [[ $endpoint == unix://* && $endpoint != *$'\n'* ]] || { echo 'Release staging needs local Docker' >&2; return 2; }
    export DOCKER_HOST=$endpoint
    unset DOCKER_CONTEXT
    platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
    case $platform in linux/amd64|linux/arm64) ;; *) printf 'Unsupported native OCI platform: %s\n' "$platform" >&2; return 2 ;; esac
    arch=${platform#*/}
    # The pinned OCI indexes are the bases resolved by the frozen CPU builds.
    printf '%s\n' "$go_base" "$controller_base" "$trainer_base" > "$out/BUILD-BASES"
    for component in controller pytorch lora; do
        if [[ $component == controller ]]; then
            dockerfile=Dockerfile
            bases=(--build-context "$go_base" --build-context "$controller_base")
        else
            dockerfile=examples/$component/Dockerfile
            bases=(--build-context "$trainer_base")
        fi
        image=$prefix-$component:$version-linux-$arch
        archive=$out/$component-$version-linux-$arch.oci.tar.gz
        docker build --platform "$platform" "${bases[@]}" -f "$dockerfile" -t "$image" \
            --label "org.opencontainers.image.version=$version" \
            --label 'org.opencontainers.image.source=https://github.com/Ayushjain8541/Kube-ML' \
            --label "org.opencontainers.image.revision=$revision" .
        docker save "$image" | gzip -n > "$archive"
        "$python" hack/release-artifacts.py image "$version" "$archive" "$arch" "$image" "$revision"
    done
}

if [[ $components != images ]]; then stage_packages; fi
if [[ $components != packages ]]; then stage_images; fi
printf '%s\n' "$revision" > "$out/SOURCE-REVISION"
(
    cd "$out"
    shasum -a 256 -- * > "$scratch/SHA256SUMS"
    mv "$scratch/SHA256SUMS" SHA256SUMS
    shasum -a 256 -c SHA256SUMS
)
printf 'Verified staged %s for KubeML %s in %s (no publication)\n' "$components" "$version" "$out"
