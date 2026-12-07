#!/usr/bin/env bash
# Exercise kind.sh's destructive decisions without a Docker daemon or kubeconfig.
set -euo pipefail
script=$(cd "$(dirname "$0")" && pwd)/kind.sh
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
mkdir "$scratch/bin" "$scratch/mounts"
export PATH="$scratch/bin:$PATH"
export KIND_CLUSTER_NAME=kubeml-sim KIND_STATE_DIR=$scratch/state DOCKER_HOST=unix:///sandbox/docker.sock
export SIM=$scratch
unset DOCKER_CONTEXT
ids=("$(printf '%064d' 1)" "$(printf '%064d' 2)" "$(printf '%064d' 3)")
printf '%s %s\n' kubeml-sim-control-plane "${ids[0]}" kubeml-sim-worker "${ids[1]}" kubeml-sim-worker2 "${ids[2]}" > "$SIM/new-nodes"
printf '%s %s\n' kubeml-sim-control-plane "$(printf '%064d' 6)" kubeml-sim-worker "$(printf '%064d' 7)" kubeml-sim-worker2 "$(printf '%064d' 8)" > "$SIM/replacement-nodes"
printf 'daemon-original\n' > "$SIM/daemon"
: > "$SIM/nodes"
: > "$SIM/removals"

cat > "$scratch/bin/docker" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
case $1 in
    context)
        [[ "$2" == inspect && "${*: -1}" == replacement ]]
        echo 'unix:///different/docker.sock'
        ;;
    info) cat "$SIM/daemon" ;;
    ps) cat "$SIM/nodes" ;;
    inspect)
        id=${*: -1}
        [[ $id =~ ^[a-f0-9]{64}$ ]]
        if [[ -f "$SIM/mounts/$id" ]]; then cat "$SIM/mounts/$id"; fi
        ;;
    rm) printf '%s\n' "$*" >> "$SIM/removals"; : > "$SIM/nodes" ;;
    *) echo "unexpected simulated docker command: $1" >&2; exit 2 ;;
esac
EOF
cat > "$scratch/bin/kind" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
case $1 in
    get) [[ "$2" == clusters ]] ;;
    create)
        cat > "$SIM/create-config"
        cp "$SIM/new-nodes" "$SIM/nodes"
        source=$(awk '/hostPath:/ {sub(/^[^:]*: "/, ""); sub(/"$/, ""); print; exit}' "$SIM/create-config")
        dest=$(awk '/containerPath:/ {sub(/^[^:]*: /, ""); print; exit}' "$SIM/create-config")
        rw=true
        if [[ $(grep -c 'readOnly: true' "$SIM/create-config") == 3 ]]; then rw=false; fi
        case ${SIM_BOOT_MOUNTS:-current} in
            foreign)
                # kind succeeded, but PS will now report entirely new IDs
                # with the same names and a marker from an unrelated boot.
                cp "$SIM/replacement-nodes" "$SIM/nodes"
                source=$SIM/other-invocation; dest=/run/kubeml-kind-owner; rw=false ;;
            writable) rw=true ;;
            wrong-destination) dest=/run/unrelated ;;
        esac
        while read -r node id; do
            if [[ ${SIM_BOOT_MOUNTS:-current} == missing && $node == kubeml-sim-worker2 ]]; then
                : > "$SIM/mounts/$id"
                continue
            fi
            if [[ -n $source ]]; then
                printf 'bind %s %s %s\n' "$dest" "$rw" "$source" > "$SIM/mounts/$id"
            else
                : > "$SIM/mounts/$id"
            fi
        done < "$SIM/nodes"
        if [[ ${SIM_PARTIAL:-0} == 1 ]]; then
            # A failed create is not authorized to delete by cluster name.
            if [[ " $* " != *' --retain '* ]]; then
                printf 'kind auto-cleanup by name\n' >> "$SIM/removals"
            fi
            exit 1
        fi
        touch "$KUBECONFIG"
        ;;
    load) ;;
    delete) printf '%s\n' "kind delete by name" >> "$SIM/removals"; : > "$SIM/nodes" ;;
    *) echo "unexpected simulated kind command: $1" >&2; exit 2 ;;
esac
EOF
cat > "$scratch/bin/kubectl" <<'EOF'
#!/usr/bin/env bash
if [[ " $* " == *' config current-context '* ]]; then
    echo "kind-$KIND_CLUSTER_NAME"
fi
EOF
chmod +x "$scratch/bin/"*

refuses() {
    local scenario=$1
    shift
    if "$@" >"$SIM/refusal.log" 2>&1 || [[ -s "$SIM/removals" ]]; then
        echo "$scenario: unexpected success or destructive command" >&2
        cat "$SIM/removals" >&2
        exit 1
    fi
    printf 'PASS: refused %s without destructive calls\n' "$scenario"
}

for mode in foreign missing writable wrong-destination; do
    pre_capture=$scratch/before-capture-$mode
    refuses "$mode mount before ownership capture" env KIND_STATE_DIR="$pre_capture" SIM_BOOT_MOUNTS="$mode" "$script" up
    refuses "down after $mode mount" env KIND_STATE_DIR="$pre_capture" "$script" down
    if [[ $mode == foreign ]]; then cmp "$SIM/replacement-nodes" "$SIM/nodes"; fi
    : > "$SIM/nodes"
done

"$script" up
# Same kind labels and names, but a node now refers to a different container.
printf '%s %s\n' kubeml-sim-control-plane "$(printf '%064d' 4)" kubeml-sim-worker "${ids[1]}" kubeml-sim-worker2 "${ids[2]}" > "$SIM/nodes"
refuses 'same-name replacement' "$script" down
cp "$SIM/replacement-nodes" "$SIM/nodes"
refuses 'cluster name reused by three new containers' "$script" down
cp "$SIM/new-nodes" "$SIM/nodes"
printf '%s %s\n' kubeml-sim-worker3 "$(printf '%064d' 5)" >> "$SIM/nodes"
refuses 'extra kind node' "$script" down
cp "$SIM/new-nodes" "$SIM/nodes"
printf 'daemon-replaced\n' > "$SIM/daemon"
refuses 'different daemon at the original socket' "$script" down
printf 'daemon-original\n' > "$SIM/daemon"
refuses 'moved Docker socket' env DOCKER_HOST=unix:///different/docker.sock "$script" down
refuses 'moved named Docker context' env DOCKER_CONTEXT=replacement "$script" down
"$script" down
expected="rm --force --volumes ${ids[*]}"
[[ $(<"$SIM/removals") == "$expected" && ! -e "$KIND_STATE_DIR/$KIND_CLUSTER_NAME" ]]
printf 'PASS: normal shutdown used only the three captured full IDs\n'

: > "$SIM/removals"
refuses 'partially provisioned, unverified nodes' env SIM_PARTIAL=1 "$script" up
refuses 'down after unverified startup' "$script" down
[[ -s "$SIM/nodes" ]]
