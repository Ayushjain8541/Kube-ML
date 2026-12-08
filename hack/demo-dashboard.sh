#!/usr/bin/env bash
# Local demo only. Keep all three listeners bound to Linux guest loopback.
set -euo pipefail

[[ $# == 3 ]] || { echo 'Usage: hack/demo-dashboard.sh KUBECONFIG KIND-CONTEXT NAMESPACE' >&2; exit 2; }
config=$1 context=$2 ns=$3
[[ $config = /*/kubeconfig && $context == kind-kubeml-* && $ns =~ ^[a-z0-9-]+$ ]]
owner_file=$(dirname "$config")/owned-cluster
read -r owner < "$owner_file"
[[ $context == "kind-$owner" ]]
cd "$(dirname "$0")/.."
root=$PWD
prom_image=prom/prometheus:v3.5.0
grafana_image=grafana/grafana:12.3.0
kube=(kubectl --kubeconfig "$config" --context "$context" -n "$ns")
leader=$("${kube[@]}" get configmap kubeml-ledger -o jsonpath='{.data.state\.json}' | python3 -c '
import json, sys
from json import JSONDecodeError
try:
    state = json.load(sys.stdin)
    assert state["epoch"]["number"] > 0
    print(state["epoch"]["leader"])
except (JSONDecodeError, KeyError, AssertionError):
    raise SystemExit("no active KubeML writer epoch")
')
# The ledger writer identity is <pod hostname>/<process UUID>.
controller_pod=$("${kube[@]}" get pod -l app.kubernetes.io/name=kubeml-controller -o name |
    while IFS= read -r pod; do
        case $leader in "${pod#pod/}/"*) printf '%s\n' "$pod" ;; esac
    done)
[[ $controller_pod && $controller_pod != *$'\n'* ]] || { echo 'Cannot identify exactly one leader Pod' >&2; exit 1; }
if [[ -n ${DOCKER_CONTEXT:-} || -z ${DOCKER_HOST:-} ]]; then
    socket=$(docker context inspect --format '{{.Endpoints.docker.Host}}' "${DOCKER_CONTEXT:-$(docker context show)}")
else
    socket=$DOCKER_HOST
fi
[[ $socket == unix://* && $socket != *$'\n'* ]]
export DOCKER_HOST=$socket
unset DOCKER_CONTEXT
# Intentionally do not pull images, log in or modify the Docker context.
docker image inspect "$prom_image" "$grafana_image" >/dev/null
scratch=$(mktemp -d)
prom= grafana= forward=
cleanup() {
    trap - EXIT
    if [[ -n $forward ]]; then kill "$forward" 2>/dev/null || :; wait "$forward" 2>/dev/null || :; fi
    if [[ -n $grafana ]]; then docker rm -fv "$grafana" >/dev/null || :; fi
    if [[ -n $prom ]]; then docker rm -fv "$prom" >/dev/null || :; fi
    rm -rf -- "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
umask 022
mkdir -p "$scratch/dashboards"
cp "$root/deploy/grafana/kubeml.json" "$scratch/dashboards/kubeml.json"
cat > "$scratch/prometheus.yml" <<'YAML'
global:
  scrape_interval: 2s
scrape_configs:
- job_name: kubeml-demo
  static_configs:
  - targets: ['127.0.0.1:18080']
YAML
cat > "$scratch/datasource.yaml" <<'YAML'
apiVersion: 1
datasources:
- name: KubeML live CPU
  uid: kubeml-live-cpu
  type: prometheus
  url: http://127.0.0.1:19090
  access: proxy
  isDefault: true
  editable: false
  jsonData:
    timeInterval: 2s
YAML
cat > "$scratch/dashboard.yaml" <<'YAML'
apiVersion: 1
providers:
- name: KubeML
  type: file
  disableDeletion: true
  allowUiUpdates: false
  options:
    path: /etc/grafana/kubeml-demo
YAML
"${kube[@]}" port-forward --address 127.0.0.1 "$controller_pod" 18080:8080 > "$scratch/forward.log" 2>&1 &
forward=$!
prom=$(docker create --network host "$prom_image" --config.file=/etc/prometheus/prometheus.yml \
    --web.listen-address=127.0.0.1:19090 --storage.tsdb.retention.time=4h)
docker cp "$scratch/prometheus.yml" "$prom:/etc/prometheus/prometheus.yml"
grafana=$(docker create --network host \
    -e GF_SERVER_HTTP_ADDR=127.0.0.1 -e GF_SERVER_HTTP_PORT=13000 \
    -e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
    -e GF_AUTH_DISABLE_LOGIN_FORM=true -e GF_AUTH_BASIC_ENABLED=false -e GF_USERS_ALLOW_SIGN_UP=false \
    -e GF_SECURITY_DISABLE_INITIAL_ADMIN_CREATION=true -e GF_ANALYTICS_REPORTING_ENABLED=false \
    -e GF_ANALYTICS_CHECK_FOR_UPDATES=false -e GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false -e GF_PLUGINS_PREINSTALL_DISABLED=true \
    "$grafana_image")
docker cp "$scratch/datasource.yaml" "$grafana:/etc/grafana/provisioning/datasources/kubeml.yaml"
docker cp "$scratch/dashboard.yaml" "$grafana:/etc/grafana/provisioning/dashboards/kubeml.yaml"
docker cp "$scratch/dashboards" "$grafana:/etc/grafana/kubeml-demo"
docker start "$prom" "$grafana" >/dev/null

# Allow time for the first local scrape, but refuse to announce an empty demo.
ready=0
for ((i=0; i<30; i++)); do
    kill -0 "$forward" 2>/dev/null || { cat "$scratch/forward.log" >&2; exit 1; }
    if curl -fsS http://127.0.0.1:13000/api/dashboards/uid/kubeml-scheduler >/dev/null 2>&1 &&
        curl -fsSG http://127.0.0.1:19090/api/v1/query --data-urlencode 'query=up{job="kubeml-demo"}' 2>/dev/null |
        python3 -c 'import json,sys; sys.exit(not any(row["value"][1] == "1" for row in json.load(sys.stdin)["data"]["result"]))' 2>/dev/null; then
        ready=1
        break
    fi
    sleep 1
done
[[ $ready == 1 ]] || { echo 'Local Grafana dashboard or Prometheus scrape not ready' >&2; exit 1; }
printf 'Grafana ready: http://127.0.0.1:13000/d/kubeml-scheduler (guest loopback)\n'
wait "$forward"
