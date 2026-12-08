# Live CPU demo

This demo uses the real Kubernetes API, scheduler, controller, CPU PyTorch and offline PEFT/LoRA. Use a disposable Linux Docker guest or local Linux runtime. Run it on one owned kind cluster at a time. No user kubeconfig, model credential or GPU is required. For installation on an existing cluster, see [Operations](operations.md).

## Clean install and real competition

In Bash, from this repository:

```bash
hack/e2e.sh images
export KIND_CLUSTER_NAME=kubeml-demo-local # choose a unique unused name
hack/kind.sh up
export KUBECONFIG="${KIND_STATE_DIR:-${TMPDIR:-/tmp}/kubeml-kind-$UID}/$KIND_CLUSTER_NAME/kubeconfig"
export CONTEXT=kind-$KIND_CLUSTER_NAME NS=kubeml-demo
kubectl_demo() { kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" -n "$NS" "$@"; }
kubeml_demo() { ./bin/kubeml --kubeconfig "$KUBECONFIG" -n "$NS" "$@"; }
mkdir -p bin
go build -o bin/kubeml ./cmd/kubeml
helm install kubeml ./charts/kubeml --kubeconfig "$KUBECONFIG" --kube-context "$CONTEXT" \
  --namespace "$NS" --create-namespace --wait --timeout 90s \
  --set image.repository=kubeml-controller,image.tag=e2e,image.pullPolicy=Never \
  --set pool.capacity.cpuMilli=2000,pool.capacity.memoryBytes=2147483648,pool.capacity.gpus=0 \
  --set 'pool.nodeSelector.scheduling\.kubeml\.io/pool=acceptance'
# Wait for a nonzero epoch (jq must be installed), not just Helm readiness.
for ((i=0; i<75; i++)); do
  if kubectl_demo get cm kubeml-ledger -o json | jq -e '.data["state.json"] | fromjson | .epoch.number > 0' >/dev/null; then break; fi
  sleep 1
done
kubectl_demo get cm kubeml-ledger -o json | jq -e '.data["state.json"] | fromjson | .epoch.number > 0'
kubectl_demo apply -f examples/queues.yaml
```

Optionally start the dashboard below now. Open a second guest terminal with the same explicit kubeconfig and context and watch `kubectl_demo get tj -w`. The two example jobs share one queue slot. The following submits a slowly stepping low-priority job and checks that it is running and has an accepted checkpoint before releasing the higher-priority offline LoRA job. The demo overrides image names only to pick the preloaded local tags; the remote release manifests already use numbered registry images.

```bash
sed 's|image: .*|image: kubeml-pytorch:e2e|' examples/pytorch/trainingjob.yaml | kubeml_demo submit -f -
kubectl_demo wait tj/pytorch-demo --for=condition=Running --timeout=45s
for ((i=0; i<45; i++)); do
  if kubeml_demo status pytorch-demo -o json | jq -e '.phase == "Running" and .latestCheckpoint.step > 0' >/dev/null; then break; fi
  sleep 1
done
kubeml_demo status pytorch-demo -o json | jq -e '.phase == "Running" and .latestCheckpoint.step > 0'
sed -e 's|image: .*|image: kubeml-lora:e2e|' -e 's/"300"/"8"/' examples/lora/trainingjob.yaml | kubeml_demo submit -f -
kubeml_demo decisions lora-demo
kubectl_demo wait tj/lora-demo --for=condition=Succeeded --timeout=100s
kubectl_demo wait tj/pytorch-demo --for=condition=Succeeded --timeout=100s
kubeml_demo decisions lora-demo -o json
kubeml_demo status pytorch-demo -o json | jq -e '.phase == "Succeeded" and .attempt.drainedAt != null and .attempt.number >= 2'
```

Use watch output/Events and `status` to distinguish a pending checkpoint request, STOP, and actual retirement. A real resumed attempt has a new Pod and increasing attempt number. The controlled CPU kind cases `TestKindPreemptResume`, `TestKindRestartAndForcedExit` and `TestKindManualLifecycle` (see `make e2e TEST='^TestKind…$'`) additionally verify recovered optimizer state and exact lifecycle, not merely a successful CLI intent. If an application did not advertise checkpoint capability or cannot restore, report the failure; do not force deletion to make the demo pass.

For manual control, submit a new long-running copy of the PyTorch manifest under a distinct job name. Run `kubeml_demo suspend NAME`, wait for `Suspended` with `attempt.drainedAt`, run `kubeml_demo resume NAME`, and confirm an incremented, running attempt. Run `kubeml_demo cancel NAME` and wait for `Cancelled` plus native retirement. Observe status between actions; do not send conflicting intents before the previous phase is observed.

## Local Prometheus and Grafana

Use approved local images `prom/prometheus:v3.5.0` and `grafana/grafana:12.3.0` (pull them ahead of time from their public distribution registry if not already present). The script itself does not pull or authenticate. It identifies the active ledger leader, starts an authorized Pod port-forward, provisions a real Prometheus scrape and the shipped Grafana dashboard, then validates the dashboard API and a successful live scrape. It uses Docker host networking **inside the Linux guest**, no bind mounts, and loopback-only listeners; this local demo is not an authenticated production Grafana deployment. Keep it running in one guest terminal and execute the CPU jobs in another:

```bash
hack/demo-dashboard.sh "$KUBECONFIG" "$CONTEXT" "$NS"
```

If the guest is a Lima VM without a browser, on the host use its generated SSH configuration. For the isolated VM called `kind`, with `LIMA_HOME` pointing to its own Lima directory:

```bash
ssh_cfg=$(limactl ls --format='{{.SSHConfigFile}}' kind)
ssh -F "$ssh_cfg" -o ExitOnForwardFailure=yes -N -L 127.0.0.1:13300:127.0.0.1:13000 lima-kind
```

Open `http://127.0.0.1:13300/d/kubeml-scheduler?from=now-15m&to=now` on the host (on the Linux guest use port 13000). Choose the `KubeML live CPU` source if needed. Verify that CPU reservations and occupancy are visible for the queue, then inspect decision, grace and recovery panels after preemption. Initial/no-event histograms may be empty, and GPUs should show zero requests, not evidence of execution. To check the datasource without a browser, query `curl -fsSG http://127.0.0.1:19090/api/v1/query --data-urlencode 'query=kubeml_resources_reserved{resource="cpu_millicores"}'` **in the guest** during the jobs. That checks live series, not whether the browser rendered them. Do not expose the anonymous demo to any non-loopback address or reuse it for production.

Stop the dashboard script with Ctrl-C before removing the intended cluster. After all jobs are terminal and the ledger is empty, remove the TrainingJobs to exercise claim cleanup; keep the admission policy installed through this process. Call `hack/kind.sh down` only with the exact `KIND_CLUSTER_NAME` recorded during setup.
