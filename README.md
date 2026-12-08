<p align="center">
  <img src="docs/assets/kubeml-mark.svg" width="104" height="104" alt="KubeML checkpoint mark">
</p>

<h1 align="center">KubeML</h1>

<p align="center"><strong>Make room for urgent training. Resume from a checkpoint.</strong></p>

<p align="center">
  Checkpoint-aware scheduling for shared Kubernetes clusters. KubeML queues training jobs,
  makes preemption decisions, and lets interrupted PyTorch and LoRA runs recover from durable checkpoints.
</p>

<p align="center">
  <a href="#try-the-demo">Try the demo</a> ·
  <a href="#run-locally">Run locally</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#validation">Validation</a>
</p>

<p align="center">
  <a href="https://github.com/Ayushjain8541/Kube-ML/actions/workflows/ci.yaml"><img src="https://github.com/Ayushjain8541/Kube-ML/actions/workflows/ci.yaml/badge.svg?branch=main" alt="CI on main"></a>
  <img src="https://img.shields.io/badge/Kubernetes-1.34%2B-326CE5?logo=kubernetes&amp;logoColor=white" alt="Kubernetes 1.34 and later">
  <img src="https://img.shields.io/badge/validated%20on-CPU%20kind-13795B" alt="Validated on CPU kind">
</p>

---

## Try the demo

A PyTorch job is training when an urgent job arrives and the queue is full. KubeML asks the running job to checkpoint, waits for its Pods to stop, then admits the urgent job. When capacity is available again, the interrupted job resumes and reaches the same final state as an uninterrupted run.

Run this from a checkout on Linux or in a Linux VM with **a local Docker socket, kind, kubectl, Helm 3, Go 1.25+, and Make**:

```bash
make e2e TEST='^TestKindPreemptResume$'
```

The test builds the images, installs the Helm chart in a disposable Kubernetes 1.34 cluster, and tears down the cluster it creates. Training uses local fixtures with no model downloads or credentials; the first build fetches image and package dependencies.

<details>
<summary>Try CPU LoRA and manual job controls</summary>

```bash
make e2e TEST='^TestKindManualLifecycle$'
```

This case exercises suspend, resume, and cancel on live jobs and runs the offline LoRA example on CPU.

</details>

## Run locally

Prefer a cluster you can explore yourself? Build and load the source images into a **separate, disposable kind cluster**:

```bash
export KIND_CLUSTER_NAME="kubeml-demo-$(date +%s)"
hack/e2e.sh images
hack/kind.sh up
export KUBECONFIG="${KIND_STATE_DIR:-${TMPDIR:-/tmp}/kubeml-kind-$UID}/$KIND_CLUSTER_NAME/kubeconfig"

helm upgrade --install kubeml charts/kubeml \
  --namespace kubeml --create-namespace \
  --set 'pool.nodeSelector.scheduling\.kubeml\.io/pool=acceptance' \
  --set image.repository=kubeml-controller,image.tag=e2e,image.pullPolicy=Never \
  --wait

kubectl -n kubeml apply -f examples/queues.yaml
sed 's|^  image: .*|  image: kubeml-pytorch:e2e|' examples/pytorch/trainingjob.yaml |
  kubectl -n kubeml apply -f -
kubectl -n kubeml get trainingjobs
```

Build the CLI to inspect the job and its persisted scheduling decision:

```bash
mkdir -p bin
go build -o bin/kubeml ./cmd/kubeml
bin/kubeml -n kubeml status pytorch-demo
bin/kubeml -n kubeml decisions pytorch-demo -o json
```

When you’re done, `hack/kind.sh down` removes the owned demo cluster **and its data**. On an existing cluster, the installer needs permission to install CRDs, the report-protection admission policy and binding, and controller RBAC. The controller manages one namespace and uses a dedicated node pool.

## How it works

1. **Submit** a `TrainingJob` to a `TrainingQueue` with CPU, memory, GPU, priority, and checkpoint settings.
2. **Admit** the job only when both queue and pool budgets allow it. KubeML starts a native Kubernetes Job; `kube-scheduler` still places its Pod.
3. **Preempt and resume** when the queue policy allows it. Victims must be in the same queue. Checkpoint-aware policy uses estimated lost work to choose victims and can give them a bounded chance to save. A replacement waits until execution has stopped and the reservation is released.

| Queue policy | Behavior |
| --- | --- |
| `FIFO` | Queues jobs without preempting running work. |
| `PriorityOnly` | Chooses eligible lower-priority victims without ranking them by checkpoint cost. |
| `CheckpointAware` | Uses estimated lost compute and recovery overhead when choosing eligible victims. |

The Python SDK publishes versioned checkpoints on a per-job PVC. Recovery validates the checkpoint before loading it; older-version fallback is opt-in. If a job needs a checkpoint and none is valid, it fails rather than silently starting over.

## Validation

The CPU kind suite covers live preemption and resume, leader failover, corrupt checkpoints, unschedulable jobs, worker permissions, and manual controls. In the [registered CPU benchmarks](bench/README.md#results), immediate preemption met both performance targets; cooperative preemption met the urgent-latency target but missed the reduction in wasted work. **GPU execution and production-cluster behavior are not validated by kind.**

- [Design](docs/specs/2026-12-06-checkpoint-aware-ml-scheduler-design.md) · [Implementation plan](docs/plans/2026-12-06-checkpoint-aware-ml-scheduler.md)
- [Helm chart](charts/kubeml) · [Training examples](examples) · [Grafana dashboard](deploy/grafana/kubeml.json)
- [API and CLI](docs/api.md) · [Cluster operations](docs/operations.md) · [Live CPU and Grafana walkthrough](docs/demo.md) · [Benchmark methodology](bench/README.md)
