# Operations

## Install and upgrade safely

- Use Kubernetes 1.34+, Helm 3, a dedicated set of labelled nodes, and enough requested CPU, memory and configured devices for your largest job. A queue and pool cap large enough for a request do not mean a single matching node can place its Pod.
- The installer needs permission to operate the two CRDs, the narrowly scoped node-read RBAC, and a `ValidatingAdmissionPolicy` and binding for the release namespace. Runtime writes are namespaced; the controller's only cluster-wide workload-read grant is `get` on Nodes. Keep the admission policy and binding installed for all running attempts. The VAP must be allowed to deny its exact dry-run probe; a kube-apiserver upgrade or independent admission rule can change the response.
- Helm `--wait` and a Ready Deployment do **not** assert active scheduling. Check that `kubeml-ledger` in the release namespace has an initialized nonzero `.epoch.number` in `.data["state.json"]`, check the leader logs and verify a real admission. The startup probe proves fail-closed behavior at a serving API endpoint; it is not a fleet-wide HA admission-cache barrier or protection against an administrator disabling policy during a tenure.

### Install a published release

First verify that the version and its checksums are available from [GitHub Releases](https://github.com/Ayushjain8541/Kube-ML/releases). Use the numbered chart from the release or its OCI equivalent:

```bash
helm upgrade --install kubeml oci://ghcr.io/ayushjain8541/kube-ml-charts/kubeml \
  --version 1.0.0 --namespace kubeml --create-namespace \
  --set 'pool.nodeSelector.scheduling\.kubeml\.io/pool=training' \
  --set pool.capacity.cpuMilli=4000,pool.capacity.memoryBytes=8589934592,pool.capacity.gpus=0 \
  --wait --timeout 90s
```

Use labels matching your dedicated nodes and set the capacity to fit the pool. If the release is not published, use the [local source demo](demo.md) instead. The release includes a Python wheel and Linux/macOS CLI archives; verify them with `RELEASE-SHA256SUMS` before installing. `kubeml version` does not contact a cluster.

### Upgrade and uninstall

- Do not edit, delete, restore stale copies of, or clear `kubeml-ledger` or `kubeml-ledger-identity`. Helm deliberately retains the ledger, identity and `kubeml-fences` to avoid a blind reset. Never use another installation or namespace to bypass a hold. For a recovery that needs repair, preserve live state and logs, establish all affected native execution stopped, and escalate to the infrastructure owner before reuse.
- Drain before uninstall or pool reconfiguration. Stop submission, request Cancel or a deliberate Suspend per job, then wait for native retirement and an empty ledger with no decision. Check native Jobs/Pods and PVCs independently. Do not delete CRDs or bypass job/Pod finalizers to force cleanup. Preserve CRDs when another release or client still needs them.

### Production acceptance

Run these checks on a staging pool configured like production before admitting real workloads:

1. Install from the numbered chart and image tags, confirm the writer epoch and test that an unauthorized identity cannot modify a worker report.
2. Exercise suspend, resume, cancellation and preemption with the intended workload and StorageClass. Confirm that a replacement can mount the same claim on another eligible node, restores a validated checkpoint and cannot overlap the previous writer.
3. Restart the controller during a live decision. Verify that reservations and exact attempt IDs survive, metrics resume through mTLS, and any lost-node hold stays charged until the operator has real fencing evidence.
4. Rehearse the chart upgrade, drain and rollback procedure on the retained ledger. Confirm storage capacity, retention and recovery procedures with the infrastructure owner.
5. If enabling GPUs, run a single-pod preempt/resume workload on the actual NVIDIA node image and device plugin. A CPU kind run does not validate GPU allocation, checkpoint restore or storage failover on the target cluster.

Do not consider the CPU kind suite a substitute for these environment-specific checks. The release's own validation requires the registered CPU replays and checked artifacts; a target miss in a measured replay must be reported, not hidden.

### Stage and publish a release

From the committed candidate, run `hack/release-check.sh 1.0.0`. Use Go 1.25, Helm 3, Python 3.11 or later with setuptools 78 or later, and native Linux Docker. `RELEASE_COMPONENTS=packages` checks source, chart, wheel and CLI archives without Docker; `images` checks the controller and example image archives on that host's Linux architecture. Staging writes checksummed files to a new output directory and never publishes.

Native image staging uses digest-pinned OCI base indexes and records them in `BUILD-BASES`. These pins match the base indexes resolved for the frozen CPU campaign; staged image digests and the measured runtime image digests are recorded separately.

A maintainer can run the GitHub **Release** workflow without selecting `publish`; it stages native `linux/amd64` and `linux/arm64` artifacts without registry write permission. Publishing requires `publish: true` on a protected version tag with successful CI and fully verified evidence. Configure the `release` environment with an independent reviewer and protect version tags against changes and deletion.

The publish job first uploads uniquely named prerelease references. It checks that both image architectures and the chart are readable without credentials, and inspects every final destination before writing any numbered tag. Retries reuse identical public artifacts and stop on any conflict; they never deliberately replace a published version. If first-time GHCR packages are private, make the intended packages public and rerun. A conflicting artifact requires the original staged inputs or a new release version. Failed attempts can leave prerelease references. Promotion is not atomic across packages, so restrict registry writes to the release workflow.

### Lost node and fencing

A stale Lease, a `NotReady` Node, missing Job/Pod API object, cordon or drain is not evidence that an unreachable worker stopped. A hold that cannot be confirmed remains charged. If the exact Node is physically powered down or reliably isolated from execution, a **trusted infrastructure operator** can record confirmation in the existing release namespace ConfigMap `kubeml-fences`. The data key is `fences.json`, containing a JSON object keyed by the **Node UID recorded in the reservation** (not the node name or a replacement Node's UID). Each value is `{"fencedAt":"<UTC RFC3339 time>","evidence":"<confirmed isolation record>"}`. Preserve entries for other nodes and use a resource-version-checked edit:

```sh
kubectl -n kubeml edit configmap kubeml-fences
```

Record actual, externally verified isolation, with an auditable evidence reference and a time no earlier than the permit and no later than the controller's clock. Kubernetes cannot validate the infrastructure assertion. Do not reuse the Node's name or allow workloads there to run again until affected Pods are drained and the operator has reconciled the infrastructure. The acknowledgment provides stop proof; it does not bypass native cleanup, release reservations immediately or authorize starting from a missing checkpoint.

## Storage and retention

KubeML requests `ReadWriteOnce`. Choose a StorageClass with single-writer, same-filesystem POSIX rename and flush semantics, and enough space for retained bundles, in-flight checkpoint writes, and logs. `standard` in kind is local-path storage for CPU proof; it is not portable across hosts or a node-loss recovery solution. For movable attempts, verify that the storage topology and CSI driver allow the same claim to detach and reattach to an eligible node without overlapping writers. Back up checkpoints separately if they must survive a volume failure.

`checkpoint.retainVersions` prunes older committed versions after a durable write and keeps a usable version when available. `allowOlderFallback` is opt-in and can increase lost work. A required restore still fails (exit 42 / `RestoreFailed`) when no acceptable version exists. A failed durable write is exit 43 / `CheckpointWriteFailed`. Inspect PVC health, checkpoint bytes, worker logs and phase before retrying; an accepted checkpoint report alone is not evidence that bytes remain restorable. Never patch retry state to make the scheduler ignore a failure.

`checkpoint.pvcOnDelete` applies on **TrainingJob deletion**, after safe native retirement. `Delete` removes the claim; the PV's reclaim policy determines whether backend storage is then removed. `Retain` leaves the claim for deliberate backup/inspection and operator-managed cleanup. A `Succeeded` or `Cancelled` phase alone is not PVC deletion. Observe and clean retained claims by exact owner/job identity; reusing a job name does not reuse its prior UID or PVC.

## Metrics and logs

Default: there is no metrics Service. In the namespace and context you intend, port-forward to a specific **leader Pod** over Kubernetes authorization:

```sh
kubectl -n kubeml port-forward --address 127.0.0.1 pod/"$CONTROLLER_POD" 8080:8080
curl -fsS http://127.0.0.1:8080/metrics
```

For in-cluster scrape, pre-create a same-namespace Secret with `tls.crt` and `tls.key` for the controller's server name and `ca.crt` for its scraper **client** trust roots; enable `metrics.inCluster.enabled=true,metrics.inCluster.tlsSecretName=NAME`. The 8080 ClusterIP endpoint then requires TLS and a client certificate. Configure Prometheus HTTPS `/metrics`, trust the **server** CA and present a separate authorized client certificate/key. Keep server name/SAN verification enabled, including when discovering Pod IPs. Scrape Pod endpoints individually for HA; a load-balanced counter stream is misleading. Roll the controller Pods after changing the Secret. Never include private keys or kubeconfigs in release evidence.

Metrics use low-cardinality labels: the queue, fixed resource names and finite policy/reason values. Queue wait measures eligible pending wait; checkpoint age is the oldest accepted observation, not storage verification. Reservation and occupied gauges differ. Decision and fallback counters count durable decisions, not Pod starts; grace duration ends on authorization or abort, not drain. Accepted checkpoint and restore durations are sampled separately. Budget counters count transitions into overage, not routine denied requests. Process counters reset on a leader restart; structured events/logs are best-effort projections after authoritative commits. Use ledger and job status when you need to distinguish GRACE, STOP, proven retirement and a resumed attempt. See [the live dashboard demo](demo.md#local-prometheus-and-grafana).
