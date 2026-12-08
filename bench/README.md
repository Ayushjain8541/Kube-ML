# CPU scheduler benchmark

This runner submits actual PyTorch `TrainingJob`s to one owned local kind cluster and measures the controller, native Jobs/Pods and trainer. It uses Python 3.11+ standard library, Helm 3, Docker and kubectl. It is not a simulator or a GPU benchmark. **GPU execution is unvalidated.**

## Prepare and run

From the repository root on a Linux host with a local Docker socket:

```bash
sha256sum -c bench/traces/SHA256SUMS
hack/e2e.sh images
export KIND_CLUSTER_NAME=kubeml-bench-local
hack/kind.sh up
export KUBECONFIG="${KIND_STATE_DIR:-${TMPDIR:-/tmp}/kubeml-kind-$UID}/$KIND_CLUSTER_NAME/kubeconfig"
export KUBEML_BENCH_CONTEXT="kind-$KIND_CLUSTER_NAME"

python bench/run.py --trace bench/traces/contention.json --seeds 11,19,29,37,43 \
  --policies FIFO,PriorityOnly,CheckpointAware --mode immediate --output /tmp/kubeml-immediate
python bench/run.py --trace bench/traces/contention.json --seeds 11,19,29,37,43 \
  --policies PriorityOnly,CheckpointAware --mode cooperative --output /tmp/kubeml-cooperative
python bench/run.py --trace bench/traces/uncontended.json --seeds 11,19,29,37,43 \
  --policies FIFO,PriorityOnly,CheckpointAware --mode immediate --output /tmp/kubeml-uncontended

# In the same shell, after workloads and any live demo have drained:
hack/kind.sh down
```

Use a unique `kubeml-*` cluster name and new output directories. Run the commands serially, with no other workload or cluster on that Docker guest. Helm installs in `kubeml-bench` and the runner waits for the observed fail-closed startup and nonzero writer epoch, not just Pod readiness. Replays verify the owned loopback kubeconfig/context and the configured pool, drain the workloads before collecting the checkpoint data, and remove only their own jobs and queue before starting the next run. If cleanup cannot be confirmed, inspect the retained evidence and owned cluster; do not bypass finalizers. The launcher never copies kubeconfig material into outputs. Output includes `trace.json`, `environment.json`, per-run `raw-*.json.gz`, `summary.csv`, `summary.json`, and `report.md`.

`contention.json` and `uncontended.json` were frozen before policy comparisons. See `traces/SHA256SUMS` and [release evidence](results/). Every seed uses the same jobs and seeded PyTorch fixture for each policy. The manifest/arrival hash includes planned offsets, resources, settings, and seed. The trace hash also covers queue, cap and termination settings; the termination hash incorporates the mode. The runner sleeps against a single monotonic origin; it does not wait for prior Jobs to start. It records scheduled, actual send and acknowledged offsets. A delay in an API call can increase launch jitter; it does not reset the clock for later arrivals. Cooperative contention uses a five-second `UseLastCommitted` grace for **both** preemptive policies; compare it separately from immediate contention. Native Pod termination grace is 10 seconds across all runs and is verified from the observed Pods.

The runner rejects a trial if a submission starts more than **1 second** after its scheduled offset. `environment.json` identifies the source, chart, and checked Linux kind images. Successful trials require matching runtime image identities and complete observations; partial PVC logs and errors are diagnostics, not measurements. The 1-second validity rule does not change either frozen trace.

Keep the host awake for the entire campaign. The release verifier rejects a trial if the recorded wall-clock and monotonic elapsed time differ by more than **1 second** at a submission. Preserve the raw records from a host interruption, and repeat the affected cohort in full without changing the trace or replacing individual failed seeds.

The first contention campaign was invalidated by workstation sleep. Its [raw archive](attempts/sleep-interrupted-contention.tar.gz) and [checksum](attempts/SHA256SUMS) retain all 25 planned trials, including six measured runs, two interrupted runs, and 17 that did not run. Those records are not part of any release score. The 15 uncontended trials passed separately and do not need to be repeated.

## Results

All 40 registered trials passed the CPU evidence checks on stock Kubernetes 1.34 kind in a Linux arm64 guest. The full reports contain all seeds, per-seed records, median/min/max summaries, and the actual image and Kubernetes identities.

| Contention mode | Mean waste, PriorityOnly → CheckpointAware | Urgent p95, PriorityOnly → CheckpointAware | Targets |
| --- | --- | --- | --- |
| [Immediate](results/immediate/report.md) | 3.668 → 1.627 CPU-core-s (55.7% less) | 8.36 → 8.42 s (+0.71%) | Both met |
| [Cooperative](results/cooperative/report.md) | 1.237 → 1.474 CPU-core-s (19.1% more) | 13.48 → 13.49 s (+0.07%) | Latency met; waste missed |

Each p95 uses 30 urgent submissions per policy. In cooperative mode, the baseline already wasted less than in immediate mode, and the per-seed waste ranges overlap. On this trace, extra time to checkpoint did not make CheckpointAware better than PriorityOnly; these results don't establish which individual costs drove that difference.

The [uncontended runs](results/uncontended/report.md) had no preemptions or measured wasted work. No trial observed duplicate admissions or a resource-budget violation. These are results for the frozen local CPU traces, not a GPU or production throughput claim. Verify the archived measurements and live demo evidence with `python -m bench.verify_results` and [the evidence manifest](results/SHA256SUMS).

## What the numbers mean

- **Work:** the benchmark-only trainer flags append begin/completed-step, checkpoint, mute, restore and end events to a job PVC. Each event is flushed and fsynced; the observer reads it back after native retirement using an uncredentialed Pod with a read-only volume. The completed interval is a monotonic measurement around a real optimizer update, including the fixture's 250ms step delay and first-step permit refresh, but not event fsync, checkpoint write or report I/O. Those unallocated code/IO/scheduling costs still affect wall-clock results. A killed or revoked update may have a begin but no durable completion; count it separately as an unmeasured partial step, not an invented interval. A crash between publication and writing its event can leave a valid unobserved bundle; evidence fails if eventual restore cannot be matched instead of guessing a checkpoint version.
- **Lineage and waste:** match each actual restore to an earlier durable version and payload SHA-256. Discard optimizer work after its restored checkpoint cursor, counting each discarded measured interval once. In the final lineage each useful optimizer step counts once; a subsequent repeat increments recomputed steps regardless of whether it is itself later discarded. Multiply time by **reserved** CPU cores or GPU devices, not sampled usage. CPU-core-seconds here are nominal charged work (including step delay), not hardware utilization or instructions. Missing restore, Pod termination, segment or lifecycle evidence fails the seed. A CPU run supplies no GPU savings estimate.
- **Timing and utilization:** urgent wait is client submission to first durable ledger admission. Makespan is from origin to final native retirement. Per-priority wait is first-admission p50/p95; slowdown is submission-to-retirement divided by summed observed worker-running time across attempts, excluding pending/queue time in the denominator. Pod start/finish timestamps have second-level precision; null is not zero. Productive utilization is final-lineage CPU-core-seconds divided by pool core-seconds over the traced makespan. Client/PVC writes and API timestamps share one guest wall clock for cross-process ordering; monotonic time is used for spans and replay offsets. This is not a distributed-clock estimate.
- **Overhead and reliability:** checkpoint time measures durable publishing; recovery time measures lookup, hash validation and restore, not Pod startup, eviction or queue delay. Budget violations count transitions into over-limit ledger reservations. Duplicate admissions check repeated holds and separate running Pod identities/restarts for one attempt. Raw records tie reservation, permit, exact Job/Pod UIDs, native terminal exit and deletion, retirement outcome, and restored bundle together. Counters distinguish failure retries, preemptions and verified recoveries. Job/API histories are projected to omit tokens, credentials and unbounded log messages.
- **Controls and limitations:** all policies run identical instrumentation. Test builds use preloaded images and a warm Linux guest/Docker cache, fresh job PVCs and one installed chart; no cache flushes or per-policy guest settings. Kind local-path I/O, host load, controller watch delivery, native image/container startup and fsync per event all affect variance. Seed controls model/data and arrivals, not generated Kubernetes UIDs, watch timing, or placement. At attempt-active seconds 10–35 the designated workers suppress all progress/ack reports, while continuing control checks and actual durable writes. With a nonzero freshness threshold this injection does not guarantee every decision will use fallback; raw decisions record whether they did.

## Scoring and reports

Each cohort requires matching trace/config hashes, seed set, per-seed arrivals and urgent job names. Keep every failed seed; do not select successful pairs for a target score. The per-policy tables show median/min/max for successful observations and list failures separately. Urgent percentiles for the target pool submission-to-admit samples over the same urgent cohort across all seeds, using nearest rank, and waste uses the mean CPU-core-seconds across seeds. The checkpoint-aware targets versus priority-only are **at least 20% less waste** and **no more than 10% worse urgent p95**. Zero baseline waste is `not_evaluable`; if the baseline p95 is zero, only zero matches. The uncontended trace has no urgent cohort. Negative or non-evaluable results do not justify tuning the frozen input.

Only the frozen contention trace with all five registered seeds, its complete policy matrix, and the same six urgent jobs per seed can score the release targets. A scaled smoke or subset is descriptive only. Before publication, `python -m bench.verify_results` requires every registered run (including uncontended runs), complete checksums, matching artifact provenance, and the live CPU/Grafana evidence. A completed run can honestly miss either performance target; missing or invalid evidence blocks publication.
