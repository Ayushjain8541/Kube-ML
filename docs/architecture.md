# Architecture

KubeML runs one scheduling loop per installed namespace. The controller watches `TrainingJob` and `TrainingQueue` objects, uses Kubernetes Jobs to run the containers and leaves binding to kube-scheduler. A dedicated pool selector and optional tolerations are applied to managed Pods. Resource requests and the logical budget are not placement promises; CPU/memory fragmentation, unsatisfiable selectors or missing devices can still prevent binding.

## Durable admission and retirement

1. A controller holding the namespace Lease verifies that the worker-report validation policy denies its deliberately invalid dry-run request. It then acquires a writer epoch in the pre-created admission ledger. Ledger writes require its current epoch and the ConfigMap resource version. A successor recovers state rather than starting with an empty pool.
2. The ledger atomically reserves the job's integer CPU/memory/GPU vector in both the pool and its queue. Every hold, including draining and uncertain holds, continues to charge the pool. Occupancy is measured separately from observed bound nonterminal Pods; it is not added to reservations.
3. The controller creates a suspended native Job with a Pod scheduling gate. It records the exact authorized Job, Pod, and Node identities and uses the init gate to permit only the selected Pod. Replacements never inherit that permit. An unbound Pod and a bound Pod still pulling or initializing have separate deadlines.
4. To stop, the controller suspends the Job, revokes the permit and drains its Pods. The ledger requires positive proof that execution stopped and confirms retirement of its native Job and owned Pods before releasing the reservation. An absent Pod, a lost node, and an expired Lease are not stop proof. [Fencing](operations.md#lost-node-and-fencing) is an infrastructure action, not a Kubernetes delete.

Status is a durable read model for clients; the ledger, live native API observations, and PVC serve different roles. Reconciliation restarts may delay projections; an unprojected stop is not free capacity. A cap edit below current use blocks new admissions without evicting jobs to make the numbers match. Kubernetes remains responsible for actual node placement, resource isolation and Pod lifetime.

## Queue policy

Queue heads rank by effective priority, then creation time/UID. Optional aging uses accumulated eligible queue time, has a bounded boost and excludes suspended time. `FIFO` here means non-preemptive admission with that ordering, not unconditional ignoring of priority. Optional backfill uses surplus that preserves the capacity the head already accumulated. Across queues, the controller can admit unrelated fitting work without preempting another queue's jobs.

Both preemptive policies use the same eligibility and budget checks: same queue, running lower-ranked victims, minimum runtime and cooldown, and eligible checkpoint evidence. A valid victim set must satisfy the deficits in **all** resource dimensions. `PriorityOnly` ignores checkpoint cost when choosing victims; `CheckpointAware` estimates lost active optimizer work and restoration, scores CPU and GPU with configurable weights, and uses a conservative fallback for stale or missing progress. Bounded deterministic search uses a feasible greedy seed; it is not a global optimality guarantee.

A decision is persisted before asking workers to checkpoint (`GRACE`) or taking stop actions (`STOP`). Immediate mode has no cooperative wait but needs a known checkpoint. Cooperative mode accepts a matching, durably committed checkpoint acknowledgement before the deadline; at expiry `UseLastCommitted` requires known checkpoints for all victims and `Abort` leaves the victims executing. STOP is not an admission: the incoming job cannot consume those reservations until the victims are confirmed retired. Voluntarily stopped jobs requeue and respect cooldown; stop is not a crash retry.

## Storage and recovery

The worker uses a single job PVC and publishes immutable version directories via same-filesystem rename after fsyncing payload and manifest. It reports a version only after its durable publication. Reports are attempt-scoped, sequenced and restricted to the writer's own ConfigMap. The running process reads control through the API with an expiring projected token, not delayed file projection. A report can be stale or missed without invalidating a newer durable version on disk.

Restore validates manifest identity and file hashes, checkpoint/trainer compatibility and progress. The PyTorch and PEFT/LoRA fixtures exercise single-process optimizer, scheduler, RNG and sampler/data progress. An executed attempt that must restore never silently resets to zero; opt-in fallback can choose an older valid version. A lost commit, unverified administrator action or a corrupt retained payload can still make recovery fail. Do not load checkpoints from another security domain or untrusted pickle files. The boundary assumes trusted images, operators and storage; this is not a hostile multi-tenant training service.

CPU recovery has live kind evidence. GPU requests are part of accounting and Pod admission but **GPU execution is unvalidated**. Exact numerical repeatability is not claimed across devices, framework versions or distributed layouts.
