# Checkpoint-Aware ML Workload Scheduler Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Release an installable standalone Kubernetes controller that admits, preempts and resumes real PyTorch and PEFT/LoRA jobs using durable checkpoints and explainable scheduling policies.

**Architecture:** A Go controller serializes admission with a persisted namespace ledger, gates native Job pods, and delegates placement to kube-scheduler. A Python SDK provides durable checkpoint publication, exact progress reporting and restore; the CLI and metrics expose controller decisions. Packaging and a seeded kind benchmark prove a complete CPU release without implying validated GPU performance.

**Tech Stack:** Go 1.25, Kubebuilder/controller-runtime v0.22, Kubernetes v1.34+, Helm 3, kind and envtest against Kubernetes 1.34, Python 3.11, PyTorch 2.8, Transformers 4.55 and PEFT 0.17, Prometheus/Grafana. Pin compatible patch versions and image digests in the build/tooling files before use.

**Spec:** [`docs/specs/2026-12-06-checkpoint-aware-ml-scheduler-design.md`](../specs/2026-12-06-checkpoint-aware-ml-scheduler-design.md).

## Global Constraints

- One managed namespace and one dedicated node pool per install, multiple queues, one pod per attempt; assigned GPUs are integer `nvidia.com/gpu` devices on the same node. No multi-node gang scheduling.
- Preemption stays within the incoming queue. Check both the queue and pool caps; no admission beyond configured budgets. Never release holds before execution stops.
- Policies: `FIFO` (non-preemptive), `PriorityOnly`, `CheckpointAware`. Same eligibility and termination behavior for a direct preemptive-policy comparison. Evaluate cooperative mode separately.
- Only committed POSIX PVC checkpoints are reported. Reject stale attempt reports; older checkpoint fallback is opt-in; never silently restart a previously checkpointed job.
- Runtime workload permissions are namespaced; Node identity `get` is the only controller cluster-scoped read. Install CRDs separately from workload permissions. Workers cannot alter control or another worker's telemetry.
- Benchmark target: at least **20% less wasted computation** than priority-only and **no more than 10% worse p95 high-priority queue time**. Report misses honestly. CPU measurements are not evidence of GPU savings; label untested GPU execution **unvalidated**.
- Exclusions: enterprise multi-tenancy, multi-node distributed training, Kueue integration, replacement of kube-scheduler, and inference serving.
- All source paths below are new unless first created by an earlier task. Tests use isolated namespaces/directories, deterministic clocks/fixtures where possible, and bounded waits. For each task use focused red/green checks, then commit only that task's changes via `commit.draft()` / `draft.commit(subject, body)`; do not take over the Git index. At execution setup only, initialize Git if this directory still has no repository and create the agreed branch. Include the approved design and plan in the bootstrap commit if still untracked.

## Review Focus

- A stale leader attempts a ledger mutation after leadership changes: it cannot issue a second hold or override a new stop decision → Task 2 `TestLedgerEpochFencesOldWriter`.
- A lost node's permitted pod vanishes from the API without termination evidence: the reservation stays charged until trusted fencing → Task 3 `TestMissingPodOnLostNodeIsNotStopProof`.
- Training dies after the directory rename but before reporting progress: recovery finds the durable directory, not the older telemetry pointer → Task 4 `test_restore_discovers_unreported_commit`.
- The same PVC's newest checkpoint is corrupt: strict restore fails; explicit fallback returns the older verified state without starting over → Task 4 `test_corruption_requires_opt_in_fallback`.
- The incoming job is deleted after the `STOP` transition but before a victim exits: drain to completion, release only after proof, and never start the deleted job → Task 7 `TestDeletedIncomingAfterStopStillDrains`.

---

## File and dependency map

| Task | Files owned | Depends on |
|---|---|---|
| 1. Public API and packaging base | `go.mod`, `go.sum`, `PROJECT`, `Makefile`, `api/v1alpha1/`, `config/crd/bases/`, `charts/kubeml/`, `Dockerfile`, `cmd/controller/main.go` | — |
| 2. Resource accounting and ledger | `internal/accounting/`, `internal/ledger/` | 1 |
| 3. Native execution and stop proof | `internal/execution/`, `internal/controller/lifecycle.go`, `internal/controller/lifecycle_test.go`, `cmd/pod-gate/main.go`, controller image and chart RBAC | 1, 2 |
| 4. Checkpoint store and worker SDK | `python/pyproject.toml`, `python/kubeml/{checkpoint,protocol,worker}.py`, `python/tests/test_{checkpoint,worker}.py` | —; wire-format contract below |
| 5. Supported trainers and examples | `python/kubeml/{torch_trainer,peft_trainer}.py`, `python/tests/test_{torch,peft}_trainer.py`, `examples/{pytorch,lora}/`, `examples/queues.yaml` | 1, 4 |
| 6. Deterministic policy engine | `internal/policy/` | 1, 2 |
| 7. Decision orchestration | `internal/controller/{scheduler,preemption,telemetry}.go`, matching tests, controller entrypoint | 3, 4, 6 |
| 8. Operator lifecycle and failure recovery | `internal/controller/{recovery,desired_state}.go`, matching tests; lifecycle integration seams | 5, 7 |
| 9. CLI and observability | `cmd/kubeml/`, `internal/{cli,observability}/`, `deploy/grafana/kubeml.json`, status printer columns, chart, controller metrics hooks | 8 |
| 10. Real-cluster verification and CI | `test/e2e/`, `hack/{kind,e2e}.sh`, `.github/workflows/ci.yaml`, `Makefile` | 5, 9 |
| 11. Benchmark and release | `bench/`, `docs/{architecture,api,operations,demo}.md`, `README.md`, `.github/workflows/release.yaml`, `hack/release-check.sh` | 10 |

**Wire contract shared by Tasks 3–8:** label all attempt children `scheduling.kubeml.io/job-uid` and `scheduling.kubeml.io/attempt`. Deterministic attempt base name is `km-<job UID without hyphens>-<attempt in decimal>`; use `-ctl` and `-report` suffixes for ConfigMaps. GET `data["control.json"]` on the own attempt control ConfigMap every second, using a direct namespaced API read rather than waiting for a projected volume refresh. It contains `attemptId`, `permitPodUid`, `mustRestore`, `allowOlderFallback`, `retainVersions`, and optional `checkpointRequest: {id, deadline}`. `data["report.json"]` contains `attemptId`, monotonic `seq`, `checkpointCapable`, `activeMillis`, `step`, optional `checkpoint: {attempt, sequence, step, activeMillis, writeMillis}`, `restoreMillis`, and optional `ackRequestId`. Times in JSON are integer milliseconds except UTC RFC3339Nano request deadlines. `attemptId` is `<TrainingJob UID>/<attempt number>`. Acknowledgement requires a newly committed checkpoint for this attempt after request receipt. `KUBEML_JOB_UID`, `KUBEML_ATTEMPT_ID`, `KUBEML_CONTROL_NAME`, `KUBEML_REPORT_NAME`, `KUBEML_NAMESPACE`, `KUBEML_POD_UID` are set by the Job builder. Mount the PVC at `/checkpoints`, and project the Kubernetes API token and CA at `/var/run/kubeml/token/{token,ca.crt}`. Worker failure codes: `42` for no acceptable restore checkpoint; `43` for checkpoint write/storage failure. No cross-job trust based on pod name or self-reported identity.

**Common timing defaults:** aging disabled (`agingIntervalSeconds: 0`, `agingMaxBoost: 0`), minimum runtime 30 s, cooldown 60 s, stale telemetry after 15 s, recovery allowance 5 s, placement timeout 120 s, startup timeout 120 s, grace 0 s (`UseLastCommitted` expiry if explicitly enabled), backfill false, CPU/GPU weights 1 each. A manual suspend with grace disabled uses a 30 s handshake. Native pods receive a fixed 10 s termination window after stop is requested; this applies even to immediate-mode policies, which do not wait for a cooperative acknowledgement. Job defaults: desired `Run`, priority 0, retain 2 versions, strict restore, PVC deletion on TrainingJob deletion, max crash retries 2 and max placement retries 2. Fixture overrides stay local to their cases.

### Task 1: Establish the validated API and install base

**Review:** per-task — public persisted format and validation

**Files:** `api/v1alpha1/{groupversion_info,trainingjob_types,trainingqueue_types,api_test}.go`, generated deepcopy and CRDs, `go.mod`, `go.sum`, `PROJECT`, `Makefile`, `Dockerfile`, `cmd/controller/main.go`, `charts/kubeml/{Chart.yaml,values.yaml,values.schema.json,templates/,crds/}`.

**Interfaces:** Module `kubeml.dev/scheduler`; API package `v1alpha1`; `Resources{CPUMilli, MemoryBytes, GPUs int64}`. `TrainingJobSpec{QueueName, Image string; Command, Args []string; Resources Resources; Priority int32; DesiredState DesiredState; Checkpoint CheckpointSpec; MaxCrashRetries, MaxPlacementRetries int32}`. `CheckpointSpec{StorageClassName string; Size resource.Quantity; RetainVersions int32; AllowOlderFallback bool; PVCOnDelete string}`. `TrainingQueueSpec{Budget Resources; Policy Policy; Backfill bool; AgingIntervalSeconds, AgingMaxBoost, MinRunSeconds, CooldownSeconds, TelemetryMaxAgeSeconds, RecoveryAllowanceSeconds, PlacementTimeoutSeconds, StartupTimeoutSeconds, GraceSeconds int32; CPUWeight, GPUWeight int32; GraceExpiry GraceExpiry}`. Status exposes spec phase/conditions plus the read models described in the design, with `JobAttemptStatus` and `SchedulingDecisionStatus` under TrainingJob status. Later tasks may add optional status fields, not change this spec's JSON names. Helm values `pool.capacity`, `pool.nodeSelector`, `pool.tolerations`, `image`, and `replicaCount`; ConfigMaps `kubeml-ledger` and `kubeml-fences`.

`TrainingJobStatus` contains `Phase Phase`, `Conditions []metav1.Condition`, `ObservedGeneration int64`, `Attempt *JobAttemptStatus`, `LatestCheckpoint *CheckpointStatus`, `ProgressStep int64`, `EffectivePriority int64`, `QueueReason string`, `LastDecision *SchedulingDecisionStatus`; attempt has number, Job/Pod references, and admitted/started/drained UTC timestamps; checkpoint has attempt/sequence/step and first accepted UTC timestamp. Decision has ID, policy, exact victim attempt IDs, reason, fallback bit and per-unit cost. `TrainingQueueStatus` exposes observed generation, conditions, `Reserved` and `Occupied` resource vectors. Hold timestamps/counters remain authoritative until mirrored to status before hold removal. The phase and condition names are defined in the spec.

- [ ] **RED:** Initialize only module/tool scaffolding needed to write `TestAPIServerValidation`. Against envtest assert successful defaulting, `apierrors.IsInvalid()` for `cpuMilli=0`, `memoryBytes=0`, `gpus=-1`, nonpositive weights together, `placementTimeoutSeconds=0`, and spec image mutation; assert `Run → Suspend → Run → Cancel` is valid but `Cancel → Run` is invalid. Include a queue with `gpus: 0` and a CPU-only job that both pass.
- [ ] Run `make test-envtest PKG=./api/v1alpha1 RUN=TestAPIServerValidation`; expect missing API/CRD or failed assertions, not a missing tool. Pin controller-gen/envtest setup in `Makefile`.
- [ ] Implement API types, CEL transition rules and bounded scalar/enum validation. Use lower camel case JSON names. Require positive CPU/memory, nonnegative GPUs, nonempty queue/image/command and valid PVC settings. Generate CRDs and copy them into the chart using `make generate`; chart schema rejects absent/empty pool selector or invalid caps. Render namespace-only manager configuration, health endpoints and pre-created ConfigMaps; Helm must not reset live ledger data on upgrades. Install the initial non-scheduling manager with readiness and leader election.
- [ ] Run `make test-envtest PKG=./api/v1alpha1 RUN=TestAPIServerValidation`, `make check-generated`, and `helm lint charts/kubeml`; expect pass and matching generated copies.
- [ ] Commit `feat: establish scheduler API and Helm base`.

### Task 2: Implement resource math and authoritative ledger

**Review:** per-task — concurrency and persisted format

**Files:** `internal/accounting/{resources,resources_test}.go`, `internal/ledger/{state,store,store_test}.go`.

**Interfaces:** Consumes `v1alpha1.Resources`. Produces `accounting.Fits(need, free Resources) bool`, `accounting.Deficit(need, queueFree, poolFree Resources) Resources`, `accounting.Reserved(holds []Reservation) (Resources, error)`, `accounting.Occupied(pods []corev1.Pod) (Resources, error)`. `ledger.Store.Load(ctx context.Context) (Snapshot, error)`, `BeginEpoch(ctx context.Context, leader string) (Snapshot, error)`, `Update(ctx context.Context, from Snapshot, next State) (Snapshot, error)`. Snapshot carries resourceVersion; `State` has schema version, epoch, holds keyed by `AttemptKey{JobUID types.UID; Number int64}`, and optional `Decision`. Hold persists job/queue names and UIDs, resource vector, bound node/Pod, permit and verified stop facts, and transition times. `Decision` stores ID, exact incoming/victim identities, phase `GRACE` or `STOP`, deadline and reason. A supplied `ledger.ErrConflict` means reload and recompute, not retry an old decision.

- [ ] **RED:** `TestLedgerEpochFencesOldWriter`: `require.ErrorIs(t, updateWithEpochOneAfterEpochTwo, ledger.ErrConflict)` and one unchanged valid hold. `TestReservationBudget`: 2000m pool, queues capped at 2000m each; after A reserves 1500m, B's 1000m reservation is rejected even with 2000m available in B. `TestOccupiedExcludesUnboundAndTerminal`: one bound running 1000m, one unbound, one bound terminal → occupied 1000m. Test overflow rejection and caps lowered below live usage without removing existing holds.
- [ ] Run `make test-envtest PKG=./internal/ledger RUN='TestLedger|TestReservation'` and `go test ./internal/accounting`; expect failure from missing implementation.
- [ ] Implement checked integer arithmetic and independently calculated occupied counts. Encode ledger `state.json` with explicit schema, size guard and identity validation; initialize empty only on first boot with no managed objects, reject missing after bootstrap/corrupt/unknown-version state. Epoch changes and all writes use live ConfigMap CAS. Never expose a non-atomic check-then-reserve interface.
- [ ] Repeat the two commands; expect pass with one successful write under contention and no illegal hold.
- [ ] Commit `feat: persist admission holds with epoch-checked CAS`.

### Task 3: Gate native Jobs and prove execution stopped

**Review:** per-task — destructive operations, concurrency and security

**Files:** `internal/execution/{builder,pod_gate,stop,execution_test}.go`, `internal/controller/{lifecycle,lifecycle_test}.go`, `cmd/pod-gate/main.go`, `Dockerfile`, `charts/kubeml/templates/{deployment,rbac}.yaml`.

**Interfaces:** Consumes `ledger.AttemptKey`, `ledger.Hold`, `ledger.Store` and wire contract. Produces `execution.BuildJob(job *v1alpha1.TrainingJob, hold ledger.Hold, pool PoolConfig) *batchv1.Job`, `execution.Attempts.Ensure(ctx context.Context, job *v1alpha1.TrainingJob, key ledger.AttemptKey) (Observation, error)`, `Observe(ctx context.Context, key ledger.AttemptKey) (Observation, error)`, and `Stop(ctx context.Context, key ledger.AttemptKey) (StopResult, error)`. `Observation` identifies Job and pod UIDs, placement, start/finish timestamps, worker exit and reason. `StopResult.Stopped` is true only after durable stop proof and resource cleanup. `controller.Lifecycle.Admit(ctx context.Context, job *v1alpha1.TrainingJob) error` persists the hold before calling `Ensure` and updates status idempotently; never directly deletes a hold without `Stop`.

- [ ] **RED:** `TestAttemptJobStartsSuspended`: `suspend=true`, one completion/parallelism, `backoffLimit=0`, `podReplacementPolicy=Failed`, only requested GPUs, and one scheduling gate. `TestOnlyOnePodCanClaimReservation`: two pods with the Job owner UID; only the selected pod gets its scheduling gate removed and `permitPodUid` never points to the duplicate. `TestMissingPodOnLostNodeIsNotStopProof`: permit issued and pod missing → `Stopped=false`; matching operator node-UID fence plus deletion complete → `Stopped=true`; other node UID → still held. `TestCancelDuringAdmissionCannotStartStaleJob`: stale unsuspend against retired Job UID/RV fails, late-created orphan stays suspended, no second hold.
- [ ] Run `make test-envtest PKG=./internal/controller RUN='TestOnlyOnePod|TestMissingPod|TestCancelDuringAdmission'` and `go test ./internal/execution -run TestAttemptJob`; expect failure on absent API effects/builders.
- [ ] Build PVC, per-attempt SA/Role/RoleBinding and ConfigMaps. The Role grants `get` for own control name and `get`, `update`, `patch` for own report name; no other verbs or names. No default token automount. Configure downward API, explicit projected token and init gate in the controller image. Select live owned Pod UID via ledger CAS, persist finalizer before removing its scheduling gate, and persist node identity before sending a permit that the init gate verifies against its own UID. On stop, persist intent, suspend with UID/RV guards, capture kubelet termination or matching fence before clearing finalizers, foreground-delete owned Job, and verify live absence of its pods before release. Guard all Pod/Job/control writes with live owner UID, attempt authorization and resourceVersion; never authorize by generated name alone. Document fence ConfigMap entries `{nodeUID: {fencedAt, evidence}}`, not a force-delete escape hatch.
- [ ] Repeat both commands; expect pass with no peer telemetry grant or unsafe release. Run `helm lint charts/kubeml` for packaging changes.
- [ ] Commit `feat: gate native attempts and drain before releasing capacity`.

### Task 4: Build atomic checkpoint storage and worker protocol

**Review:** per-task — persisted format and security

**Files:** `python/pyproject.toml`, `python/kubeml/{__init__,checkpoint,protocol,worker}.py`, `python/tests/test_{checkpoint,worker}.py`.

**Interfaces:** `CheckpointStore(root: Path, job_uid: str)`, `publish(version: Version, step: int, active_ms: int, write_payload: Callable[[Path], None]) -> Manifest`, `restore_latest(*, allow_older: bool, required: bool) -> Path | None`, `prune(keep: int) -> None`. `Version(attempt: int, sequence: int)` orders numerically. Manifest v1 JSON holds schema, job UID, version, step, active milliseconds, and relative file names with sizes and SHA-256. `Worker.from_env()` supplies `poll() -> Control`, `report(progress: Progress) -> None`, and `termination_requested: bool`; `Progress` maps to `report.json` contract above.

- [ ] **RED:** `test_failed_write_leaves_previous_commit`: inject a writer that raises after writing bytes; assert `restore_latest(...) == old_path` and no newer committed directory. `test_restore_discovers_unreported_commit`: stop after successful `publish` and before reporting; assert restore picks the new version. `test_corruption_requires_opt_in_fallback`: flip a byte in the newest payload; `pytest.raises(InvalidCheckpoint)` with strict restore; exact previous path with fallback; required restore of empty/corrupt store raises. `test_checkpoint_ack_only_after_commit`: no outbound `ackRequestId` after write error; successful committed version is included with matching request. Assert prune cannot remove the sole valid version, even when a higher corrupt directory exists.
- [ ] Run `python -m pytest python/tests/test_checkpoint.py python/tests/test_worker.py` from a Python 3.11 environment with the SDK's editable test extra; expect missing API or behavior failure.
- [ ] Implement sibling temp/committed directories with no symlink traversal, same-PVC rename, file and directory fsync, manifest validation and explicit fallback. Interrupted staging is invisible. A `SIGTERM` handler sets a flag; checkpoint I/O is done by the trainer at a boundary. Write telemetry with target ConfigMap resourceVersion retry and monotonic sequence; never acknowledge a failed or uncommitted save. Surface failure codes `42`/`43` to entrypoints. Never use filesystem mtime as a version or monotonic activity as wall clock.
- [ ] Repeat the pytest command; expect pass with injected write failure, corrupt payload, unreported commit, and empty required restore cases exercised.
- [ ] Commit `feat: publish and restore durable training checkpoint bundles`.

### Task 5: Make real PyTorch and LoRA training resumable

**Review:** per-task — persisted format

**Files:** `python/kubeml/{torch_trainer,peft_trainer}.py`, `python/tests/test_{torch,peft}_trainer.py`, `examples/{pytorch,lora}/{train.py,Dockerfile,trainingjob.yaml}`, `examples/queues.yaml`.

**Interfaces:** Consumes `CheckpointStore`, `Worker`, and admitted TrainingJob/PVC schema. `TorchCheckpointAdapter.save(path: Path) -> None`, `restore(path: Path) -> int`; state includes a seekable deterministic sampler, global optimizer step and progress. `CheckpointingTrainer(transformers.Trainer)` implements Trainer save and resume using `CheckpointStore`, adapter weights and Trainer optimizer/scheduler/RNG/data progress; `train_from_store(*, required: bool, allow_older: bool) -> TrainOutput` is the entry point. Both example images support `--steps`, `--seed`, `--checkpoint-every`, `--step-delay-ms`; use tiny local synthetic data and a from-config base model for the LoRA demo.

- [ ] **RED:** `test_torch_resume_matches_reference` and `test_peft_resume_matches_reference`: seed 19, run 8 optimizer steps, break after step 3, recover in a fresh trainer, assert executed sample IDs match reference suffix, optimizer/Trainer counters equal 8, scheduler LR equal and `torch.testing.assert_close(..., rtol=1e-5, atol=1e-6)` for model or adapter tensors and optimizer tensors on CPU. Include dropout/shuffled data and verify the first post-restore sample is not sample zero. Trainer state bound to a different base config raises `InvalidCheckpoint`.
- [ ] Run `python -m pytest python/tests/test_torch_trainer.py python/tests/test_peft_trainer.py`; expect missing integration or mismatched state before implementation.
- [ ] Save model/adapter parameters, optimizer, LR scheduler, Python/NumPy/Torch CPU/CUDA RNG, and data cursor at optimizer-step boundaries; restore RNG after constructing training objects and before consuming the next batch. Pin compatible Trainer hooks and avoid double data skipping on resume. Publish periodic, signal-requested or cooperative checkpoint exactly once per committed sequence; report active time excluding restore, suspended time and checkpoint I/O. Build offline-runnable demo fixtures and manifests, including matching deterministic default container requests.
- [ ] Repeat both trainer tests; expect exact sample progression and tensor closeness within tolerance. Run each entrypoint with `--steps 2 --seed 19 --checkpoint-every 1 --step-delay-ms 0` through its local SDK fixture; expect two optimizer steps and a usable checkpoint.
- [ ] Commit `feat: resume real PyTorch and PEFT LoRA training`.

### Task 6: Implement policy selection over an immutable snapshot

**Files:** `internal/policy/{types,order,cost,victims,policy_test}.go`.

**Interfaces:** `policy.Evaluate(in Snapshot, now time.Time) Decision`. `Snapshot{PoolFree Resources; Queues []QueueView; Pending []PendingJob; Running []RunningAttempt}` supplies `QueueView{UID, Spec, Free}`, pending UID/queue/submit/queued-duration/base priority/resource values, and running attempt identity, priority, runtime/cooldown, report freshness, checkpoint evidence and cost anchors. `Decision{IncomingUID types.UID; Victims []ledger.AttemptKey; Reason string; Loss Cost}`; a selected incoming job with no victims may admit directly; zero incoming UID means no admissible plan. `Cost{CPUCoreSeconds, GPUSeconds float64; UsedFallback bool}`. A pure engine never writes a CRD or reads a clock directly.

- [ ] **RED:** `TestPoliciesChooseDifferentVictims`: equal lower priority and requests, costs 8 vs 2, first victim UID sorts earlier; assert `PriorityOnly → first`, `CheckpointAware → second`, `FIFO → no victims`. `TestHeterogeneousSetAndQueueBoundary`: 1000m + 1 GPU deficit requires two same-queue victims, one CPU-heavy and one GPU-heavy; a cheaper other-queue victim is never selected. `TestMissingTelemetryUsesUpperBound`: active bound 20 s + 5 s overhead with 2 cores/1 GPU → `CPUCoreSeconds=50`, `GPUSeconds=25`, fallback true. `TestBackfillPreservesHeadSlack`: pool free `(2000m, 2048 MiB, 0 GPU)` head `(1500m, 1024 MiB, 1 GPU)`; 500m/512 MiB backfills, 750m/512 MiB cannot. Test positive aging cap, FIFO ties, preemption cooldown, minimum runtime, stable reverse-order input, a set only found outside the search window, and no safe set.
- [ ] Run `go test ./internal/policy`; expect failure from missing algorithm.
- [ ] Implement ordering and both-cap checks, stable eligibility and loss fallback. Find the lowest priority threshold at which all eligible resources together cover the deficit. Inside that threshold, seed a feasible solution by greedy forward selection and removal of unnecessary victims, then compare subsets of the first 12 candidates in deterministic order using the design comparator. Supply stable cause codes `Fits`, `PreemptionRequired`, `PoolContention`, `QueueBudget`, `NoSafeVictims`, `Backfill`. Do not change victim eligibility between preemptive baselines or count a suspended interval as active.
- [ ] Repeat `go test ./internal/policy`; expect pass including input-order independence and exact cost units.
- [ ] Commit `feat: choose priority and checkpoint-aware victim sets`.

### Task 7: Orchestrate durable grace and stop decisions

**Review:** per-task — concurrency and destructive operations

**Files:** `internal/controller/{scheduler,preemption,telemetry}.go`, `internal/controller/{scheduler,preemption,telemetry}_test.go`, `cmd/controller/main.go`.

**Interfaces:** Consumes `policy.Evaluate`, `ledger.Store`, `execution.Attempts`, and wire contract. `Scheduler.Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error)` reconciles one namespace key. `AcceptReport(current ReportState, raw []byte, attempt ledger.AttemptKey, receivedAt time.Time) (ReportState, bool)` preserves last accepted monotonic report and commit evidence; ignore invalid or stale reports. `Preemption.Advance(ctx context.Context, snapshot ledger.Snapshot, now time.Time) (requeueAfter time.Duration, err error)`. Use one namespace watch key and one worker; re-read ledger epoch after leader acquisition and before effectful transitions.

- [ ] **RED:** `TestDeletedIncomingAfterStopStillDrains`: after persisted `STOP`, delete incoming and leave victim terminating; assert hold remains and no incoming Job. Once victim stops, assert hold released and still no incoming Job. `TestGraceRequiresMatchingCommit`: stale attempt or old version ack never stops; new committed ack for the exact request stops; measure time until admission after drain. `TestGraceExpiry`: `Abort` never stops unacknowledged victim; `UseLastCommitted` stops only when every planned victim has evidence. `TestRestartReplaysDecision` runs with fresh reconciler/epoch; assert no duplicate grant, request or Job, and new high job cannot start until confirmed drain. Include worker-side commit without report update and rejected sequence/step regressions in telemetry tests.
- [ ] **RED:** `TestDecisionProtectsIncomingButAllowsSurplus`: pool has 1000m free, victims will free 1000m, incoming needs 1500m; assert direct admission of 500m from another queue, rejection of 750m, and no holdback once the incoming job is deleted.
- [ ] Run `make test-envtest PKG=./internal/controller RUN='TestDeletedIncoming|TestGrace|TestRestart|TestReport|TestDecisionProtectsIncoming'`; expect failure before orchestration.
- [ ] Consume accepted telemetry and policy snapshots, reserve direct admissions, persist planned victims and checkpoint request/deadline, abort invalid `GRACE` decisions, CAS to `STOP` before any destructive action, and call `Stop` until all victims release. For unrelated direct admissions during `GRACE`/`STOP`, require a fit in current free capacity and in projected free capacity after planned victim release minus the incoming request; consider each still-held victim exactly once, and protect the incoming queue's projected cap only from that queue's admissions. Pin with `TestDecisionProtectsIncomingButAllowsSurplus`: pool has 1000m free, victims will free 1000m, incoming needs 1500m; 500m can admit in another queue, 750m cannot. Record auto-preempted victims as queued, charge cooldown not crash retry, and re-evaluate fit for incoming using fresh state. Add deadline/aging requeues independently of watches. Re-read ledger and child identity on restart; project status with observed generation. Do not depend on report delivery for PVC recovery.
- [ ] Stop protecting projected capacity when the incoming job is no longer valid, without abandoning victim drains already authorized by `STOP`.
- [ ] Repeat the focused envtest command; expect pass with observed `GRACE → STOP → drain → admit` ordering.
- [ ] Commit `feat: coordinate checkpoint grace and durable preemption replay`.

### Task 8: Recover from failures and honor manual controls

**Review:** per-task — destructive operations and persisted lifecycle

**Files:** `internal/controller/{recovery,desired_state}.go`, `internal/controller/{recovery,desired_state}_test.go`, `internal/controller/lifecycle.go`.

**Interfaces:** `Recovery.Next(obs execution.Observation, state RetryState, now time.Time) RecoveryAction` with actions `Wait`, `DrainAndRetry`, `DrainAndFail`, `DrainAndSucceed` and stable reason. `DesiredState.Reconcile(ctx context.Context, job *v1alpha1.TrainingJob, now time.Time) (handled bool, retryAfter time.Duration, err error)`. `RetryState` tracks placement and crash counters and when next attempt may start. Reuse existing stop proof and checkpoint request, never bypass lifecycle to change phase.

- [ ] **RED:** `TestPlacementTimeoutDrainsAndBacksOff`: unschedulable timeout with placement retries 1; do not release until stop proof; one retry after elapsed backoff and the second timeout fails. `TestBoundStartupTimeoutUsesCrashBudget`: bound image pull or init blocked past startup limit; charge crash counter, not placement. `TestManualSuspendNeedsCheckpoint`: missing evidence and no ack at deadline → `Running` + `SuspendBlocked`; after a valid checkpoint and retry, drain → `Suspended`; `Run` yields a fresh attempt with `mustRestore=true`. `TestCancelAndDeleteDrain`: terminating pod keeps finalizer and reservation; `Cancel` ends `Cancelled` and delete obeys `PVCOnDelete` even after restart. Include queue deletion, node loss/fencing, required checkpoint failure and storage error mapping.
- [ ] Run `make test-envtest PKG=./internal/controller RUN='TestPlacementTimeout|TestBoundStartup|TestManualSuspend|TestCancelAndDelete|TestRecovery'`; expect failing lifecycle cases.
- [ ] Classify `PodScheduled=False/Unschedulable`, no progress after bind, workload exit, `42`, `43`, node loss, and voluntary stop distinctly; cap retry and persist next eligibility through restart. Use exponential bounded backoff (2 s to 60 s) with deterministic test clock. Mark success/drain and fail/drain separately. Persist `mustRestore` following any permit; never use recorded telemetry as a replacement for SDK validation. Keep deletion driven by finalizer, preserve opt-in retained PVC, and report stalled/unconfirmed cleanup. Re-arm a blocked manual suspend on a new spec generation or fresh checkpoint, not every reconcile.
- [ ] Repeat the envtest command; expect all transitions pass, no early release, and no manual or forced silent reset.
- [ ] Commit `feat: recover from placement and runtime failures safely`.

### Task 9: Ship queryable status, metrics and operator controls

**Files:** `cmd/kubeml/main.go`, `internal/cli/{commands,commands_test}.go`, `internal/observability/{metrics,metrics_test}.go`, `deploy/grafana/kubeml.json`, `api/v1alpha1/trainingjob_types.go`, `charts/kubeml/templates/deployment.yaml`, scheduler status/event hooks.

**Interfaces:** `cli.Run(ctx context.Context, args []string, in io.Reader, out, errOut io.Writer, factory ClientFactory) int`; API client uses caller's kubeconfig/namespace. `observability.Register(reg prometheus.Registerer) (*Metrics, error)`; scheduler uses bounded queue/policy/reason labels, with no job/attempt identifiers as metric labels. Submit takes `-f <file|->`; status/decisions take job name and `-o json`; suspend/resume/cancel patch desired state, not status. Status prints phase, queue reason, checkpoint age, progress and last decision; preserve queue/resource metrics and terminal reasons.

- [ ] **RED:** `TestCLIManualControls`: running `suspend j`, `resume j`, `cancel j` updates only desired state and sends operations in selected namespace; a forbidden API patch returns nonzero with actionable stdout/stderr separation. `TestStatusAndDecisionJSON`: queued status reports `PoolContention`, effective priority and checkpoint age without mutating the object. `TestMetricsAfterPreemption`: one decision, one grace histogram observation, one fallback and zero budget violations in gathered metrics; no job UID label.
- [ ] Run `go test ./internal/cli ./internal/observability`; expect failure on missing behavior.
- [ ] Implement deterministic CLI and printer columns. Export `kubeml_queue_seconds`, `kubeml_preemption_grace_seconds`, `kubeml_checkpoint_age_seconds`, `kubeml_checkpoint_duration_seconds`, `kubeml_recovery_duration_seconds`, `kubeml_resources_reserved`, `kubeml_resources_occupied`, `kubeml_decisions_total`, `kubeml_telemetry_fallback_total`, and `kubeml_budget_violations_total`; resource label distinguishes millicores, bytes and GPUs. Expose decision/health metrics, structured logs and deduplicated events with stable reasons. Dashboard renders occupancy, wait, checkpoint freshness and decision counts; only the configured observability path can scrape metrics, not an externally exposed unsecured default.
- [ ] Repeat Go tests; run `make check-generated` and `python -m json.tool deploy/grafana/kubeml.json >/dev/null`; expect passing checks and valid dashboard JSON.
- [ ] Commit `feat: expose scheduling decisions and job controls`.

### Task 10: Prove the installed system on kind and CI

**Review:** per-task — RBAC and destructive lifecycle verification

**Files:** `test/e2e/{harness,preempt,recover,placement,auth}_test.go`, `hack/{kind,e2e}.sh`, `.github/workflows/ci.yaml`, `Makefile`.

**Interfaces:** `make e2e TEST='<Go test regex>'` targets one test or named group against a fresh labeled kind cluster with a PVC StorageClass and local fixture images; `hack/kind.sh up|down` manages only its named cluster. Reuse CLI/CRDs and release chart instead of applying hand-built manager manifests.

- [ ] **RED:** Implement `TestKindPreemptResume`: chart install, low CPU trainer commits, high does not run until low pod terminates, low resumes on a new attempt with matching final state. `TestKindRestartAndForcedExit`: terminate trainer after durable commit and replace controller mid-decision; assert exact restore step, no duplicate execution or overbudget hold. `TestKindCorruptCheckpoint`: assert `42` / failure with strict mode and previous-version restore when enabled. `TestKindUnschedulable`: use two pool nodes, cap large enough for a single job requesting more CPU than either node can place; assert bounded drain/retry and intact subsequent admissions. `TestKindWorkerAccess`: own control read and own report write allowed; peer reads, peer/ledger/control writes, report list/create denied. `TestKindManualLifecycle`: exercise suspend, resume and cancel against live pods.
- [ ] Run `make e2e TEST='^TestKindCorruptCheckpoint$' NEGATIVE_CONTROL=disable-fallback`; expect the test's older-version restore assertion to fail when the harness flips fallback off in just that case. Restore ordinary fixture behavior for verification.
- [ ] Implement kind setup, polling with reasoned timeouts, image load and storage setup, per-test state isolation and teardown. CI jobs run generated-contract/Helm checks, scoped Go/envtest and Python tests, and named CPU kind cases; archive controller logs, statuses and training outcomes on failure. The Python example fixtures must be deterministic and local, with no model repository credentials.
- [ ] Run `make e2e TEST='^TestKind(PreemptResume|RestartAndForcedExit|CorruptCheckpoint|Unschedulable|WorkerAccess|ManualLifecycle)$'`, plus scoped API/controller/Python commands these cases exercise. Expect clean install and all six passes; attach evidence rather than claiming GPU validation from kind.
- [ ] Commit `test: verify installed CPU scheduler and recovery on kind`.

### Task 11: Benchmark and package a complete v1.0 release

**Files:** `bench/{run.py,metrics.py,test_metrics.py,traces/,README.md,results/}`, `docs/{architecture,api,operations,demo}.md`, `README.md`, `.github/workflows/release.yaml`, `hack/release-check.sh`.

**Interfaces:** `python bench/run.py --trace <json> --seeds 11,19,29,37,43 --policies FIFO,PriorityOnly,CheckpointAware --mode immediate|cooperative --output <dir>` writes per-run raw records, CSV summaries and Markdown report. Trace rows carry relative submit time, fixture/model, priority, request vector, seeded checkpoint settings and stale-report injection flag. `bench.metrics.summarize(runs: list[Run]) -> Summary` preserves per-run data and policy comparisons. `hack/release-check.sh <version>` verifies build artifacts, chart install inputs and version consistency. Release images/chart/SDK/CLI through an authorized project registry and repository release; local packaging is separately checkable.

- [ ] **RED:** `test_scoring_thresholds`: same urgent cohort, waste 100 vs 80 CPU-core-s and p95 10 vs 11 s → both targets true; 81 or 11.01 → corresponding target false. `test_zero_baseline_and_no_gpu_evidence`: zero waste → `not_evaluable`; positive candidate p95 with baseline 0 fails; no GPU runs → `unvalidated` label and no inferred GPU savings. `test_wasted_segments_and_invalid_trace_comparison`: an abandoned completed step contributes its reserved-resource duration once, repeated useful steps are not double counted, different seed/arrivals/termination settings cannot be compared as a direct policy experiment.
- [ ] Run `python -m pytest bench/test_metrics.py`; expect failure before metric implementation.
- [ ] Pre-register `bench/traces/contention.json` with pool `2000m / 2048 MiB / 0 GPU`, one queue, min-run 3 s and cooldown 5 s. Submit low-priority 180-step jobs at offsets 0, 1 and 2 s with `(750m,512MiB)`, `(750m,768MiB)`, `(500m,512MiB)` and checkpoint cadence 8, 18, 30 steps, respectively; each uses a 250 ms step delay. Submit 8-step priority-100 jobs `(1000m,512MiB)` at 25, 27 and 31 s, and a second identical batch of low jobs at 35, 36 and 37 s plus urgent jobs at 65, 67 and 71 s. One 750m worker per batch suppresses telemetry for attempt-active seconds 10–35 (durable checkpoint writes continue). Use the five fixed seeds above. An uncontended trace runs one 30-step job on the same pool with the same step delay. For cooperative experiments use 5 s `UseLastCommitted` grace for both preemptive policies. Freeze trace files and checksums before running any comparisons.
- [ ] Use the local PyTorch trainer for every replay. Add benchmark-only `--mute-telemetry-active-seconds 10:35` and `--event-log /checkpoints/bench-events.jsonl` arguments; jobs still check control and publish durable checkpoints while suppressing progress reports. Keep submissions pegged to trace offsets on a monotonic clock, not contingent on a policy-dependent prior Job start.
- [ ] Implement trace replay and report generation. Use identical per-seed jobs, cap and termination settings; reject comparisons on a mismatched trace/config hash. Track completed and invalidated step spans across attempts, reserved resources and running time; instrument benchmark-only step and resume events on the PVC and fail evidence collection rather than imputing missing events. Report partial-step uncertainty. Measure wasted CPU/GPU seconds separately, recomputed steps, productive utilization, urgent p50/p95 submit-to-admit, makespan, per-priority wait/slowdown, checkpoint/recovery overhead, retries/recovery success, duplicate admissions, violations and restart evidence. Keep every seed, including failures; publish median/range and the specified target calculation. Compare immediate policies first; report grace separately with its cost in queue latency.
- [ ] Run `python -m pytest bench/test_metrics.py`, one scaled quick benchmark that creates genuine competing jobs, and then the frozen repeated contention and overhead experiments as release workloads. Verify arrival/seed checksums match and publish raw results, variance, honest target scores and any limitations. Exercise the clean Helm install, CLI demo and Grafana with a real CPU cluster before release. If hardware is available, run the single-pod GPU checkpoint/preempt/resume smoke and record device/environment; otherwise explicitly mark it unvalidated.
- [ ] Package and document the versioned source, SDK wheel, controller and example OCI images, Helm chart, CLI binaries, API, operations/fencing and storage retention, dashboard and repeatable demo. `hack/release-check.sh <version>` must validate version-matched artifacts and documented install inputs before tag or publication; use registry credentials only through the configured release environment.
- [ ] Commit `release: package v1.0 and publish reproducible scheduler evidence`.

## Release evidence map

| Product requirement | Evidence owner |
|---|---|
| Helm, CRDs, dedicated pool, CPU/GPU requests, shared cap and queue caps | 1–3, 10; hardware validation in 11 |
| Priority/FIFO, aging, same-queue preemption, backfill, cooldown, bounded search and fallback | 6–7 |
| Durable and exact restoration, PyTorch and LoRA, grace and failed-storage handling | 4–5, 7–8, 10 |
| Restart, unschedulable placement, lost node, retries and manual controls | 2–3, 7–10 |
| Status, CLI, metrics, events and dashboard | 9–10 |
| Automated acceptance, fixed-trace comparisons, performance targets and released artifacts | 10–11 |
