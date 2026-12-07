# API and CLI

The namespace-scoped API group is `scheduling.kubeml.io/v1alpha1`. The served resources are `TrainingJob` (`tj`) and `TrainingQueue` (`tq`). Both have status subresources; clients set intent in `spec`, not `status`. Kubernetes performs schema and immutability validation; use `kubectl explain trainingjob.spec` or `kubectl explain trainingqueue.spec` against your installation for the served schema.

## TrainingJob

| Field | Contract |
| --- | --- |
| `queueName` | Existing queue in the same namespace. Its absence prevents admission. |
| `image`, `command`, `args` | One training container. Command is an argv array, not a shell command. Use compatible SDK integration to recover checkpoints. |
| `resources` | `cpuMilli` and `memoryBytes` are positive integers; `gpus` is a nonnegative `nvidia.com/gpu` device count, default 0. |
| `priority` | Integer, default 0. Larger means more urgent; effective priority may include aging. |
| `checkpoint` | Positive storage `size`; optional `storageClassName` (default StorageClass if omitted). `retainVersions` defaults to 2, `allowOlderFallback` to false, and `pvcOnDelete` to `Delete`. |
| `maxCrashRetries`, `maxPlacementRetries` | Separate bounded budgets; 2 each by default. Zero disables that class of retry. |
| `desiredState` | `Run` (default), `Suspend`, or irreversible `Cancel`. The other spec fields are immutable. |

Lifecycle phases: `Queued`, `Admitted`, `Running`, `Preempting`, `Suspended`, `Succeeded`, `Failed` and `Cancelled`. A successful intent write does not imply that observed phase already changed. `CheckpointRequested` means a cooperative request is pending; `StopAuthorized` means its stop is permitted, not that the old Pod is gone. `SuspendBlocked=True` with `CheckpointDeadlineExceeded` means the worker can still be running. `DrainPending` can indicate unconfirmed execution stop, native cleanup, or checkpoint PVC cleanup.

`status.attempt.number`, native references and `admittedAt` identify the current/latest attempt. `drainedAt` is the native retirement timestamp; `outcomeReason` labels the applied outcome of that exact retired attempt (`Preempted`, `RestoreFailed`, etc.). `status.retry` records awarded retry budgets and a `notBefore` eligibility deadline. An accepted `latestCheckpoint` is a scheduling observation, not a promise about what can be restored from disk. `CheckpointRestoreRequired=True` persists after a permit that may have allowed work, even if no report was received. `lastDecision` records policy, victim attempt IDs, reason, cost dimensions and whether scheduling used fallback estimation.

## TrainingQueue

| Field | Meaning/default |
| --- | --- |
| `budget` | Same units as job requests. It is a ceiling, not capacity reserved independently of the shared pool. |
| `policy` | `FIFO` (default), `PriorityOnly`, or `CheckpointAware`. Preemption is same-queue only. |
| `backfill` | False by default. When true, use the head's surplus only. |
| `agingIntervalSeconds`, `agingMaxBoost` | Disable aging with zero (default for both), or set an interval and bounded boost. |
| `minRunSeconds`, `cooldownSeconds` | 30 and 60 respectively; zero disables the corresponding delay. |
| `telemetryMaxAgeSeconds`, `recoveryAllowanceSeconds` | 15 and 5. Costs fall back conservatively when current-attempt telemetry is stale. |
| `cpuWeight`, `gpuWeight` | Positive integers, 1 each. Used only to rank checkpoint-aware candidates. |
| `placementTimeoutSeconds`, `startupTimeoutSeconds` | 120 each. The first covers unbound placement; the second covers startup after binding. |
| `graceSeconds`, `graceExpiry` | 0 selects immediate preemption. Nonzero requests a checkpoint; expiry defaults to `UseLastCommitted`, or can be `Abort`. |

`status.reserved` counts ledger holds including draining attempts. `status.occupied` independently measures bound execution; do not sum the two. A cap reduction below current use blocks further admission and surfaces `BudgetExceeded`, without discarding existing holds.

## CLI

```text
kubeml version
kubeml [--kubeconfig FILE] [-n NAMESPACE] submit -f FILE|-
kubeml [--kubeconfig FILE] [-n NAMESPACE] status JOB [-o json]
kubeml [--kubeconfig FILE] [-n NAMESPACE] decisions JOB [-o json]
kubeml [--kubeconfig FILE] [-n NAMESPACE] suspend|resume|cancel JOB
```

The CLI uses the selected kubeconfig's current context and Kubernetes authorization. It submits one strict `TrainingJob`; a namespace in the manifest must match the selected one. Status and decisions require `get`; lifecycle commands patch only `spec.desiredState` and require `patch`. Do not grant users the controller's ledger, native Job, Pod-finalizer or fencing permissions.
