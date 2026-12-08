# Replay report

GPU: **unvalidated**. No GPU seconds are inferred from CPU evidence.

Mode: `immediate`. Frozen trace SHA-256: `cd49d79b6e05d7645daab430d778e454f21efb15ee1b5dfa422915109fed0c06`.

Planned-arrival validity: send lateness must be in `[0, 1000000000]` ns (1 s, inclusive).

## Run outcomes

| Policy | Seed | Outcome |
| --- | ---: | --- |
| FIFO | 11 | Measured |
| PriorityOnly | 11 | Measured |
| CheckpointAware | 11 | Measured |
| FIFO | 19 | Measured |
| PriorityOnly | 19 | Measured |
| CheckpointAware | 19 | Measured |
| FIFO | 29 | Measured |
| PriorityOnly | 29 | Measured |
| CheckpointAware | 29 | Measured |
| FIFO | 37 | Measured |
| PriorityOnly | 37 | Measured |
| CheckpointAware | 37 | Measured |
| FIFO | 43 | Measured |
| PriorityOnly | 43 | Measured |
| CheckpointAware | 43 | Measured |

## FIFO: 5 measured; failed seeds: []

| Per-seed metric | Median | Min | Max |
| --- | ---: | ---: | ---: |
| budget_violation_transitions | 0 | 0 | 0 |
| checkpoint_s | 0.0316203 | 0.0201457 | 0.0347213 |
| crash_retries | 0 | 0 | 0 |
| duplicate_admissions | 0 | 0 | 0 |
| fallback_decisions | 0 | 0 | 0 |
| makespan_s | 18.6113 | 17.3942 | 21.5413 |
| p0_slowdown_p50 | 2.06792 | 1.93269 | 2.15413 |
| p0_wait_p50_s | 0.0109241 | 0.00947475 | 0.0804474 |
| p0_wait_p95_s | 0.0109241 | 0.00947475 | 0.0804474 |
| partial_steps | 0 | 0 | 0 |
| placement_retries | 0 | 0 | 0 |
| preemptions | 0 | 0 | 0 |
| productive_cpu_utilization | 0.152029 | 0.131846 | 0.162674 |
| recomputed_steps | 0 | 0 | 0 |
| recoveries | 0 | 0 | 0 |
| recovery_s | 0 | 0 | 0 |
| stop_authorizations | 0 | 0 | 0 |
| successful_jobs | 1 | 1 | 1 |
| useful_cpu_core_s | 5.65892 | 5.65589 | 5.68026 |
| waste_cpu_core_s | 0 | 0 | 0 |
| worker_running_s | 9 | 9 | 10 |

## PriorityOnly: 5 measured; failed seeds: []

| Per-seed metric | Median | Min | Max |
| --- | ---: | ---: | ---: |
| budget_violation_transitions | 0 | 0 | 0 |
| checkpoint_s | 0.0186874 | 0.0129076 | 0.0465274 |
| crash_retries | 0 | 0 | 0 |
| duplicate_admissions | 0 | 0 | 0 |
| fallback_decisions | 0 | 0 | 0 |
| makespan_s | 18.5532 | 17.3408 | 18.6588 |
| p0_slowdown_p50 | 2.06146 | 1.92676 | 2.07319 |
| p0_wait_p50_s | 0.00794983 | 0.00708413 | 0.0109706 |
| p0_wait_p95_s | 0.00794983 | 0.00708413 | 0.0109706 |
| partial_steps | 0 | 0 | 0 |
| placement_retries | 0 | 0 | 0 |
| preemptions | 0 | 0 | 0 |
| productive_cpu_utilization | 0.152583 | 0.151564 | 0.163137 |
| recomputed_steps | 0 | 0 | 0 |
| recoveries | 0 | 0 | 0 |
| recovery_s | 0 | 0 | 0 |
| stop_authorizations | 0 | 0 | 0 |
| successful_jobs | 1 | 1 | 1 |
| useful_cpu_core_s | 5.65715 | 5.65598 | 5.66182 |
| waste_cpu_core_s | 0 | 0 | 0 |
| worker_running_s | 9 | 9 | 9 |

## CheckpointAware: 5 measured; failed seeds: []

| Per-seed metric | Median | Min | Max |
| --- | ---: | ---: | ---: |
| budget_violation_transitions | 0 | 0 | 0 |
| checkpoint_s | 0.0221927 | 0.0138815 | 0.053147 |
| crash_retries | 0 | 0 | 0 |
| duplicate_admissions | 0 | 0 | 0 |
| fallback_decisions | 0 | 0 | 0 |
| makespan_s | 17.7445 | 17.2078 | 18.5105 |
| p0_slowdown_p50 | 1.97161 | 1.91197 | 2.05672 |
| p0_wait_p50_s | 0.00772262 | 0.007514 | 0.0706022 |
| p0_wait_p95_s | 0.00772262 | 0.007514 | 0.0706022 |
| partial_steps | 0 | 0 | 0 |
| placement_retries | 0 | 0 | 0 |
| preemptions | 0 | 0 | 0 |
| productive_cpu_utilization | 0.159319 | 0.152802 | 0.16444 |
| recomputed_steps | 0 | 0 | 0 |
| recoveries | 0 | 0 | 0 |
| recovery_s | 0 | 0 | 0 |
| stop_authorizations | 0 | 0 | 0 |
| successful_jobs | 1 | 1 | 1 |
| useful_cpu_core_s | 5.65636 | 5.65407 | 5.65932 |
| waste_cpu_core_s | 0 | 0 | 0 |
| worker_running_s | 9 | 9 | 9 |

## FIFO vs PriorityOnly

- `baseline_mean_waste_cpu_core_s`: 0.0
- `candidate_mean_waste_cpu_core_s`: 0.0
- `waste_reduction_fraction`: None
- `baseline_urgent_p95_s`: None
- `candidate_urgent_p95_s`: None
- `urgent_samples_per_policy`: 0
- `waste`: not_evaluable
- `urgent_p95`: not_evaluable
- `reason`: release targets apply only to CheckpointAware

## CheckpointAware vs PriorityOnly

- `baseline_mean_waste_cpu_core_s`: 0.0
- `candidate_mean_waste_cpu_core_s`: 0.0
- `waste_reduction_fraction`: None
- `baseline_urgent_p95_s`: None
- `candidate_urgent_p95_s`: None
- `urgent_samples_per_policy`: 0
- `waste`: not_evaluable
- `urgent_p95`: not_evaluable
- `reason`: trace is not the preregistered contention trace

Completed optimizer intervals only; an open step contributes no estimated time. See per-job `unmeasured_partial`, durable and native evidence in raw JSON, and benchmark README for clocks and scope.
