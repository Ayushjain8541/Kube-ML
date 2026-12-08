# Replay report

GPU: **unvalidated**. No GPU seconds are inferred from CPU evidence.

Mode: `cooperative`. Frozen trace SHA-256: `2a375a8ba3e6524f33313652f1d4ef655cafb719d999524cd0cb06fa1e336cfc`.

Planned-arrival validity: send lateness must be in `[0, 1000000000]` ns (1 s, inclusive).

## Run outcomes

| Policy | Seed | Outcome |
| --- | ---: | --- |
| PriorityOnly | 11 | Measured |
| CheckpointAware | 11 | Measured |
| PriorityOnly | 19 | Measured |
| CheckpointAware | 19 | Measured |
| PriorityOnly | 29 | Measured |
| CheckpointAware | 29 | Measured |
| PriorityOnly | 37 | Measured |
| CheckpointAware | 37 | Measured |
| PriorityOnly | 43 | Measured |
| CheckpointAware | 43 | Measured |

## PriorityOnly: 5 measured; failed seeds: []

| Per-seed metric | Median | Min | Max |
| --- | ---: | ---: | ---: |
| budget_violation_transitions | 0 | 0 | 0 |
| checkpoint_s | 0.348471 | 0.30943 | 0.406454 |
| crash_retries | 0 | 0 | 0 |
| duplicate_admissions | 0 | 0 | 0 |
| fallback_decisions | 0 | 0 | 0 |
| makespan_s | 177.096 | 175.92 | 177.592 |
| p0_slowdown_p50 | 2.41426 | 2.32792 | 2.49495 |
| p0_wait_p50_s | 30.5442 | 28.2991 | 33.6892 |
| p0_wait_p95_s | 84.3331 | 82.3807 | 85.4707 |
| p100_slowdown_p50 | 6.43305 | 5.66114 | 6.88701 |
| p100_wait_p50_s | 7.43003 | 7.16653 | 7.75096 |
| p100_wait_p95_s | 13.3225 | 10.2195 | 14.3516 |
| partial_steps | 2 | 1 | 3 |
| placement_retries | 0 | 0 | 0 |
| preemptions | 6 | 5 | 6 |
| productive_cpu_utilization | 0.547097 | 0.545391 | 0.550578 |
| recomputed_steps | 10 | 1 | 10 |
| recoveries | 6 | 5 | 6 |
| recovery_s | 0.0168192 | 0.0132333 | 0.0193119 |
| stop_authorizations | 4 | 3 | 4 |
| successful_jobs | 12 | 12 | 12 |
| urgent_p50_s | 7.20954 | 6.70307 | 7.67476 |
| urgent_p95_s | 13.3225 | 10.2195 | 14.3516 |
| useful_cpu_core_s | 193.716 | 193.7 | 193.777 |
| waste_cpu_core_s | 1.44968 | 0.255408 | 1.70265 |
| worker_running_s | 310 | 306 | 312 |

## CheckpointAware: 5 measured; failed seeds: []

| Per-seed metric | Median | Min | Max |
| --- | ---: | ---: | ---: |
| budget_violation_transitions | 0 | 0 | 0 |
| checkpoint_s | 0.351873 | 0.312458 | 0.378919 |
| crash_retries | 0 | 0 | 0 |
| duplicate_admissions | 0 | 0 | 0 |
| fallback_decisions | 0 | 0 | 0 |
| makespan_s | 173.469 | 171.468 | 177.551 |
| p0_slowdown_p50 | 2.42972 | 2.3306 | 2.46202 |
| p0_wait_p50_s | 31.1316 | 29.5913 | 32.7828 |
| p0_wait_p95_s | 81.3314 | 79.2859 | 85.3882 |
| p100_slowdown_p50 | 6.46604 | 6.02609 | 6.97496 |
| p100_wait_p50_s | 7.43691 | 7.03157 | 8.18911 |
| p100_wait_p95_s | 13.2194 | 13.1277 | 14.5954 |
| partial_steps | 2 | 0 | 3 |
| placement_retries | 0 | 0 | 0 |
| preemptions | 6 | 6 | 6 |
| productive_cpu_utilization | 0.55819 | 0.545521 | 0.56543 |
| recomputed_steps | 10 | 0 | 17 |
| recoveries | 6 | 6 | 6 |
| recovery_s | 0.0169938 | 0.016567 | 0.0198983 |
| stop_authorizations | 4 | 4 | 4 |
| successful_jobs | 12 | 12 | 12 |
| urgent_p50_s | 7.1478 | 6.88119 | 7.65057 |
| urgent_p95_s | 13.2194 | 13.1277 | 14.5954 |
| useful_cpu_core_s | 193.69 | 193.657 | 193.906 |
| waste_cpu_core_s | 1.44996 | 0 | 2.76864 |
| worker_running_s | 311 | 305 | 315 |

## CheckpointAware vs PriorityOnly

- `baseline_mean_waste_cpu_core_s`: 1.23713209415
- `candidate_mean_waste_cpu_core_s`: 1.47384969355
- `waste_reduction_fraction`: -0.19134383508386987
- `baseline_urgent_p95_s`: 13.480471849441528
- `candidate_urgent_p95_s`: 13.489952087402344
- `urgent_samples_per_policy`: 30
- `waste`: False
- `urgent_p95`: True

Completed optimizer intervals only; an open step contributes no estimated time. See per-job `unmeasured_partial`, durable and native evidence in raw JSON, and benchmark README for clocks and scope.
