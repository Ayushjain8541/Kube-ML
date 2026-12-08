# Replay report

GPU: **unvalidated**. No GPU seconds are inferred from CPU evidence.

Mode: `immediate`. Frozen trace SHA-256: `2a375a8ba3e6524f33313652f1d4ef655cafb719d999524cd0cb06fa1e336cfc`.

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
| checkpoint_s | 0.363828 | 0.343367 | 0.415826 |
| crash_retries | 0 | 0 | 0 |
| duplicate_admissions | 0 | 0 | 0 |
| fallback_decisions | 0 | 0 | 0 |
| makespan_s | 154.061 | 152.863 | 155.992 |
| p0_slowdown_p50 | 1.86786 | 1.81556 | 1.89716 |
| p0_wait_p50_s | 30.0558 | 28.7773 | 30.5742 |
| p0_wait_p95_s | 60.9148 | 59.1329 | 62.0019 |
| p100_slowdown_p50 | 12.2536 | 10.4201 | 13.0274 |
| p100_wait_p50_s | 26.1847 | 23.2557 | 27.5339 |
| p100_wait_p95_s | 42.193 | 39.0972 | 43.3472 |
| partial_steps | 0 | 0 | 0 |
| placement_retries | 0 | 0 | 0 |
| preemptions | 0 | 0 | 0 |
| productive_cpu_utilization | 0.629714 | 0.622019 | 0.635594 |
| recomputed_steps | 0 | 0 | 0 |
| recoveries | 0 | 0 | 0 |
| recovery_s | 0 | 0 | 0 |
| stop_authorizations | 0 | 0 | 0 |
| successful_jobs | 12 | 12 | 12 |
| urgent_p50_s | 17.2292 | 14.429 | 18.3834 |
| urgent_p95_s | 42.193 | 39.0972 | 43.3472 |
| useful_cpu_core_s | 194.06 | 193.655 | 194.318 |
| waste_cpu_core_s | 0 | 0 | 0 |
| worker_running_s | 303 | 301 | 308 |

## PriorityOnly: 5 measured; failed seeds: []

| Per-seed metric | Median | Min | Max |
| --- | ---: | ---: | ---: |
| budget_violation_transitions | 0 | 0 | 0 |
| checkpoint_s | 0.348136 | 0.333808 | 0.403247 |
| crash_retries | 0 | 0 | 0 |
| duplicate_admissions | 0 | 0 | 0 |
| fallback_decisions | 0 | 0 | 1 |
| makespan_s | 177.063 | 174.334 | 182.821 |
| p0_slowdown_p50 | 2.37305 | 2.3286 | 2.42018 |
| p0_wait_p50_s | 30.1832 | 28.6831 | 31.289 |
| p0_wait_p95_s | 84.5429 | 82.1552 | 90.6485 |
| p100_slowdown_p50 | 4.55674 | 4.43988 | 4.90077 |
| p100_wait_p50_s | 1.73252 | 1.5308 | 2.3377 |
| p100_wait_p95_s | 8.34157 | 7.97973 | 9.16769 |
| partial_steps | 3 | 0 | 5 |
| placement_retries | 0 | 0 | 0 |
| preemptions | 6 | 6 | 6 |
| productive_cpu_utilization | 0.547825 | 0.530785 | 0.556753 |
| recomputed_steps | 34 | 0 | 40 |
| recoveries | 6 | 6 | 6 |
| recovery_s | 0.017026 | 0.0145377 | 0.0175837 |
| stop_authorizations | 4 | 4 | 4 |
| successful_jobs | 12 | 12 | 12 |
| urgent_p50_s | 1.63578 | 1.4082 | 2.1423 |
| urgent_p95_s | 8.34157 | 7.97973 | 9.16769 |
| useful_cpu_core_s | 193.999 | 193.682 | 194.122 |
| waste_cpu_core_s | 4.5935 | 0 | 5.55144 |
| worker_running_s | 316 | 310 | 322 |

## CheckpointAware: 5 measured; failed seeds: []

| Per-seed metric | Median | Min | Max |
| --- | ---: | ---: | ---: |
| budget_violation_transitions | 0 | 0 | 0 |
| checkpoint_s | 0.371303 | 0.34649 | 0.382785 |
| crash_retries | 0 | 0 | 0 |
| duplicate_admissions | 0 | 0 | 0 |
| fallback_decisions | 0 | 0 | 0 |
| makespan_s | 175.746 | 170.394 | 181.817 |
| p0_slowdown_p50 | 2.4003 | 2.32403 | 2.44368 |
| p0_wait_p50_s | 29.2332 | 28.5728 | 30.4945 |
| p0_wait_p95_s | 83.5405 | 78.259 | 89.6492 |
| p100_slowdown_p50 | 4.71816 | 4.30221 | 4.85901 |
| p100_wait_p50_s | 1.50579 | 1.46629 | 1.87234 |
| p100_wait_p95_s | 8.12878 | 6.94529 | 8.49597 |
| partial_steps | 2 | 0 | 2 |
| placement_retries | 0 | 0 | 0 |
| preemptions | 6 | 6 | 6 |
| productive_cpu_utilization | 0.552744 | 0.533348 | 0.567838 |
| recomputed_steps | 7 | 0 | 29 |
| recoveries | 6 | 6 | 6 |
| recovery_s | 0.0181554 | 0.0155972 | 0.0197252 |
| stop_authorizations | 4 | 4 | 4 |
| successful_jobs | 12 | 12 | 12 |
| urgent_p50_s | 1.44319 | 1.37078 | 1.77906 |
| urgent_p95_s | 8.12878 | 6.94529 | 8.49597 |
| useful_cpu_core_s | 193.908 | 193.513 | 194.285 |
| waste_cpu_core_s | 1.01341 | 0 | 4.40773 |
| worker_running_s | 310 | 303 | 317 |

## FIFO vs PriorityOnly

- `baseline_mean_waste_cpu_core_s`: 3.66800529185
- `candidate_mean_waste_cpu_core_s`: 0.0
- `waste_reduction_fraction`: 1.0
- `baseline_urgent_p95_s`: 8.35850977897644
- `candidate_urgent_p95_s`: 42.9304313659668
- `urgent_samples_per_policy`: 30
- `waste`: not_evaluable
- `urgent_p95`: not_evaluable
- `reason`: release targets apply only to CheckpointAware

## CheckpointAware vs PriorityOnly

- `baseline_mean_waste_cpu_core_s`: 3.66800529185
- `candidate_mean_waste_cpu_core_s`: 1.6265207182499999
- `waste_reduction_fraction`: 0.5565653294274159
- `baseline_urgent_p95_s`: 8.35850977897644
- `candidate_urgent_p95_s`: 8.41766619682312
- `urgent_samples_per_policy`: 30
- `waste`: True
- `urgent_p95`: True

Completed optimizer intervals only; an open step contributes no estimated time. See per-job `unmeasured_partial`, durable and native evidence in raw JSON, and benchmark README for clocks and scope.
