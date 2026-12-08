# Live CPU acceptance

On 2026-12-07, the [CPU walkthrough](../../../docs/demo.md) ran on a disposable Kubernetes 1.34.0 kind cluster in a Linux arm64 guest. Helm reported `deployed`, and the controller established a nonzero writer epoch before submissions.

- `pytorch-demo` reached `Running` with an accepted checkpoint. `lora-demo` arrived at higher priority in the same full queue.
- The stored decision was `CheckpointAware` / `PreemptionRequired` and named the first PyTorch attempt as the victim.
- Both jobs reached `Succeeded`; the final PyTorch status confirmed attempt 2 or later and non-null `drainedAt`.
- The [dashboard capture](grafana-live-cpu.webp) shows real reservation and occupancy series. The matching [Prometheus sample](live-metrics.json) recorded one preemption decision and one restore observation.

The separate [GitHub CPU kind acceptance run](https://github.com/Ayushjain8541/Kube-ML/actions/runs/47802003125) exercised six end-to-end cases, including recovery from an exact saved optimizer state. This walkthrough does not validate GPU hardware, a production StorageClass, or production cluster failover.
