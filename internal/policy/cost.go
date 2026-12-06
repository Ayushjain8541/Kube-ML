package policy

import (
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
)

func (a *RunningAttempt) acceptedReport(now time.Time) *AttemptReport {
	r := a.Report
	if r == nil || r.Key != a.Key || r.AcceptedAt.Before(a.StartedAt) || r.AcceptedAt.After(now) {
		return nil
	}
	return r
}

func estimateLoss(a *RunningAttempt, spec api.TrainingQueueSpec, now time.Time) Cost {
	report := a.acceptedReport(now)
	maxAge := spec.TelemetryMaxAgeSeconds
	if maxAge == 0 {
		maxAge = 15 // API default
	}
	fallback := report == nil || now.Sub(report.AcceptedAt) > time.Duration(maxAge)*time.Second
	var active, recovery time.Duration
	if fallback {
		allowance := spec.RecoveryAllowanceSeconds
		if allowance == 0 {
			allowance = 5 // API default
		}
		active = now.Sub(a.StartedAt)
		recovery = time.Duration(allowance) * time.Second
		if report != nil {
			active = max(active, report.ActiveTime)
			recovery = max(recovery, report.RestoreTime)
		}
	} else {
		if a.HasCheckpoint {
			active = max(0, report.ActiveTime-report.CheckpointActiveTime)
		} else {
			active = report.ActiveTime
		}
		recovery = report.RestoreTime
	}
	seconds := active.Seconds() + recovery.Seconds()
	return Cost{
		CPUCoreSeconds: float64(a.Resources.CPUMilli) * seconds / 1000,
		GPUSeconds:     float64(a.Resources.GPUs) * seconds,
		UsedFallback:   fallback,
	}
}

func (c Cost) plus(other Cost) Cost {
	return Cost{c.CPUCoreSeconds + other.CPUCoreSeconds, c.GPUSeconds + other.GPUSeconds, c.UsedFallback || other.UsedFallback}
}

func (c Cost) weighted(spec api.TrainingQueueSpec) float64 {
	return c.CPUCoreSeconds*float64(max(1, spec.CPUWeight)) + c.GPUSeconds*float64(max(1, spec.GPUWeight))
}
