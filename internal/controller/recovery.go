package controller

import (
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/execution"
)

type RecoveryActionKind string

const (
	Wait            RecoveryActionKind = "Wait"
	DrainAndRetry   RecoveryActionKind = "DrainAndRetry"
	DrainAndFail    RecoveryActionKind = "DrainAndFail"
	DrainAndSucceed RecoveryActionKind = "DrainAndSucceed"

	ReasonPlacementTimeout = "PlacementTimeout"
	ReasonStartupTimeout   = "StartupTimeout"
	ReasonInterrupted      = "AttemptInterrupted"
)

type RecoveryAction struct {
	Kind   RecoveryActionKind
	Reason string
}

type RetryState struct {
	PlacementRetries, CrashRetries int32
	NextAttemptAt                  time.Time
}

type Recovery struct {
	PlacementTimeout, StartupTimeout     time.Duration
	MaxPlacementRetries, MaxCrashRetries int32
}

// Next classifies observations; it does not infer stop proof or authorize
// starting from zero. The SDK alone validates the retained checkpoint on retry.
func (r Recovery) Next(obs execution.Observation, state RetryState, now time.Time) RecoveryAction {
	switch obs.Reason {
	case execution.ReasonUnschedulable:
		if obs.BoundAt.IsZero() && deadlineReached(now, obs.ReservedAt, r.PlacementTimeout) {
			return r.failure(ReasonPlacementTimeout, state)
		}
	case execution.ReasonStartupPending:
		if deadlineReached(now, obs.BoundAt, r.StartupTimeout) {
			return r.failure(ReasonStartupTimeout, state)
		}
	case execution.ReasonWorkerSucceeded:
		return RecoveryAction{DrainAndSucceed, obs.Reason}
	case execution.ReasonRestoreFailed, execution.ReasonCheckpointFailed:
		return RecoveryAction{DrainAndFail, obs.Reason}
	case execution.ReasonNodeLost, execution.ReasonWorkerExited, execution.ReasonJobMissing,
		execution.ReasonPodMissing, execution.ReasonStartupFailed, execution.ReasonAttemptTerminating:
		return r.failure(obs.Reason, state)
	}
	return RecoveryAction{Kind: Wait}
}

func (r Recovery) failure(reason string, state RetryState) RecoveryAction {
	used, limit := state.CrashRetries, r.MaxCrashRetries
	if reason == ReasonPlacementTimeout {
		used, limit = state.PlacementRetries, r.MaxPlacementRetries
	}
	if used < limit {
		return RecoveryAction{DrainAndRetry, reason}
	}
	return RecoveryAction{DrainAndFail, reason}
}

func deadlineReached(now, start time.Time, timeout time.Duration) bool {
	return !start.IsZero() && !now.Before(start.Add(timeout))
}

func retryState(job *api.TrainingJob) RetryState {
	var state RetryState
	if r := job.Status.Retry; r != nil {
		state.PlacementRetries, state.CrashRetries = r.PlacementRetries, r.CrashRetries
		if r.NotBefore != nil {
			state.NextAttemptAt = r.NotBefore.Time
		}
	}
	return state
}

func retryEligible(job *api.TrainingJob, now time.Time) bool {
	return !now.Before(retryState(job).NextAttemptAt)
}

func retryBackoff(retries int32) time.Duration {
	return min(60*time.Second, (2*time.Second)<<min(retries-1, 5))
}
