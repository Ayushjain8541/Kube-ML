// Package policy ranks pending jobs and selects safe victim attempts without
// modifying scheduler state or interacting with the cluster.
package policy

import (
	"time"

	"k8s.io/apimachinery/pkg/types"
	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"
)

type Resources = api.Resources

type Snapshot struct {
	PoolFree Resources
	Queues   []QueueView
	Pending  []PendingJob
	// Running contains only actively running attempts, not starting or draining holds.
	Running []RunningAttempt
}

type QueueView struct {
	UID  types.UID
	Spec api.TrainingQueueSpec
	Free Resources
}

type PendingJob struct {
	UID, QueueUID  types.UID
	SubmittedAt    time.Time
	QueuedDuration time.Duration // accumulated eligible queue time; excludes suspension
	BasePriority   int32
	Resources      Resources
}

type RunningAttempt struct {
	Key               ledger.AttemptKey
	QueueUID          types.UID
	EffectivePriority int64
	Resources         Resources // held reservation, not usage
	StartedAt         time.Time // start of this attempt's active interval, never the original job submit time
	CooldownUntil     time.Time
	HoldingResources  bool
	HasCheckpoint     bool           // accepted durable evidence from which the job can resume
	Report            *AttemptReport // nil if no accepted report is available
}

// AttemptReport is controller-accepted telemetry, not an unvalidated worker report.
// All durations describe this attempt only and are nonnegative.
type AttemptReport struct {
	Key                  ledger.AttemptKey
	AcceptedAt           time.Time
	CheckpointCapable    bool
	ActiveTime           time.Duration
	CheckpointActiveTime time.Duration // active time at the latest durable checkpoint (zero if from a prior attempt or absent)
	RestoreTime          time.Duration
}

type Decision struct {
	IncomingUID types.UID // empty if no plan is admissible
	Victims     []ledger.AttemptKey
	Reason      string
	Loss        Cost
}

type Cost struct {
	CPUCoreSeconds float64
	GPUSeconds     float64
	UsedFallback   bool
}

const (
	ReasonFits               = "Fits"
	ReasonPreemptionRequired = "PreemptionRequired"
	ReasonPoolContention     = "PoolContention"
	ReasonQueueBudget        = "QueueBudget"
	ReasonNoSafeVictims      = "NoSafeVictims"
	ReasonBackfill           = "Backfill"
)
