package policy

import (
	"cmp"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"
	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/accounting"
)

// EffectivePriority adds a bounded boost for time spent eligible in the queue.
func EffectivePriority(job PendingJob, spec api.TrainingQueueSpec) int64 {
	priority := int64(job.BasePriority)
	if spec.AgingIntervalSeconds > 0 && spec.AgingMaxBoost > 0 && job.QueuedDuration > 0 {
		priority += min(int64(job.QueuedDuration/(time.Duration(spec.AgingIntervalSeconds)*time.Second)), int64(spec.AgingMaxBoost))
	}
	return priority
}

type queueHead struct {
	queue *QueueView
	job   *PendingJob
}

type rankedJob struct {
	job      *PendingJob
	head     *queueHead
	priority int64
}

// Evaluate returns one decision. now is the controller's snapshot time; no
// input is changed, and only the returned victims belong to the selected plan.
func Evaluate(in Snapshot, now time.Time) Decision {
	if len(in.Pending) == 0 {
		return Decision{}
	}
	heads := make([]queueHead, len(in.Queues))
	queues := make(map[types.UID]*queueHead, len(heads))
	for i := range in.Queues {
		q := &in.Queues[i]
		heads[i].queue = q
		queues[q.UID] = &heads[i]
	}
	pending := make([]rankedJob, 0, len(in.Pending))
	for i := range in.Pending {
		job := &in.Pending[i]
		if head := queues[job.QueueUID]; head != nil {
			pending = append(pending, rankedJob{job, head, EffectivePriority(*job, head.queue.Spec)})
		}
	}
	slices.SortFunc(pending, func(a, b rankedJob) int {
		if c := cmp.Compare(b.priority, a.priority); c != 0 {
			return c
		}
		if c := a.job.SubmittedAt.Compare(b.job.SubmittedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.job.UID, b.job.UID)
	})

	var blocked Decision
	for _, candidate := range pending {
		job, head := candidate.job, candidate.head
		q := head.queue
		if head.job != nil {
			if q.Spec.Backfill && accounting.Fits(job.Resources, surplus(head.job.Resources, q.Free)) &&
				accounting.Fits(job.Resources, surplus(head.job.Resources, in.PoolFree)) {
				return Decision{IncomingUID: job.UID, Reason: ReasonBackfill}
			}
			continue
		}
		head.job = job
		queueFits := accounting.Fits(job.Resources, q.Free)
		if queueFits && accounting.Fits(job.Resources, in.PoolFree) {
			return Decision{IncomingUID: job.UID, Reason: ReasonFits}
		}

		reason := ReasonPoolContention
		if !queueFits {
			reason = ReasonQueueBudget
		}
		if q.Spec.Policy == api.PolicyPriorityOnly || q.Spec.Policy == api.PolicyCheckpointAware {
			victims, loss := selectVictims(in, *q, candidate, now)
			if len(victims) != 0 {
				return Decision{IncomingUID: job.UID, Victims: victims, Reason: ReasonPreemptionRequired, Loss: loss}
			}
			reason = ReasonNoSafeVictims
		}
		if blocked.Reason == "" {
			blocked.Reason = reason
		}
	}
	return blocked
}

func surplus(head, free Resources) Resources {
	return Resources{
		CPUMilli:    free.CPUMilli - min(head.CPUMilli, max(0, free.CPUMilli)),
		MemoryBytes: free.MemoryBytes - min(head.MemoryBytes, max(0, free.MemoryBytes)),
		GPUs:        free.GPUs - min(head.GPUs, max(0, free.GPUs)),
	}
}
