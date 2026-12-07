package controller

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/accounting"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"
	"kubeml.dev/scheduler/internal/observability"
	"kubeml.dev/scheduler/internal/policy"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Preemption advances the namespace's one durable decision. Job effects are
// authorized exclusively by a persisted STOP, never by raw worker reports.
type Preemption struct{ scheduler *Scheduler }

func (p Preemption) Advance(ctx context.Context, snap ledger.Snapshot, now time.Time) (time.Duration, error) {
	s := p.scheduler
	if snap.State.Epoch != s.attempts.WriterEpoch() {
		return 0, ledger.ErrConflict
	}
	d := snap.State.Decision
	if d == nil {
		return 0, nil
	}
	if d.Phase == ledger.DecisionStop {
		var problems error
		for _, victim := range d.Victims {
			if h, held := snap.State.Holds[victim.Key]; held {
				if err := p.drain(ctx, d, h); err != nil {
					problems = errors.Join(problems, err)
				}
			}
		}
		return observationInterval, problems
	}
	v, err := s.view(ctx, snap, now, true)
	if err != nil {
		return 0, err
	}
	job, queue := v.incoming(d)
	if job == nil || queue.Generation != d.QueueGeneration || !stillNeedsVictims(v, d, now) {
		return time.Millisecond, p.abort(ctx, snap, job, "PreemptionNoLongerFeasible")
	}
	allCommitted, allAck := true, true
	for i, victim := range d.Victims {
		h := snap.State.Holds[victim.Key]
		allCommitted = allCommitted && hasCheckpoint(v.jobs[victim.Key.JobUID], h)
		allAck = allAck && acceptedAck(d, h, d.Baselines[i])
	}
	// No ConfigMap LIST is needed for immediate mode, expiry fallback, or a
	// victim set without durable acknowledgement receipts for every member.
	now = s.now().UTC()
	expired := !now.Before(d.Deadline)
	ready := (d.Expiry == "" && allCommitted) || (d.Expiry != "" && !expired && allAck) ||
		(expired && d.Expiry == api.GraceExpiryUseLastCommitted && allCommitted)
	if ready {
		if err := p.confirmParents(ctx, v, d); err != nil {
			return 0, err
		}
		if d.Expiry != "" && !expired {
			if !s.now().Before(d.Deadline) {
				return time.Millisecond, nil
			}
			ready, err = s.currentAcks(ctx, d, snap.State.Holds)
			if err != nil {
				return 0, err
			}
			now = s.now().UTC()
			if !now.Before(d.Deadline) {
				return time.Millisecond, nil
			}
		}
	}
	if ready {
		next := *d
		next.Phase = ledger.DecisionStop
		snap.State.Decision = &next
		if _, err := s.store.Update(ctx, snap, snap.State); err != nil {
			return 0, err
		}
		message := "Preemption stop authorized; waiting for verified retirement of the victims"
		if expired && d.Expiry == api.GraceExpiryUseLastCommitted {
			message = "Preemption stop authorized using last committed checkpoints after grace expired; waiting for verified retirement"
		}
		s.observeGrace(ctx, d, now, "StopAuthorized", corev1.EventTypeNormal, message)
		return time.Millisecond, s.projectDecision(ctx, job, queue, &next, "WaitingForDrain", now)
	}
	if expired || d.Expiry == "" {
		return time.Millisecond, p.abort(ctx, snap, job, "CheckpointGraceExpired")
	}
	var problems error
	for _, victim := range d.Victims {
		problems = errors.Join(problems, s.attempts.PublishAutomaticRequest(ctx, victim.Key, now))
	}
	return min(observationInterval, max(time.Millisecond, d.Deadline.Sub(s.now()))), problems
}

func stillNeedsVictims(v namespaceView, d *ledger.Decision, now time.Time) bool {
	// Re-evaluate only the planned victim set, but keep other queue heads in
	// the same queue. A smaller feasible set or a new head needs a new proposal.
	in := policy.Snapshot{PoolFree: v.policy.PoolFree}
	for _, q := range v.policy.Queues {
		if q.UID == d.Queue.UID {
			in.Queues = append(in.Queues, q)
			break
		}
	}
	for _, j := range v.policy.Pending {
		if j.QueueUID == d.Queue.UID {
			in.Pending = append(in.Pending, j)
		}
	}
	for _, a := range v.policy.Running {
		if slices.ContainsFunc(d.Victims, func(x ledger.AttemptIdentity) bool { return x.Key == a.Key }) {
			in.Running = append(in.Running, a)
		}
	}
	pick := policy.Evaluate(in, now)
	return pick.IncomingUID == d.Incoming.Key.JobUID && len(pick.Victims) == len(d.Victims)
}

func (p Preemption) confirmParents(ctx context.Context, v namespaceView, d *ledger.Decision) error {
	s := p.scheduler
	var queue api.TrainingQueue
	q := v.queues[d.Queue.Name]
	if err := s.live.Get(ctx, client.ObjectKeyFromObject(q), &queue); err != nil {
		return changedSubject(err)
	}
	if queue.UID != q.UID || queue.Generation != q.Generation || !queue.DeletionTimestamp.IsZero() {
		return ledger.ErrConflict
	}
	confirm := func(key ledger.AttemptKey) error {
		old := v.jobs[key.JobUID]
		var job api.TrainingJob
		if err := s.live.Get(ctx, client.ObjectKeyFromObject(old), &job); err != nil {
			return changedSubject(err)
		}
		if job.UID != old.UID || job.ResourceVersion != old.ResourceVersion || !runnable(&job) {
			return ledger.ErrConflict
		}
		return nil
	}
	if err := confirm(d.Incoming.Key); err != nil {
		return err
	}
	for _, victim := range d.Victims {
		if err := confirm(victim.Key); err != nil {
			return err
		}
	}
	return nil
}

func changedSubject(err error) error {
	if apierrors.IsNotFound(err) {
		return ledger.ErrConflict
	}
	return err
}

func (p Preemption) abort(ctx context.Context, snap ledger.Snapshot, job *api.TrainingJob, reason string) error {
	s := p.scheduler
	d := snap.State.Decision
	snap.State.Decision = nil
	if _, err := s.store.Update(ctx, snap, snap.State); err != nil {
		return err
	}
	s.observeGrace(ctx, d, s.now().UTC(), reason, corev1.EventTypeWarning, "Preemption grace ended without authorizing stop")
	var problems error
	for _, victim := range d.Victims {
		if err := s.attempts.RemoveStaleAutomaticRequest(ctx, victim.Key); err != nil && !errors.Is(err, execution.ErrUnauthorized) {
			problems = errors.Join(problems, err)
		}
	}
	if job != nil {
		before := job.Status.DeepCopy()
		job.Status.QueueReason = reason
		job.Status.ObservedGeneration = job.Generation
		if !reflect.DeepEqual(*before, job.Status) {
			problems = errors.Join(problems, s.live.Status().Update(ctx, job))
		}
	}
	return problems
}

// Retract abandoned automatic requests even on a takeover with a different
// decision. Cleanup is independent of starting/observing the attempt.
func (s *Scheduler) pruneCheckpointRequests(ctx context.Context, snap ledger.Snapshot) error {
	var problems error
	for key, h := range snap.State.Holds {
		if h.PermittedAt.IsZero() {
			continue
		}
		if err := s.attempts.RemoveStaleAutomaticRequest(ctx, key); err != nil && !errors.Is(err, execution.ErrUnauthorized) {
			problems = errors.Join(problems, err)
		}
	}
	return problems
}

func (p Preemption) drain(ctx context.Context, d *ledger.Decision, h ledger.Hold) error {
	s := p.scheduler
	// Revalidate the exact persisted STOP and writer before Stop can stage
	// standalone intent. STOP cannot be cleared with a held victim.
	latest, err := s.lifecycle.snapshot(ctx)
	if err != nil {
		return err
	}
	if latest.State.Decision == nil || latest.State.Decision.ID != d.ID || !isStopVictim(latest.State.Decision, h.Key) {
		return ledger.ErrConflict
	}
	out, err := s.attempts.Stop(ctx, h.Key)
	if errors.Is(err, ledger.ErrConflict) || apierrors.IsConflict(err) {
		return err
	}
	if !out.Stopped || err != nil {
		return errors.Join(err, s.projectVictim(ctx, d, h.Key, out, err))
	}
	if err := s.lifecycle.RecordRetirement(ctx, h.Key); err != nil {
		return err
	}
	if err := s.projectVictim(ctx, d, h.Key, out, nil); err != nil {
		return err
	}
	latest, err = s.lifecycle.snapshot(ctx)
	if err != nil {
		return err
	}
	delete(latest.State.Holds, h.Key)
	_, err = s.store.Update(ctx, latest, latest.State)
	return err
}

func (s *Scheduler) projectVictim(ctx context.Context, d *ledger.Decision, key ledger.AttemptKey, stop execution.StopResult, cleanupErr error) error {
	snap, err := s.lifecycle.snapshot(ctx)
	if err != nil {
		return err
	}
	h, held := snap.State.Holds[key]
	if !held || snap.State.Decision == nil || snap.State.Decision.ID != d.ID || !isStopVictim(snap.State.Decision, key) {
		return ledger.ErrConflict
	}
	var job api.TrainingJob
	if err := s.live.Get(ctx, client.ObjectKey{Namespace: s.attempts.Namespace(), Name: h.JobName}, &job); err != nil {
		return client.IgnoreNotFound(err)
	}
	cancelling := !job.DeletionTimestamp.IsZero() || job.Spec.DesiredState == api.DesiredStateCancel
	if job.UID != key.JobUID || (!stop.Stopped && !cancelling && (cleanupErr != nil || !runnable(&job))) {
		return nil
	}
	attempt := job.Status.Attempt
	if attempt == nil || attempt.Number != key.Number || stop.Stopped && attempt.DrainedAt == nil {
		return ledger.ErrConflict
	}
	before := job.Status.DeepCopy()
	job.Status.ObservedGeneration = job.Generation
	job.Status.LastDecision = decisionStatus(d)
	if stop.Stopped {
		meta.RemoveStatusCondition(&job.Status.Conditions, ConditionDrainPending)
		attempt.OutcomeReason = "Preempted"
		until := ceilTime(h.RetiredAt.Add(time.Duration(d.CooldownSeconds)*time.Second), time.Second)
		if d.CooldownSeconds > 0 && (job.Status.CooldownUntil == nil || job.Status.CooldownUntil.Time.Before(until)) {
			cooldown := metav1.NewTime(until)
			job.Status.CooldownUntil = &cooldown
		}
		if runnable(&job) {
			job.Status.Phase, job.Status.QueueReason = api.PhaseQueued, "Preempted"
			queued := metav1.NewTime(ceilTime(h.RetiredAt, time.Second))
			job.Status.QueuedSince = &queued
			meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: api.ConditionQueued, Status: metav1.ConditionTrue,
				ObservedGeneration: job.Generation, Reason: "Preempted", Message: "Worker drained after voluntary preemption"})
		}
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: api.ConditionAdmitted, Status: metav1.ConditionFalse,
			ObservedGeneration: job.Generation, Reason: "Drained", Message: "The native attempt was voluntarily retired"})
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: api.ConditionRunning, Status: metav1.ConditionFalse,
			ObservedGeneration: job.Generation, Reason: "Drained", Message: "The worker is no longer executing"})
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: api.ConditionPreempting, Status: metav1.ConditionFalse,
			ObservedGeneration: job.Generation, Reason: "Drained", Message: "Native attempt retired"})
	} else if cancelling {
		setDrainPending(&job, stop, cleanupErr)
	} else {
		job.Status.Phase = api.PhasePreempting
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: api.ConditionPreempting, Status: metav1.ConditionTrue,
			ObservedGeneration: job.Generation, Reason: "StopAuthorized", Message: "Waiting for verified execution stop and retirement"})
	}
	if reflect.DeepEqual(*before, job.Status) {
		return nil
	}
	latest, err := s.lifecycle.snapshot(ctx)
	if err != nil {
		return err
	}
	if latest.State.Holds[key] != h || !isStopVictim(latest.State.Decision, key) || latest.State.Decision.ID != d.ID {
		return ledger.ErrConflict
	}
	// Status is a UID/RV CAS too; never project to a replaced or newly
	// terminal parent based on this observation.
	return s.lifecycle.updateStatus(ctx, &job, before)
}

func (s *Scheduler) propose(ctx context.Context, snap ledger.Snapshot, v namespaceView, choice policy.Decision, now time.Time) error {
	j := v.jobs[choice.IncomingUID]
	q := v.queues[j.Spec.QueueName]
	d := &ledger.Decision{ID: execution.AutomaticRequestPrefix + string(uuid.NewUUID()), Incoming: ledger.AttemptIdentity{Key: nextAttempt(j), JobName: j.Name},
		Phase: ledger.DecisionGrace, StartedAt: now, Deadline: now.Add(time.Duration(q.Spec.GraceSeconds) * time.Second).UTC(), Reason: choice.Reason,
		Queue: ledger.ObjectIdentity{Name: q.Name, UID: q.UID}, IncomingGeneration: j.Generation, QueueGeneration: q.Generation,
		Policy: q.Spec.Policy, CooldownSeconds: q.Spec.CooldownSeconds, CostFallback: choice.Loss.UsedFallback,
		Cost:    api.SchedulingCostStatus{CPUMilliCoreSeconds: costMillis(choice.Loss.CPUCoreSeconds), GPUMilliseconds: costMillis(choice.Loss.GPUSeconds)},
		Victims: make([]ledger.AttemptIdentity, 0, len(choice.Victims)), Baselines: make([]int64, 0, len(choice.Victims))}
	if q.Spec.GraceSeconds > 0 {
		d.Expiry = q.Spec.GraceExpiry
	}
	for _, key := range choice.Victims {
		h := snap.State.Holds[key]
		d.Victims = append(d.Victims, ledger.AttemptIdentity{Key: key, JobName: h.JobName})
		d.Baselines = append(d.Baselines, h.Report.Checkpoint.Sequence)
	}
	snap.State.Decision = d
	if _, err := s.store.Update(ctx, snap, snap.State); err != nil {
		return err
	}
	if o := s.lifecycle.observer; o != nil {
		o.metrics.Decision(observability.QueueKey(d.Queue), d.Policy, d.Reason, d.CostFallback)
		s.emitDecision(ctx, d, "proposed", d.Reason, corev1.EventTypeNormal, fmt.Sprintf(
			"Entered checkpoint grace for %d victim attempts (%s, estimated cost %d millicore-seconds and %d GPU-milliseconds, telemetry fallback=%t, effective priority=%d)",
			len(d.Victims), d.Policy, d.Cost.CPUMilliCoreSeconds, d.Cost.GPUMilliseconds, d.CostFallback,
			policy.EffectivePriority(pendingView(j, q, now), q.Spec)))
	}
	return s.projectDecision(ctx, j, q, d, "CheckpointGrace", now)
}

func costMillis(value float64) int64 {
	ms := math.Round(value * 1000)
	if ms >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(ms)
}

func decisionStatus(d *ledger.Decision) *api.SchedulingDecisionStatus {
	ids := make([]string, len(d.Victims))
	for i, victim := range d.Victims {
		ids[i] = execution.AttemptID(victim.Key)
	}
	return &api.SchedulingDecisionStatus{ID: d.ID, Policy: d.Policy, VictimAttemptIDs: ids, Reason: d.Reason, Fallback: d.CostFallback, Cost: d.Cost}
}

func (s *Scheduler) projectDecision(ctx context.Context, j *api.TrainingJob, q *api.TrainingQueue, d *ledger.Decision, reason string, now time.Time) error {
	before := j.Status.DeepCopy()
	j.Status.Phase, j.Status.QueueReason = api.PhaseQueued, reason
	j.Status.ObservedGeneration = j.Generation
	j.Status.EffectivePriority = policy.EffectivePriority(pendingView(j, q, now), q.Spec)
	j.Status.LastDecision = decisionStatus(d)
	meta.SetStatusCondition(&j.Status.Conditions, metav1.Condition{Type: api.ConditionQueued, Status: metav1.ConditionTrue,
		ObservedGeneration: j.Generation, Reason: reason, Message: "Preemption decision pending admission"})
	if reflect.DeepEqual(*before, j.Status) {
		return nil
	}
	return s.live.Status().Update(ctx, j)
}

func nextAttempt(j *api.TrainingJob) ledger.AttemptKey {
	number := int64(1)
	if j.Status.Attempt != nil {
		number = j.Status.Attempt.Number + 1 // pendingJob excludes exhaustion
	}
	return ledger.AttemptKey{JobUID: j.UID, Number: number}
}

func (v namespaceView) incoming(d *ledger.Decision) (*api.TrainingJob, *api.TrainingQueue) {
	j, q := v.jobs[d.Incoming.Key.JobUID], v.queues[d.Queue.Name]
	if j == nil || q == nil || j.Name != d.Incoming.JobName || j.Generation != d.IncomingGeneration ||
		!pendingJob(j) || nextAttempt(j) != d.Incoming.Key || j.Spec.QueueName != q.Name || q.UID != d.Queue.UID {
		return nil, nil
	}
	if !slices.ContainsFunc(v.policy.Pending, func(p policy.PendingJob) bool { return p.UID == j.UID }) {
		return nil, nil
	}
	return j, q
}

// directDuringDecision cannot borrow future capacity. The hypothetical release
// is applied once for each still-held victim, and only the incoming queue's
// other jobs share its projected queue cap.
func directDuringDecision(v namespaceView, snap ledger.Snapshot) policy.Snapshot {
	d := snap.State.Decision
	in := v.policy
	in.Running = nil
	if i := slices.IndexFunc(in.Pending, func(j policy.PendingJob) bool { return j.UID == d.Incoming.Key.JobUID }); i >= 0 {
		in.Pending = slices.Delete(slices.Clone(in.Pending), i, i+1)
	}
	job, q := v.incoming(d)
	if job == nil {
		return in
	}
	var release api.Resources
	for _, victim := range d.Victims {
		if h, held := snap.State.Holds[victim.Key]; held {
			release, _ = accounting.Add(release, h.Resources) // subset of the validated hold sum
		}
	}
	poolAfter := projected(in.PoolFree, release)
	queueAfter := projected(subtract(q.Spec.Budget, v.reserved[q.UID]), release)
	need := job.Spec.Resources
	if !accounting.Fits(need, poolAfter) || !accounting.Fits(need, queueAfter) {
		return in // incoming cannot be admitted even after authorized drains
	}
	in.PoolFree = capFree(in.PoolFree, subtract(poolAfter, need))
	in.Queues = slices.Clone(in.Queues)
	for i := range in.Queues {
		if in.Queues[i].UID == q.UID {
			in.Queues[i].Free = capFree(in.Queues[i].Free, subtract(queueAfter, need))
			break
		}
	}
	return in
}

func projected(free, released api.Resources) api.Resources {
	return api.Resources{CPUMilli: free.CPUMilli + released.CPUMilli, MemoryBytes: free.MemoryBytes + released.MemoryBytes, GPUs: free.GPUs + released.GPUs}
}

func capFree(a, b api.Resources) api.Resources {
	return api.Resources{CPUMilli: min(a.CPUMilli, b.CPUMilli), MemoryBytes: min(a.MemoryBytes, b.MemoryBytes), GPUs: min(a.GPUs, b.GPUs)}
}
func victimsHeld(d *ledger.Decision, snap ledger.Snapshot) bool {
	for _, victim := range d.Victims {
		if _, held := snap.State.Holds[victim.Key]; held {
			return true
		}
	}
	return false
}

func (s *Scheduler) completeStop(ctx context.Context, snap ledger.Snapshot, v namespaceView, now time.Time) error {
	d := snap.State.Decision
	if j, q := v.incoming(d); j != nil && accounting.Fits(j.Spec.Resources, v.policy.PoolFree) &&
		accounting.Fits(j.Spec.Resources, subtract(q.Spec.Budget, v.reserved[q.UID])) {
		// Preserve the original decision even if the status write at proposal
		// or STOP failed before a leader change. No direct marker is needed.
		if err := s.projectDecision(ctx, j, q, d, "WaitingForDrain", now); err != nil {
			return err
		}
		// The proposal counted this decision; completing its admission is not another choice.
		if err := s.lifecycle.admitFrom(ctx, j, q, snap, now, ""); err != nil {
			return err
		}
	}
	latest, err := s.lifecycle.snapshot(ctx)
	if err != nil {
		return err
	}
	if latest.State.Decision == nil || latest.State.Decision.ID != d.ID || latest.State.Decision.Phase != ledger.DecisionStop {
		return ledger.ErrConflict
	}
	latest.State.Decision = nil
	_, err = s.store.Update(ctx, latest, latest.State)
	if err == nil {
		s.emitDecision(ctx, d, "completed", "VictimsDrained", corev1.EventTypeNormal, "All victims of the preemption decision have retired and their holds were released")
	}
	return err
}
