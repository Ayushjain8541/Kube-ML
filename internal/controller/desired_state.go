package controller

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	TrainingJobFinalizer  = "scheduling.kubeml.io/drain"
	ConditionDrainPending = "DrainPending"
	defaultSuspendGrace   = 30 * time.Second
)

// DesiredState applies lifecycle intent before the scheduler may admit or
// resume work. It shares the namespace worker's Store and tenure.
type DesiredState struct{ scheduler *Scheduler }

func (d DesiredState) Reconcile(ctx context.Context, job *api.TrainingJob, now time.Time) (bool, time.Duration, error) {
	s := d.scheduler
	if job.Namespace != s.attempts.Namespace() {
		return false, 0, execution.ErrUnauthorized
	}
	snap, err := s.lifecycle.snapshot(ctx)
	if err != nil {
		return false, 0, err
	}
	var hold ledger.Hold
	for key, h := range snap.State.Holds {
		if key.JobUID == job.UID {
			hold = h
			break
		}
	}
	var queue api.TrainingQueue
	if err := s.live.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: job.Spec.QueueName}, &queue); client.IgnoreNotFound(err) != nil {
		return false, 0, err
	}
	return d.reconcile(ctx, snap, job, &queue, hold, now)
}

func (d DesiredState) pass(ctx context.Context, snap ledger.Snapshot, v namespaceView, now time.Time) (ledger.Snapshot, time.Duration, error) {
	held := make(map[types.UID]ledger.AttemptKey, len(snap.State.Holds))
	for key := range snap.State.Holds {
		held[key.JobUID] = key
	}
	var after time.Duration
	var problems error
	step := func(job *api.TrainingJob, h ledger.Hold, q *api.TrainingQueue) error {
		handled, delay, err := d.reconcile(ctx, snap, job, q, h, now)
		if err != nil {
			problems = errors.Join(problems, err)
			if job != nil {
				// Its projection may not have committed. Its durable hold is
				// still counted, but it cannot be scheduled from this view.
				delete(v.jobs, job.UID)
			}
		}
		if delay > 0 && (after == 0 || delay < after) {
			after = delay
		}
		if h.Key.Number != 0 && (handled || err != nil) {
			var snapshotErr error
			snap, snapshotErr = d.scheduler.lifecycle.snapshot(ctx)
			return snapshotErr
		}
		return nil
	}
	for uid, key := range held {
		if j := v.jobs[uid]; j == nil {
			if err := step(nil, snap.State.Holds[key], nil); err != nil {
				return ledger.Snapshot{}, after, errors.Join(problems, err)
			}
		}
	}
	for uid, job := range v.jobs {
		if err := step(job, snap.State.Holds[held[uid]], v.queues[job.Spec.QueueName]); err != nil {
			return ledger.Snapshot{}, after, errors.Join(problems, err)
		}
	}
	return snap, after, problems
}

func (d DesiredState) reconcile(ctx context.Context, snap ledger.Snapshot, job *api.TrainingJob, q *api.TrainingQueue, h ledger.Hold, now time.Time) (bool, time.Duration, error) {
	if h.Key.Number == 0 {
		return d.withoutHold(ctx, job, now)
	}
	if isStopVictim(snap.State.Decision, h.Key) {
		return true, 0, nil // only persisted automatic STOP may retire it
	}
	if h.Outcome != (ledger.DrainOutcome{}) {
		return true, 0, d.drain(ctx, job, h, now)
	}
	if job == nil || !job.DeletionTimestamp.IsZero() || job.Spec.DesiredState == api.DesiredStateCancel || terminalJob(job) {
		return true, 0, d.beginDrain(ctx, snap, job, h, ledger.DrainOutcome{Phase: api.PhaseCancelled, Reason: "Cancelled"}, now)
	}
	currentQueue := q != nil && q.UID == h.Queue.UID && q.DeletionTimestamp.IsZero()
	recovery := Recovery{PlacementTimeout: 120 * time.Second, StartupTimeout: 120 * time.Second,
		MaxPlacementRetries: job.Spec.MaxPlacementRetries, MaxCrashRetries: job.Spec.MaxCrashRetries}
	if currentQueue {
		recovery.PlacementTimeout = secondsOr(q.Spec.PlacementTimeoutSeconds, recovery.PlacementTimeout)
		recovery.StartupTimeout = secondsOr(q.Spec.StartupTimeoutSeconds, recovery.StartupTimeout)
	}
	suspending := job.Spec.DesiredState == api.DesiredStateSuspend
	if suspending && h.PermittedAt.IsZero() {
		return true, 0, d.beginDrain(ctx, snap, job, h, suspendedOutcome(), now)
	}
	var obs execution.Observation
	var action RecoveryAction
	retries := retryState(job)
	if !h.DrainStartedAt.IsZero() || h.Stop.Kind != "" {
		// A standalone Stop without an outcome has already erased the
		// basis for classification. Its later missing children aren't
		// new failures and must not replace the retirement reason.
		action = recovery.failure(ReasonInterrupted, retries)
	} else {
		var err error
		obs, err = d.scheduler.attempts.Observe(ctx, h.Key)
		if err != nil {
			return true, 0, err
		}
		action = recovery.Next(obs, retries, now)
	}
	switch action.Kind {
	case DrainAndRetry:
		return true, 0, d.beginDrain(ctx, snap, job, h, ledger.DrainOutcome{Phase: api.PhaseQueued, Reason: action.Reason}, now)
	case DrainAndFail:
		return true, 0, d.beginDrain(ctx, snap, job, h, ledger.DrainOutcome{Phase: api.PhaseFailed, Reason: action.Reason}, now)
	case DrainAndSucceed:
		return true, 0, d.beginDrain(ctx, snap, job, h, ledger.DrainOutcome{Phase: api.PhaseSucceeded, Reason: action.Reason}, now)
	}
	if suspending {
		grace := defaultSuspendGrace
		if currentQueue {
			grace = secondsOr(q.Spec.GraceSeconds, grace)
		}
		return d.suspend(ctx, snap, job, h, obs, now, grace)
	}
	if !currentQueue && h.PermittedAt.IsZero() {
		return true, 0, d.beginDrain(ctx, snap, job, h, ledger.DrainOutcome{Phase: api.PhaseQueued, Reason: "MissingQueue"}, now)
	}
	cleared := h.Manual.ID != ""
	if !h.PermittedAt.IsZero() {
		if cleared {
			if err := d.confirmParent(ctx, job, h); err != nil {
				return true, 0, err
			}
			h.Manual = ledger.ManualCheckpoint{}
			if _, err := d.save(ctx, snap, h); err != nil {
				return true, 0, err
			}
		}
		if err := d.syncRequest(ctx, h.Key, now); err != nil {
			return false, 0, err
		}
	}
	if meta.FindStatusCondition(job.Status.Conditions, api.ConditionSuspendBlocked) != nil || job.Status.QueueReason == "CheckpointRequested" {
		before := job.Status.DeepCopy()
		clearSuspend(job)
		return true, 0, d.writeStatus(ctx, job, before)
	}
	if !currentQueue {
		// Already-permitted work is still observable if its queue vanishes.
		// Mirror only; Ensure would incorrectly try to reauthorize it.
		return true, 0, d.scheduler.lifecycle.mirror(ctx, job, h, obs)
	}
	return cleared, 0, nil
}

func (d DesiredState) suspend(ctx context.Context, snap ledger.Snapshot, job *api.TrainingJob, h ledger.Hold, obs execution.Observation, now time.Time, grace time.Duration) (bool, time.Duration, error) {
	s := d.scheduler
	var err error
	if snap, err = d.abortGrace(ctx, snap, h.Key); err != nil {
		return true, 0, err
	}
	if err := d.confirmParent(ctx, job, h); err != nil {
		return true, 0, err
	}
	m, seq := h.Manual, h.Report.Checkpoint.Sequence
	switch {
	case m.Generation != job.Generation || m.Blocked && seq > m.Baseline:
		h.Manual = ledger.ManualCheckpoint{ID: execution.ManualRequestPrefix + string(uuid.NewUUID()), Generation: job.Generation, Deadline: now.UTC().Add(grace), Baseline: seq}
	case !m.Blocked && !now.Before(m.Deadline):
		h.Manual.Blocked, h.Manual.Baseline = true, seq
	case !m.Blocked && h.Report.AckRequestID == m.ID && seq > m.Baseline && h.Report.AcceptedAt.Before(m.Deadline):
		sample, err := s.attempts.ReadManualAcknowledgement(ctx, h)
		if err != nil {
			return true, 0, err
		}
		acknowledged := corroboratesAck(sample, h.Report, m.ID, m.Deadline)
		if acknowledged {
			if err := d.confirmSuspendIntent(ctx, h, m.Generation); err != nil {
				return true, 0, err
			}
		}
		now = s.now().UTC()
		if acknowledged && now.Before(m.Deadline) {
			// The final live parent observation follows corroboration; the
			// ledger CAS separately fences the attempt, outcome, and writer.
			return true, 0, d.stageDrain(ctx, snap, job, h, suspendedOutcome(), now)
		}
		if !now.Before(m.Deadline) {
			h.Manual.Blocked, h.Manual.Baseline = true, seq
		}
	}
	if h.Manual != m {
		if _, err := d.save(ctx, snap, h); err != nil {
			return true, 0, err
		}
	}
	if err := d.syncRequest(ctx, h.Key, now); err != nil {
		return true, 0, err
	}
	before := job.Status.DeepCopy()
	if err := mirrorAttempt(job, h); err != nil {
		return true, 0, err
	}
	mirrorReport(job, h.Report)
	if obs.Reason == execution.ReasonWorkerRunning {
		if !obs.StartedAt.IsZero() && job.Status.Attempt.StartedAt == nil {
			started := metav1.NewTime(obs.StartedAt)
			job.Status.Attempt.StartedAt = &started
		}
		job.Status.Phase = api.PhaseRunning
		setCondition(job, api.ConditionRunning, true, "WorkerStarted", "The selected worker started")
	}
	job.Status.QueueReason = "CheckpointRequested"
	if h.Manual.Blocked {
		job.Status.QueueReason = api.ConditionSuspendBlocked
		setCondition(job, api.ConditionSuspendBlocked, true, "CheckpointDeadlineExceeded", "No fresh checkpoint acknowledgement was confirmed before the suspend deadline")
	} else {
		meta.RemoveStatusCondition(&job.Status.Conditions, api.ConditionSuspendBlocked)
	}
	var after time.Duration
	if !h.Manual.Blocked {
		after = max(time.Millisecond, h.Manual.Deadline.Sub(s.now()))
	}
	return true, after, d.writeStatus(ctx, job, before)
}

func (d DesiredState) syncRequest(ctx context.Context, key ledger.AttemptKey, now time.Time) error {
	// A missing or untrusted control supplies no proof. Let the bounded
	// request expire, rather than writing to a foreign control object.
	err := d.scheduler.attempts.SyncManualRequest(ctx, key, now)
	if errors.Is(err, execution.ErrUnauthorized) {
		return nil
	}
	return err
}

func (d DesiredState) confirmSuspendIntent(ctx context.Context, h ledger.Hold, generation int64) error {
	var live api.TrainingJob
	if err := d.scheduler.live.Get(ctx, client.ObjectKey{Namespace: d.scheduler.attempts.Namespace(), Name: h.JobName}, &live); err != nil {
		return changedSubject(err)
	}
	if live.UID != h.Key.JobUID || live.Generation != generation || live.Spec.DesiredState != api.DesiredStateSuspend ||
		!live.DeletionTimestamp.IsZero() || terminalJob(&live) {
		return ledger.ErrConflict // retry with the current intent, not the acknowledged request
	}
	return nil
}

func (d DesiredState) confirmParent(ctx context.Context, expected *api.TrainingJob, h ledger.Hold) error {
	var live api.TrainingJob
	err := d.scheduler.live.Get(ctx, client.ObjectKey{Namespace: d.scheduler.attempts.Namespace(), Name: h.JobName}, &live)
	if expected == nil {
		if apierrors.IsNotFound(err) || err == nil && live.UID != h.Key.JobUID {
			return nil
		}
		if err != nil {
			return err
		}
		return ledger.ErrConflict
	}
	if err != nil {
		return changedSubject(err)
	}
	if live.UID != h.Key.JobUID || live.ResourceVersion != expected.ResourceVersion {
		return ledger.ErrConflict
	}
	return nil
}

func (d DesiredState) abortGrace(ctx context.Context, snap ledger.Snapshot, key ledger.AttemptKey) (ledger.Snapshot, error) {
	if p := snap.State.Decision; p != nil && slices.ContainsFunc(p.Victims, func(v ledger.AttemptIdentity) bool { return v.Key == key }) {
		if p.Phase == ledger.DecisionStop {
			return snap, ledger.ErrConflict
		}
		if err := (Preemption{scheduler: d.scheduler}).abort(ctx, snap, nil, "PreemptionNoLongerFeasible"); err != nil {
			return snap, err
		}
		return d.scheduler.lifecycle.snapshot(ctx)
	}
	return snap, nil
}

func (d DesiredState) beginDrain(ctx context.Context, snap ledger.Snapshot, job *api.TrainingJob, h ledger.Hold, outcome ledger.DrainOutcome, now time.Time) error {
	snap, err := d.abortGrace(ctx, snap, h.Key)
	if err != nil {
		return err
	}
	if err := d.confirmParent(ctx, job, h); err != nil {
		return err
	}
	return d.stageDrain(ctx, snap, job, h, outcome, now)
}

func (d DesiredState) stageDrain(ctx context.Context, snap ledger.Snapshot, job *api.TrainingJob, h ledger.Hold, outcome ledger.DrainOutcome, now time.Time) error {
	if snap.State.Holds[h.Key] != h {
		return ledger.ErrConflict
	}
	if h.DrainStartedAt.IsZero() {
		h.DrainStartedAt = now.UTC()
		for _, t := range [...]time.Time{h.ReservedAt, h.BoundAt, h.PermittedAt} {
			if t.After(h.DrainStartedAt) {
				h.DrainStartedAt = t
			}
		}
		if !h.Stop.At.IsZero() {
			h.DrainStartedAt = h.Stop.At // an older persisted proof already established intent
		}
	}
	h.Outcome = outcome
	if _, err := d.save(ctx, snap, h); err != nil {
		return err
	}
	return d.drain(ctx, job, h, now)
}

func (d DesiredState) save(ctx context.Context, snap ledger.Snapshot, h ledger.Hold) (ledger.Snapshot, error) {
	snap.State.Holds[h.Key] = h
	return d.scheduler.store.Update(ctx, snap, snap.State)
}

func (d DesiredState) drain(ctx context.Context, job *api.TrainingJob, h ledger.Hold, now time.Time) error {
	s := d.scheduler
	stopped, err := s.attempts.Stop(ctx, h.Key)
	if !stopped.Stopped || err != nil {
		if job == nil || errors.Is(err, ledger.ErrConflict) || apierrors.IsConflict(err) {
			return err
		}
		before := job.Status.DeepCopy()
		setDrainPending(job, stopped, err)
		return errors.Join(err, d.writeStatus(ctx, job, before))
	}
	if err := s.lifecycle.RecordRetirement(ctx, h.Key); err != nil {
		return err
	}
	snap, err := s.lifecycle.snapshot(ctx)
	if err != nil {
		return err
	}
	h, ok := snap.State.Holds[h.Key]
	if !ok || h.RetiredAt.IsZero() || isStopVictim(snap.State.Decision, h.Key) {
		return ledger.ErrConflict
	}
	var live api.TrainingJob
	err = s.live.Get(ctx, client.ObjectKey{Namespace: s.attempts.Namespace(), Name: h.JobName}, &live)
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	if err == nil && live.UID == h.Key.JobUID {
		if err := d.recordOutcome(ctx, &live, h, now); err != nil {
			return err
		}
		if job != nil {
			*job = live
		}
	}
	// Never release using the token read before the retirement/status writes.
	snap, err = s.lifecycle.snapshot(ctx)
	if err != nil {
		return err
	}
	if snap.State.Holds[h.Key] != h || isStopVictim(snap.State.Decision, h.Key) {
		return ledger.ErrConflict
	}
	delete(snap.State.Holds, h.Key)
	_, err = s.store.Update(ctx, snap, snap.State)
	return err
}

func (d DesiredState) recordOutcome(ctx context.Context, job *api.TrainingJob, h ledger.Hold, now time.Time) error {
	attempt := job.Status.Attempt
	if attempt == nil || attempt.Number != h.Key.Number || attempt.DrainedAt == nil {
		return ledger.ErrConflict
	}
	before := job.Status.DeepCopy()
	out := h.Outcome
	if terminalJob(job) {
		// Preserve already applied terminal outcomes, including on deletion.
		return nil
	}
	if !job.DeletionTimestamp.IsZero() || job.Spec.DesiredState == api.DesiredStateCancel {
		out = ledger.DrainOutcome{Phase: api.PhaseCancelled, Reason: "Cancelled"}
	}
	if attempt.OutcomeReason == "" && out.Phase == api.PhaseQueued && out.Reason != "MissingQueue" {
		if job.Status.Retry == nil {
			job.Status.Retry = &api.RetryStatus{}
		}
		r := job.Status.Retry
		used := &r.CrashRetries
		if out.Reason == ReasonPlacementTimeout {
			used = &r.PlacementRetries
		}
		*used += 1
		if h.RetiredAt.After(now) {
			now = h.RetiredAt
		}
		eligible := now.Add(retryBackoff(*used))
		deadline := metav1.NewMicroTime(ceilTime(eligible, time.Microsecond))
		r.NotBefore = &deadline
	}
	if attempt.OutcomeReason == "" {
		attempt.OutcomeReason = out.Reason
	}
	phase, reason := out.Phase, out.Reason
	if out.Phase == api.PhaseQueued && job.Spec.DesiredState == api.DesiredStateSuspend {
		phase, reason = api.PhaseSuspended, "Suspended"
	} else if out.Phase == api.PhaseSuspended && job.Spec.DesiredState == api.DesiredStateRun {
		phase, reason = api.PhaseQueued, "Resumed"
	}
	setIdlePhase(job, phase, reason)
	if phase == api.PhaseQueued && job.Status.QueuedSince == nil {
		beginQueueClock(job, now)
	}
	return d.writeStatus(ctx, job, before)
}

func (d DesiredState) withoutHold(ctx context.Context, job *api.TrainingJob, now time.Time) (bool, time.Duration, error) {
	deleting := !job.DeletionTimestamp.IsZero()
	cancelling := deleting || job.Spec.DesiredState == api.DesiredStateCancel
	suspending := job.Spec.DesiredState == api.DesiredStateSuspend
	if !cancelling && !suspending && job.Status.Phase != api.PhaseSuspended && !terminalJob(job) {
		return false, max(0, retryState(job).NextAttemptAt.Sub(now)), nil
	}
	before := job.Status.DeepCopy()
	if !terminalJob(job) {
		switch {
		case cancelling || suspending:
			if !noUndrainedAttempt(job) {
				setCondition(job, ConditionDrainPending, true, "DrainUnconfirmed", "Attempt status has no retirement proof")
				return true, 0, d.writeStatus(ctx, job, before)
			}
			freezeQueueClock(job, now)
			if cancelling {
				setIdlePhase(job, api.PhaseCancelled, "Cancelled")
			} else {
				setIdlePhase(job, api.PhaseSuspended, "Suspended")
			}
		default:
			setIdlePhase(job, api.PhaseQueued, "Resumed")
			beginQueueClock(job, now)
		}
	}
	if err := d.writeStatus(ctx, job, before); err != nil {
		return true, 0, err
	}
	if deleting && slices.Contains(job.Finalizers, TrainingJobFinalizer) {
		return true, 0, d.cleanup(ctx, job)
	}
	return true, 0, nil
}

func (d DesiredState) cleanup(ctx context.Context, job *api.TrainingJob) error {
	s := d.scheduler
	if !noUndrainedAttempt(job) {
		return execution.ErrUnauthorized
	}
	snap, err := s.lifecycle.snapshot(ctx)
	if err != nil {
		return err
	}
	for key := range snap.State.Holds {
		if key.JobUID == job.UID {
			return ledger.ErrConflict
		}
	}
	before := job.Status.DeepCopy()
	if job.Spec.Checkpoint.PVCOnDelete != api.PVCRetain {
		pending, err := d.deleteCheckpointPVC(ctx, job)
		if err != nil || pending {
			setCondition(job, ConditionDrainPending, true, "CheckpointCleanupPending", "Waiting for deletion of the exact checkpoint claim")
			return errors.Join(err, d.writeStatus(ctx, job, before))
		}
	}
	meta.RemoveStatusCondition(&job.Status.Conditions, ConditionDrainPending)
	if err := d.writeStatus(ctx, job, before); err != nil {
		return err
	}
	if _, err := s.lifecycle.snapshot(ctx); err != nil {
		return err
	}
	job.Finalizers = slices.DeleteFunc(job.Finalizers, func(f string) bool { return f == TrainingJobFinalizer })
	return client.IgnoreNotFound(s.live.Update(ctx, job))
}

func (d DesiredState) deleteCheckpointPVC(ctx context.Context, job *api.TrainingJob) (bool, error) {
	live := d.scheduler.live
	var claim corev1.PersistentVolumeClaim
	if err := live.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: execution.CheckpointClaimName(job.UID)}, &claim); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	owner := metav1.GetControllerOfNoCopy(&claim)
	if claim.Labels[execution.JobUIDLabel] != string(job.UID) || owner == nil || owner.Name != job.Name || owner.UID != job.UID ||
		owner.Kind != "TrainingJob" || owner.APIVersion != api.GroupVersion.String() {
		return false, nil // never delete a same-name claim without exact ownership
	}
	if !claim.DeletionTimestamp.IsZero() {
		return true, nil
	}
	var parent api.TrainingJob
	if err := live.Get(ctx, client.ObjectKeyFromObject(job), &parent); err != nil {
		return false, changedSubject(err)
	}
	if parent.UID != job.UID || parent.ResourceVersion != job.ResourceVersion {
		return false, ledger.ErrConflict
	}
	if _, err := d.scheduler.lifecycle.snapshot(ctx); err != nil {
		return false, err
	}
	err := live.Delete(ctx, &claim, client.Preconditions{UID: &claim.UID, ResourceVersion: &claim.ResourceVersion})
	return !apierrors.IsNotFound(err), client.IgnoreNotFound(err)
}

func (d DesiredState) writeStatus(ctx context.Context, job *api.TrainingJob, before *api.TrainingJobStatus) error {
	job.Status.ObservedGeneration = job.Generation
	if reflect.DeepEqual(*before, job.Status) {
		return nil
	}
	if _, err := d.scheduler.lifecycle.snapshot(ctx); err != nil {
		return err
	}
	return d.scheduler.lifecycle.updateStatus(ctx, job, before)
}

func noUndrainedAttempt(job *api.TrainingJob) bool {
	return job.Status.Attempt == nil || job.Status.Attempt.DrainedAt != nil
}

func clearSuspend(job *api.TrainingJob) {
	meta.RemoveStatusCondition(&job.Status.Conditions, api.ConditionSuspendBlocked)
	if job.Status.QueueReason == "CheckpointRequested" || job.Status.QueueReason == api.ConditionSuspendBlocked {
		job.Status.QueueReason = ""
	}
}

func setIdlePhase(job *api.TrainingJob, phase api.Phase, reason string) {
	clearSuspend(job)
	meta.RemoveStatusCondition(&job.Status.Conditions, ConditionDrainPending)
	job.Status.Phase, job.Status.QueueReason = phase, reason
	if phase != api.PhaseQueued {
		job.Status.QueuedSince = nil
	}
	for _, condition := range [...]string{api.ConditionAdmitted, api.ConditionRunning, api.ConditionPreempting, api.ConditionQueued, api.ConditionSuspended} {
		if condition != string(phase) && meta.FindStatusCondition(job.Status.Conditions, condition) != nil {
			setCondition(job, condition, false, reason, outcomeMessage(reason))
		}
	}
	setCondition(job, string(phase), true, reason, outcomeMessage(reason))
}

func setCondition(job *api.TrainingJob, condition string, active bool, reason, message string) {
	status := metav1.ConditionFalse
	if active {
		status = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: condition, Status: status, ObservedGeneration: job.Generation, Reason: reason, Message: message})
}

func setDrainPending(job *api.TrainingJob, stopped execution.StopResult, err error) {
	reason, message := "DrainUnconfirmed", "Waiting for termination proof for the held attempt"
	if err != nil {
		reason, message = "NativeCleanupError", "Native attempt cleanup could not be confirmed"
	} else if stopped.Proof.Kind != "" {
		reason, message = "NativeCleanupPending", "Stop proved; waiting for the native Job and its Pods to disappear"
	}
	setCondition(job, ConditionDrainPending, true, reason, message)
}

func outcomeMessage(reason string) string {
	switch reason {
	case ReasonPlacementTimeout:
		return "The selected Pod remained unschedulable past the placement deadline"
	case ReasonStartupTimeout:
		return "The bound Pod did not start the worker before the startup deadline"
	case execution.ReasonRestoreFailed:
		return "The worker could not restore an acceptable checkpoint; verify the claim and restore policy"
	case execution.ReasonCheckpointFailed:
		return "The worker could not commit a checkpoint; verify the checkpoint storage"
	case execution.ReasonNodeLost:
		return "The attempt lost its recorded node"
	case "MissingQueue":
		return "The reserved TrainingQueue no longer exists"
	case "Cancelled":
		return "The job was cancelled with no remaining native execution"
	case "Suspended":
		return "The job is suspended with no remaining native execution"
	case "Resumed":
		return "The job is eligible to queue again"
	case execution.ReasonWorkerSucceeded:
		return "The worker completed successfully"
	default:
		return "The native attempt ended and was retired"
	}
}

func freezeQueueClock(job *api.TrainingJob, now time.Time) {
	// An unobserved first-generation Suspend/Cancel was submitted paused;
	// it was never eligible from creation time.
	if job.Spec.DesiredState == api.DesiredStateRun || job.Generation > 1 || job.Status.Phase != "" {
		job.Status.QueuedMillis = queuedDuration(job, now).Milliseconds()
	}
	job.Status.QueuedSince = nil
}

func beginQueueClock(job *api.TrainingJob, now time.Time) {
	if notBefore := retryState(job).NextAttemptAt; notBefore.After(now) {
		now = notBefore
	}
	since := metav1.NewTime(ceilTime(now, time.Second))
	job.Status.QueuedSince = &since
}

func ceilTime(t time.Time, precision time.Duration) time.Time {
	if rounded := t.Truncate(precision); rounded.Before(t) {
		return rounded.Add(precision)
	}
	return t
}

func secondsOr(seconds int32, fallback time.Duration) time.Duration {
	if seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return fallback
}

func suspendedOutcome() ledger.DrainOutcome {
	return ledger.DrainOutcome{Phase: api.PhaseSuspended, Reason: "Suspended"}
}
