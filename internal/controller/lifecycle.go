package controller

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"slices"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"
	"kubeml.dev/scheduler/internal/observability"
	"kubeml.dev/scheduler/internal/policy"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Lifecycle admits or resumes the single held attempt. It does not choose
// victims or release holds. The live client must bypass the manager's cache.
type Lifecycle struct {
	live     client.Client
	store    *ledger.Store
	attempts *execution.Attempts
	pool     api.Resources
	observer *observer
}

func NewLifecycle(live client.Client, store *ledger.Store, attempts *execution.Attempts, poolCapacity api.Resources) *Lifecycle {
	return &Lifecycle{live: live, store: store, attempts: attempts, pool: poolCapacity}
}

func (l *Lifecycle) Admit(ctx context.Context, submitted *api.TrainingJob) error {
	return l.admitFrom(ctx, submitted, nil, ledger.Snapshot{}, time.Now().UTC(), policy.ReasonFits)
}

// admitFrom uses the exact snapshot that passed policy and projected-capacity
// checks; it cannot substitute new queue or job inputs under that CAS token.
func (l *Lifecycle) admitFrom(ctx context.Context, submitted *api.TrainingJob, plannedQueue *api.TrainingQueue, s ledger.Snapshot, now time.Time, reason string) error {
	if submitted.Namespace != l.attempts.Namespace() {
		return execution.ErrUnauthorized
	}
	// Load the CAS token before reading the attempt counter: a complete
	// intervening reserve/retire/release cycle must fence this reservation.
	if plannedQueue == nil {
		var err error
		s, err = l.snapshot(ctx)
		if err != nil {
			return err
		}
	}
	var job api.TrainingJob
	if err := l.live.Get(ctx, client.ObjectKeyFromObject(submitted), &job); err != nil {
		return client.IgnoreNotFound(err)
	}
	if submitted.UID != job.UID || !runnable(&job) {
		return nil
	}
	if plannedQueue != nil && submitted.ResourceVersion != job.ResourceVersion {
		return ledger.ErrConflict
	}
	var h ledger.Hold
	for _, hold := range s.State.Holds {
		if hold.Key.JobUID == job.UID {
			h = hold
			break
		}
	}
	if h.Key.Number == 0 && (!retryEligible(&job, now) || !noUndrainedAttempt(&job)) {
		return nil
	}
	if !slices.Contains(job.Finalizers, TrainingJobFinalizer) {
		// Deletion cannot forget a reservation even if it races the first
		// native create. This metadata CAS carries the exact live UID/RV.
		if _, err := l.snapshot(ctx); err != nil {
			return err
		}
		job.Finalizers = append(job.Finalizers, TrainingJobFinalizer)
		if err := l.live.Update(ctx, &job); err != nil {
			return err
		}
	}
	if h.Key.Number == 0 {
		var queue api.TrainingQueue
		if err := l.live.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: job.Spec.QueueName}, &queue); err != nil {
			return err
		}
		if !queue.DeletionTimestamp.IsZero() {
			return execution.ErrUnauthorized
		}
		if plannedQueue != nil && (queue.UID != plannedQueue.UID || queue.ResourceVersion != plannedQueue.ResourceVersion) {
			return ledger.ErrConflict
		}
		number := int64(1)
		if job.Status.Attempt != nil {
			if job.Status.Attempt.Number == math.MaxInt64 {
				return fmt.Errorf("attempt counter exhausted for %s/%s", job.Namespace, job.Name)
			}
			number = job.Status.Attempt.Number + 1
		}
		key := ledger.AttemptKey{JobUID: job.UID, Number: number}
		h = ledger.Hold{Key: key, JobName: job.Name,
			Queue: ledger.ObjectIdentity{Name: queue.Name, UID: queue.UID}, Resources: job.Spec.Resources,
			NativeJob: ledger.ObjectIdentity{Name: execution.AttemptName(key)}, ReservedAt: now,
			EffectivePriority: policy.EffectivePriority(pendingView(&job, &queue, now), queue.Spec)}
		if reason != "" {
			h.Direct = ledger.DirectAdmission{Policy: queue.Spec.Policy, Reason: reason}
		}
		if job.Status.CooldownUntil != nil {
			h.CooldownUntil = job.Status.CooldownUntil.Time.UTC()
		}
		if _, err := l.store.Reserve(ctx, s, h, queue.Spec.Budget, l.pool); err != nil {
			return err
		}
		if o := l.observer; o != nil && h.Direct != (ledger.DirectAdmission{}) {
			id := directDecisionID(h.Key)
			o.metrics.Decision(observability.QueueKey(h.Queue), h.Direct.Policy, h.Direct.Reason, false)
			o.emit(ctx, job.Namespace, job.Name, job.UID, "TrainingJob", id,
				h.Direct.Reason, corev1.EventTypeNormal, "Reserved capacity for the native attempt",
				"queue", queue.Name, "policy", h.Direct.Policy, "attempt", key.Number, "effectivePriority", h.EffectivePriority, "decision", id)
		}
	}
	return l.resume(ctx, &job, h)
}

func (l *Lifecycle) resume(ctx context.Context, job *api.TrainingJob, h ledger.Hold) error {
	if !h.DrainStartedAt.IsZero() || h.Stop.Kind != "" {
		return nil
	}
	if err := l.mirror(ctx, job, h, execution.Observation{}); err != nil {
		return err
	}
	obs, err := l.attempts.Ensure(ctx, job, h.Key)
	if err != nil {
		return err
	}
	return l.mirror(ctx, job, h, obs)
}

// RecordRetirement mirrors the attempt counter, drain time and restore
// requirement before its caller removes the hold. It does not choose the
// next lifecycle phase (retry, suspend, cancel, success or failure).
func (l *Lifecycle) RecordRetirement(ctx context.Context, key ledger.AttemptKey) error {
	s, err := l.snapshot(ctx)
	if err != nil {
		return err
	}
	h, ok := s.State.Holds[key]
	if !ok || h.RetiredAt.IsZero() {
		return execution.ErrUnauthorized
	}
	var job api.TrainingJob
	if err := l.live.Get(ctx, client.ObjectKey{Namespace: l.attempts.Namespace(), Name: h.JobName}, &job); err != nil {
		return client.IgnoreNotFound(err)
	}
	if job.UID != key.JobUID {
		return nil // This UID no longer has a TrainingJob that can be retried.
	}
	s, err = l.snapshot(ctx)
	if err != nil {
		return err
	}
	if s.State.Holds[key] != h {
		return ledger.ErrConflict
	}
	before := job.Status.DeepCopy()
	if err := mirrorAttempt(&job, h); err != nil {
		return err
	}
	mirrorReport(&job, h.Report)
	drained := metav1.NewTime(h.RetiredAt.Truncate(time.Second))
	job.Status.Attempt.DrainedAt = &drained
	if !h.PermittedAt.IsZero() && !meta.IsStatusConditionTrue(job.Status.Conditions, execution.RestoreRequiredCondition) {
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: execution.RestoreRequiredCondition, Status: metav1.ConditionTrue,
			ObservedGeneration: job.Generation, Reason: "ExecutionAuthorized", Message: "A prior attempt may have executed; resume requires a valid checkpoint"})
	}
	if reflect.DeepEqual(*before, job.Status) {
		return nil
	}
	return l.live.Status().Update(ctx, &job)
}

func (l *Lifecycle) snapshot(ctx context.Context) (ledger.Snapshot, error) {
	s, err := l.store.Load(ctx)
	if err == nil && s.State.Epoch != l.attempts.WriterEpoch() {
		err = ledger.ErrConflict
	}
	return s, err
}

func (l *Lifecycle) mirror(ctx context.Context, old *api.TrainingJob, h ledger.Hold, obs execution.Observation) error {
	var job api.TrainingJob
	if err := l.live.Get(ctx, client.ObjectKeyFromObject(old), &job); err != nil {
		if apierrors.IsNotFound(err) {
			return execution.ErrUnauthorized
		}
		return err
	}
	if job.UID != h.Key.JobUID || !runnable(&job) {
		return execution.ErrUnauthorized
	}
	snapshot, err := l.snapshot(ctx)
	if err != nil {
		return err
	}
	current, ok := snapshot.State.Holds[h.Key]
	if !ok || !current.DrainStartedAt.IsZero() || current.Stop.Kind != "" {
		return execution.ErrUnauthorized
	}
	if d := snapshot.State.Decision; d != nil && d.Phase == ledger.DecisionStop {
		for _, victim := range d.Victims {
			if victim.Key == h.Key {
				return execution.ErrUnauthorized
			}
		}
	}
	before := job.Status.DeepCopy()
	if err := mirrorAttempt(&job, current); err != nil {
		return err
	}
	mirrorReport(&job, current.Report)
	attempt := job.Status.Attempt
	if !obs.StartedAt.IsZero() && attempt.StartedAt == nil {
		started := metav1.NewTime(obs.StartedAt)
		attempt.StartedAt = &started
	}
	// Don't erase a later state such as Preempting on idempotent Ensure.
	if before.Attempt == nil || before.Attempt.Number < h.Key.Number || job.Status.Phase == "" || job.Status.Phase == api.PhaseQueued {
		job.Status.Phase = api.PhaseAdmitted
		job.Status.EffectivePriority = current.EffectivePriority
		job.Status.QueueReason = ""
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: api.ConditionQueued, Status: metav1.ConditionFalse,
			ObservedGeneration: job.Generation, Reason: "Reserved", Message: "The attempt has an admission hold"})
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: api.ConditionAdmitted, Status: metav1.ConditionTrue,
			ObservedGeneration: job.Generation, Reason: "Reserved", Message: "Capacity reserved for the native attempt"})
	}
	if attempt.StartedAt != nil && job.Status.Phase == api.PhaseAdmitted {
		job.Status.Phase = api.PhaseRunning
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: api.ConditionRunning, Status: metav1.ConditionTrue,
			ObservedGeneration: job.Generation, Reason: "WorkerStarted", Message: "The selected worker started"})
	}
	job.Status.ObservedGeneration = job.Generation
	if reflect.DeepEqual(*before, job.Status) {
		return nil
	}
	return l.updateStatus(ctx, &job, before)
}

func mirrorAttempt(job *api.TrainingJob, h ledger.Hold) error {
	if job.Status.Attempt != nil && job.Status.Attempt.Number > h.Key.Number {
		return execution.ErrUnauthorized
	}
	if job.Status.Attempt == nil || job.Status.Attempt.Number < h.Key.Number {
		job.Status.QueuedMillis = queuedDuration(job, h.ReservedAt).Milliseconds()
		job.Status.QueuedSince = nil
		job.Status.ProgressStep = 0
		if job.Status.Retry != nil {
			job.Status.Retry.NotBefore = nil
		}
		admitted := metav1.NewTime(h.ReservedAt)
		job.Status.Attempt = &api.JobAttemptStatus{Number: h.Key.Number, AdmittedAt: &admitted}
		if d := h.Direct; d != (ledger.DirectAdmission{}) {
			job.Status.LastDecision = &api.SchedulingDecisionStatus{ID: directDecisionID(h.Key), Policy: d.Policy, Reason: d.Reason}
		}
	}
	attempt := job.Status.Attempt
	if h.NativeJob.UID != "" && (attempt.JobRef == nil || attempt.JobRef.UID != h.NativeJob.UID) {
		attempt.JobRef = objectRef(job.Namespace, "batch/v1", "Job", h.NativeJob)
	}
	if h.Pod.UID != "" && (attempt.PodRef == nil || attempt.PodRef.UID != h.Pod.UID) {
		attempt.PodRef = objectRef(job.Namespace, "v1", "Pod", h.Pod)
	}
	return nil
}

func directDecisionID(key ledger.AttemptKey) string { return "direct-" + execution.AttemptID(key) }

func mirrorReport(job *api.TrainingJob, r ledger.AcceptedReport) {
	if r.Seq == 0 {
		return
	}
	job.Status.ProgressStep = r.Step
	v := r.Checkpoint
	old := job.Status.LatestCheckpoint
	if v.Sequence > 0 && (old == nil || v.Attempt > old.Attempt || v.Attempt == old.Attempt && v.Sequence > old.Sequence) {
		job.Status.LatestCheckpoint = &api.CheckpointStatus{Attempt: v.Attempt, Sequence: v.Sequence, Step: v.Step, FirstAcceptedAt: metav1.NewTime(r.CheckpointAcceptedAt)}
	}
}

func runnable(job *api.TrainingJob) bool {
	return job.DeletionTimestamp.IsZero() && job.Spec.DesiredState == api.DesiredStateRun && !terminalJob(job)
}

func terminalJob(job *api.TrainingJob) bool {
	return job.Status.Phase == api.PhaseCancelled || job.Status.Phase == api.PhaseSucceeded || job.Status.Phase == api.PhaseFailed
}

func objectRef(namespace, version, kind string, object ledger.ObjectIdentity) *corev1.ObjectReference {
	return &corev1.ObjectReference{APIVersion: version, Kind: kind, Namespace: namespace, Name: object.Name, UID: object.UID}
}
