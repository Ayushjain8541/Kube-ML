package controller

import (
	"context"
	"errors"
	"math"
	"reflect"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/accounting"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"
	"kubeml.dev/scheduler/internal/observability"
	"kubeml.dev/scheduler/internal/policy"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const observationInterval = time.Second

// Scheduler processes a single namespace on one worker, using direct API reads
// for its decisions. A new leader constructs a new Scheduler and Store.
type Scheduler struct {
	live      client.Client
	store     *ledger.Store
	attempts  *execution.Attempts
	lifecycle *Lifecycle
	now       func() time.Time
}

func NewScheduler(live client.Client, store *ledger.Store, attempts *execution.Attempts, pool api.Resources, now func() time.Time) *Scheduler {
	return &Scheduler{live: live, store: store, attempts: attempts, lifecycle: NewLifecycle(live, store, attempts, pool), now: now}
}

func (s *Scheduler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Namespace != s.attempts.Namespace() || req.Name != "" {
		return ctrl.Result{}, nil
	}
	result, err := s.reconcile(ctx)
	if errors.Is(err, ledger.ErrConflict) || apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: time.Millisecond}, nil // recompute from live state
	}
	return result, err
}

func (s *Scheduler) reconcile(ctx context.Context) (ctrl.Result, error) {
	snap, err := s.lifecycle.snapshot(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	requeue, p := observationInterval, (Preemption{scheduler: s})
	previous := snap.State.Decision
	var advanceErr error
	if previous != nil && previous.Phase == ledger.DecisionStop {
		// A durable stop is independent of new telemetry and pending jobs.
		_, advanceErr = p.Advance(ctx, snap, s.now().UTC())
		snap, err = s.lifecycle.snapshot(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	queues, err := s.trainingQueues(ctx)
	if err != nil {
		return ctrl.Result{}, errors.Join(advanceErr, err)
	}
	if o := s.lifecycle.observer; o != nil {
		active := make(map[observability.QueueKey]struct{}, len(queues))
		for _, q := range queues {
			active[queueKey(q)] = struct{}{}
		}
		o.metrics.TrackQueues(active)
	}
	snap, err = s.ingestTelemetry(ctx, snap)
	if err != nil {
		return ctrl.Result{}, errors.Join(advanceErr, err)
	}
	if previous != nil && previous.Phase == ledger.DecisionGrace {
		var after time.Duration
		after, advanceErr = p.Advance(ctx, snap, s.now().UTC())
		if after > 0 {
			requeue = min(requeue, after)
		}
		snap, err = s.lifecycle.snapshot(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	now := s.now().UTC()
	v, err := s.subjects(ctx, queues)
	if err != nil {
		return ctrl.Result{}, errors.Join(advanceErr, err)
	}
	snap, after, lifecycleErr := (DesiredState{scheduler: s}).pass(ctx, snap, v, now)
	if snap.ResourceVersion == "" {
		return ctrl.Result{}, errors.Join(advanceErr, lifecycleErr)
	}
	if after > 0 {
		requeue = min(requeue, after)
	}
	d := snap.State.Decision
	v, err = s.viewFrom(ctx, snap, now, d == nil && previous == nil, v)
	if err != nil {
		return ctrl.Result{}, errors.Join(advanceErr, lifecycleErr, err)
	}
	result := ctrl.Result{RequeueAfter: requeue}
	problems := errors.Join(advanceErr, lifecycleErr, s.attempts.SweepOrphans(ctx), s.pruneCheckpointRequests(ctx, snap))
	// Publish accounting after this pass's effects. Reusing the planning
	// snapshot here would omit newly reserved holds and their native Jobs.
	finish := func(result ctrl.Result, problems error) (ctrl.Result, error) {
		return result, errors.Join(problems, s.projectQueues(ctx, v, now))
	}
	if d != nil && d.Phase == ledger.DecisionStop && !victimsHeld(d, snap) {
		return finish(ctrl.Result{RequeueAfter: time.Millisecond}, errors.Join(problems, s.completeStop(ctx, snap, v, now)))
	}
	in := v.policy
	if d != nil {
		in = directDuringDecision(v, snap)
	}
	choice := policy.Evaluate(in, now)
	if choice.IncomingUID != "" {
		job := v.jobs[choice.IncomingUID]
		q := v.queues[job.Spec.QueueName]
		if len(choice.Victims) != 0 {
			err = s.propose(ctx, snap, v, choice, now)
		} else {
			err = s.lifecycle.admitFrom(ctx, job, q, snap, now, choice.Reason)
		}
		return finish(ctrl.Result{RequeueAfter: time.Millisecond}, errors.Join(problems, err, s.resumeHeld(ctx, snap, v),
			s.projectPending(ctx, v, in, d, previous, choice.IncomingUID, now)))
	}
	return finish(result, errors.Join(problems, s.resumeHeld(ctx, snap, v), s.projectPending(ctx, v, in, d, previous, "", now)))
}

type namespaceView struct {
	policy       policy.Snapshot
	jobs         map[types.UID]*api.TrainingJob
	missingQueue []*api.TrainingJob
	queues       map[string]*api.TrainingQueue
	reserved     map[types.UID]api.Resources
	held         map[types.UID]ledger.AttemptKey
}

func (s *Scheduler) view(ctx context.Context, snap ledger.Snapshot, now time.Time, observeRunning bool) (namespaceView, error) {
	queues, err := s.trainingQueues(ctx)
	if err != nil {
		return namespaceView{}, err
	}
	v, err := s.subjects(ctx, queues)
	if err != nil {
		return namespaceView{}, err
	}
	return s.viewFrom(ctx, snap, now, observeRunning, v)
}

func (s *Scheduler) subjects(ctx context.Context, queues map[string]*api.TrainingQueue) (namespaceView, error) {
	ns := client.InNamespace(s.attempts.Namespace())
	var jobs api.TrainingJobList
	if err := s.live.List(ctx, &jobs, ns); err != nil {
		return namespaceView{}, err
	}
	v := namespaceView{jobs: make(map[types.UID]*api.TrainingJob, len(jobs.Items)), queues: queues}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		v.jobs[j.UID] = j
	}
	return v, nil
}

func (s *Scheduler) trainingQueues(ctx context.Context) (map[string]*api.TrainingQueue, error) {
	var queues api.TrainingQueueList
	if err := s.live.List(ctx, &queues, client.InNamespace(s.attempts.Namespace())); err != nil {
		return nil, err
	}
	live := make(map[string]*api.TrainingQueue, len(queues.Items))
	for i := range queues.Items {
		q := &queues.Items[i]
		if q.DeletionTimestamp.IsZero() {
			live[q.Name] = q
		}
	}
	return live, nil
}

func (v *namespaceView) account(snap ledger.Snapshot) api.Resources {
	if v.reserved == nil {
		v.reserved = make(map[types.UID]api.Resources, len(v.queues))
		v.held = make(map[types.UID]ledger.AttemptKey, len(snap.State.Holds))
	} else {
		clear(v.reserved)
		clear(v.held)
	}
	var poolUsed api.Resources
	for key, h := range snap.State.Holds {
		v.held[key.JobUID] = key
		// Ledger decoding proves the total across all holds fits in int64.
		poolUsed, _ = accounting.Add(poolUsed, h.Resources)
		v.reserved[h.Queue.UID], _ = accounting.Add(v.reserved[h.Queue.UID], h.Resources)
	}
	return poolUsed
}

func (s *Scheduler) viewFrom(ctx context.Context, snap ledger.Snapshot, now time.Time, observeRunning bool, v namespaceView) (namespaceView, error) {
	poolUsed := v.account(snap)
	v.policy.PoolFree = subtract(s.lifecycle.pool, poolUsed)
	for _, q := range v.queues {
		v.policy.Queues = append(v.policy.Queues, policy.QueueView{UID: q.UID, Spec: q.Spec, Free: subtract(q.Spec.Budget, v.reserved[q.UID])})
	}
	for _, j := range v.jobs {
		if _, hasHold := v.held[j.UID]; hasHold || !pendingJob(j) || !retryEligible(j, now) {
			continue
		}
		if q := v.queues[j.Spec.QueueName]; q != nil {
			v.policy.Pending = append(v.policy.Pending, pendingView(j, q, now))
		} else {
			v.missingQueue = append(v.missingQueue, j)
		}
	}
	if !observeRunning {
		return v, nil
	}
	for key, h := range snap.State.Holds {
		j, q := v.jobs[key.JobUID], v.queues[h.Queue.Name]
		if j == nil || !runnable(j) || q == nil || q.UID != h.Queue.UID || h.PermittedAt.IsZero() || !h.DrainStartedAt.IsZero() || h.Stop.Kind != "" {
			continue
		}
		obs, err := s.attempts.ObserveRunning(ctx, key)
		if errors.Is(err, execution.ErrUnauthorized) {
			continue // an untrusted or replaced child is not a candidate
		}
		if err != nil {
			return v, err
		}
		if obs.Reason != execution.ReasonWorkerRunning || obs.Job != h.NativeJob || obs.Pod != h.Pod {
			continue
		}
		a := policy.RunningAttempt{Key: key, QueueUID: q.UID, Resources: h.Resources, StartedAt: obs.StartedAt,
			EffectivePriority: h.EffectivePriority, CooldownUntil: h.CooldownUntil, HoldingResources: true, HasCheckpoint: hasCheckpoint(j, h)}
		if r := h.Report; r.Seq > 0 {
			a.Report = &policy.AttemptReport{Key: key, AcceptedAt: r.AcceptedAt, CheckpointCapable: r.CheckpointCapable,
				ActiveTime: time.Duration(r.ActiveMillis) * time.Millisecond, CheckpointActiveTime: time.Duration(r.Checkpoint.ActiveMillis) * time.Millisecond, RestoreTime: time.Duration(r.RestoreMillis) * time.Millisecond}
		}
		v.policy.Running = append(v.policy.Running, a)
	}
	return v, nil
}

func hasCheckpoint(job *api.TrainingJob, h ledger.Hold) bool {
	c := job.Status.LatestCheckpoint
	return h.Report.Checkpoint.Sequence > 0 || c != nil && c.Sequence > 0 && c.Attempt > 0 && c.Attempt < h.Key.Number
}

func (s *Scheduler) resumeHeld(ctx context.Context, snap ledger.Snapshot, v namespaceView) error {
	var problems error
	for key, h := range snap.State.Holds {
		j, q := v.jobs[key.JobUID], v.queues[h.Queue.Name]
		if j == nil || !runnable(j) || q == nil || q.UID != h.Queue.UID || !h.DrainStartedAt.IsZero() || isStopVictim(snap.State.Decision, key) {
			continue
		}
		if err := s.lifecycle.resume(ctx, j, h); err != nil {
			problems = errors.Join(problems, err)
		}
	}
	return problems
}

func pendingJob(j *api.TrainingJob) bool {
	return runnable(j) && (j.Status.Phase == "" || j.Status.Phase == api.PhaseQueued) &&
		(j.Status.Attempt == nil || j.Status.Attempt.DrainedAt != nil && j.Status.Attempt.Number < math.MaxInt64)
}

func pendingView(j *api.TrainingJob, q *api.TrainingQueue, now time.Time) policy.PendingJob {
	return policy.PendingJob{UID: j.UID, QueueUID: q.UID, SubmittedAt: j.CreationTimestamp.Time,
		QueuedDuration: queuedDuration(j, now), BasePriority: j.Spec.Priority, Resources: j.Spec.Resources}
}

func queuedDuration(j *api.TrainingJob, now time.Time) time.Duration {
	wait := time.Duration(min(max(j.Status.QueuedMillis, 0), math.MaxInt64/int64(time.Millisecond))) * time.Millisecond
	var since time.Time
	if j.Status.QueuedSince != nil {
		since = j.Status.QueuedSince.Time
	} else if j.Status.Attempt == nil && j.Status.Phase != api.PhaseSuspended {
		since = j.CreationTimestamp.Time
	}
	if since.IsZero() || !now.After(since) {
		return wait
	}
	return wait + min(now.Sub(since), time.Duration(math.MaxInt64)-wait)
}

func subtract(a, b api.Resources) api.Resources {
	return api.Resources{CPUMilli: a.CPUMilli - b.CPUMilli, MemoryBytes: a.MemoryBytes - b.MemoryBytes, GPUs: a.GPUs - b.GPUs}
}

func isStopVictim(d *ledger.Decision, key ledger.AttemptKey) bool {
	if d != nil && d.Phase == ledger.DecisionStop {
		for _, v := range d.Victims {
			if v.Key == key {
				return true
			}
		}
	}
	return false
}

func (s *Scheduler) projectPending(ctx context.Context, v namespaceView, in policy.Snapshot, d, previous *ledger.Decision, selected types.UID, now time.Time) error {
	var problems error
	for _, j := range v.missingQueue {
		problems = errors.Join(problems, s.projectWaiting(ctx, j, int64(j.Spec.Priority), "MissingQueue", "The requested TrainingQueue does not exist"))
	}
	free := make(map[types.UID]api.Resources, len(in.Queues))
	for _, q := range in.Queues {
		free[q.UID] = q.Free
	}
	for _, p := range v.policy.Pending {
		if p.UID == selected {
			continue
		}
		j := v.jobs[p.UID]
		q := v.queues[j.Spec.QueueName]
		if d != nil && d.Incoming.Key.JobUID == p.UID && j.Generation == d.IncomingGeneration && q.UID == d.Queue.UID {
			reason := "CheckpointGrace"
			if d.Phase == ledger.DecisionStop {
				reason = "WaitingForDrain"
			}
			problems = errors.Join(problems, s.projectDecision(ctx, j, q, d, reason, now))
			continue
		}
		if d == nil && previous != nil && previous.Incoming.Key.JobUID == p.UID {
			continue // preserve the just-recorded abort reason for this pass
		}
		reason, message := "WaitingForQueueOrder", "Waiting for jobs ranked ahead"
		switch {
		case !accounting.Fits(p.Resources, free[q.UID]):
			reason, message = policy.ReasonQueueBudget, "Waiting for capacity in the requested TrainingQueue"
		case !accounting.Fits(p.Resources, in.PoolFree):
			reason, message = policy.ReasonPoolContention, "Waiting for shared pool capacity"
		}
		problems = errors.Join(problems, s.projectWaiting(ctx, j, policy.EffectivePriority(p, q.Spec), reason, message))
	}
	return problems
}

func (s *Scheduler) projectWaiting(ctx context.Context, j *api.TrainingJob, priority int64, reason, message string) error {
	before := j.Status.DeepCopy()
	j.Status.Phase = api.PhaseQueued
	j.Status.ObservedGeneration = j.Generation
	j.Status.EffectivePriority = priority
	j.Status.QueueReason = reason
	meta.SetStatusCondition(&j.Status.Conditions, metav1.Condition{Type: api.ConditionQueued, Status: metav1.ConditionTrue,
		ObservedGeneration: j.Generation, Reason: reason, Message: message})
	if reflect.DeepEqual(*before, j.Status) {
		return nil
	}
	return s.lifecycle.updateStatus(ctx, j, before)
}

func (s *Scheduler) projectQueues(ctx context.Context, v namespaceView, now time.Time) error {
	snap, err := s.lifecycle.snapshot(ctx)
	if err != nil {
		return err
	}
	poolUsed := v.account(snap)
	o := s.lifecycle.observer
	if o != nil {
		over := !accounting.Fits(poolUsed, s.lifecycle.pool)
		if over && !o.poolOverBudget {
			o.metrics.BudgetViolation("PoolBudget")
		}
		o.poolOverBudget = over
	}
	if len(v.queues) == 0 {
		if o != nil {
			o.metrics.SetQueues(nil)
		}
		return nil
	}
	var pods corev1.PodList
	if len(snap.State.Holds) > 0 {
		if err := s.live.List(ctx, &pods, client.InNamespace(s.attempts.Namespace()), client.MatchingLabels{ledger.ManagedLabel: "true"}); err != nil {
			return err
		}
	}
	queuesByJob := make(map[types.UID]types.UID, len(snap.State.Holds))
	for _, h := range snap.State.Holds {
		if h.NativeJob.UID != "" {
			queuesByJob[h.NativeJob.UID] = h.Queue.UID
		}
	}
	byQueue := make(map[types.UID][]corev1.Pod)
	for i := range pods.Items {
		p := &pods.Items[i]
		owner := metav1.GetControllerOfNoCopy(p)
		if owner != nil && owner.APIVersion == batchv1.SchemeGroupVersion.String() && owner.Kind == "Job" {
			if uid := queuesByJob[owner.UID]; uid != "" {
				byQueue[uid] = append(byQueue[uid], *p)
			}
		}
	}
	var samples map[observability.QueueKey]observability.QueueSample
	if o != nil {
		samples = s.queueSamples(snap, v, now)
	}
	var problems error
	for _, q := range v.queues {
		used, err := accounting.Occupied(byQueue[q.UID])
		if err != nil {
			problems = errors.Join(problems, err)
			delete(samples, queueKey(q))
			continue
		}
		reserved := v.reserved[q.UID]
		const budgetCondition = "BudgetExceeded"
		old := meta.FindStatusCondition(q.Status.Conditions, budgetCondition)
		wasOver := old != nil && old.Status == metav1.ConditionTrue
		over := !accounting.Fits(reserved, q.Spec.Budget)
		changed := false
		const overMessage = "Existing reservations exceed the current queue cap; new admissions are blocked"
		if over {
			changed = meta.SetStatusCondition(&q.Status.Conditions, metav1.Condition{Type: budgetCondition,
				Status: metav1.ConditionTrue, ObservedGeneration: q.Generation, Reason: "QueueBudgetExceeded", Message: overMessage})
		} else {
			changed = meta.RemoveStatusCondition(&q.Status.Conditions, budgetCondition)
		}
		if changed || q.Status.ObservedGeneration != q.Generation || reserved != q.Status.Reserved || used != q.Status.Occupied {
			q.Status.ObservedGeneration, q.Status.Reserved, q.Status.Occupied = q.Generation, reserved, used
			err := s.live.Status().Update(ctx, q)
			problems = errors.Join(problems, err)
			if o != nil && err == nil && over != wasOver {
				reason, kind, message := "QueueBudgetRestored", corev1.EventTypeNormal, "Reservations are within the current queue cap"
				if over {
					o.metrics.BudgetViolation("QueueBudget")
					reason, kind, message = "QueueBudgetExceeded", corev1.EventTypeWarning, overMessage
				}
				o.emit(ctx, q.Namespace, q.Name, q.UID, "TrainingQueue", "status/"+q.ResourceVersion+"/budget", reason, kind, message,
					"reserved", reserved, "occupied", used, "budget", q.Spec.Budget)
			}
		}
		if o != nil {
			key := queueKey(q)
			sample := samples[key]
			sample.Reserved, sample.Occupied = reserved, used
			samples[key] = sample
		}
	}
	if o != nil {
		o.metrics.SetQueues(samples)
	}
	return problems
}
