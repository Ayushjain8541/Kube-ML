package controller

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"
	"kubeml.dev/scheduler/internal/observability"
)

// observer is driven strictly by successful durable writes, never by looking at
// a snapshot at startup. No in-memory key cache or event replay is needed.
// Metrics and events are best effort: a crash after a write can lose a sample
// rather than replay it as a fresh transition on the next leader.
type observer struct {
	live           client.Client
	metrics        *observability.Metrics
	poolOverBudget bool
}

// SetMetrics enables the leader's scheduler metrics and transition reporting.
// Call before starting reconciliation.
func (s *Scheduler) SetMetrics(m *observability.Metrics) {
	s.lifecycle.observer = &observer{live: s.live, metrics: m}
}

func (s *Scheduler) emitDecision(ctx context.Context, d *ledger.Decision, phase, reason, kind, message string) {
	if o := s.lifecycle.observer; o != nil {
		o.emit(ctx, s.attempts.Namespace(), d.Incoming.JobName, d.Incoming.Key.JobUID, "TrainingJob", d.ID+"/"+phase, reason, kind, d.ID+": "+message,
			"queue", d.Queue.Name, "attempt", d.Incoming.Key.Number, "decision", d.ID, "policy", d.Policy, "telemetryFallback", d.CostFallback,
			"victims", d.Victims, "cpuMillicoreSeconds", d.Cost.CPUMilliCoreSeconds, "gpuMilliseconds", d.Cost.GPUMilliseconds)
	}
}

func (s *Scheduler) observeGrace(ctx context.Context, d *ledger.Decision, now time.Time, reason, kind, message string) {
	if o := s.lifecycle.observer; o != nil && !d.StartedAt.IsZero() {
		elapsed := now.Sub(d.StartedAt)
		if d.Expiry == "" {
			elapsed = 0
		}
		o.metrics.Grace(observability.QueueKey(d.Queue), d.Policy, reason, elapsed)
	}
	s.emitDecision(ctx, d, "grace-ended", reason, kind, message)
}

func (o *observer) emit(ctx context.Context, ns, name string, uid types.UID, subject, transition, reason, kind, message string, details ...any) {
	// The digest avoids Event name length limits and includes the exact identity
	// of the subject and transition, not just a reason or a timestamp bucket.
	key := sha256.Sum256([]byte(string(uid) + "/" + transition + "/" + reason))
	event := corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("kubeml-%x", key[:16])},
		InvolvedObject: corev1.ObjectReference{APIVersion: api.GroupVersion.String(), Kind: subject, Namespace: ns, Name: name, UID: uid},
		Reason:         reason, Type: kind, Message: message, EventTime: metav1.NewMicroTime(time.Now()),
		Action: "ObserveTransition", ReportingController: "scheduling.kubeml.io/controller", ReportingInstance: "kubeml-controller",
	}
	log := ctrl.LoggerFrom(ctx)
	if err := o.live.Create(ctx, &event); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return
		}
		log.Error(err, "could not create scheduling event", "namespace", ns, "name", name, "reason", reason)
	}
	fields := []any{"namespace", ns, "name", name, "uid", uid, "kind", subject, "reason", reason, "transition", transition}
	log.Info(message, append(fields, details...)...)
}

func (l *Lifecycle) updateStatus(ctx context.Context, j *api.TrainingJob, before *api.TrainingJobStatus) error {
	if err := l.live.Status().Update(ctx, j); err != nil {
		return err
	}
	o := l.observer
	if o == nil {
		return nil
	}
	status := &j.Status
	// A retired attempt has one applied outcome; DrainedAt alone is not one.
	// Include the attempt in the identity even if the reason repeats on retry.
	if a := status.Attempt; a != nil && a.DrainedAt != nil && a.OutcomeReason != "" &&
		(before.Attempt == nil || before.Attempt.Number != a.Number || before.Attempt.OutcomeReason != a.OutcomeReason) {
		kind := corev1.EventTypeNormal
		switch a.OutcomeReason {
		case "Preempted", "Suspended", "Cancelled", "WorkerSucceeded":
		default:
			kind = corev1.EventTypeWarning
		}
		message := outcomeMessage(a.OutcomeReason)
		if a.OutcomeReason == "Preempted" {
			message = "Worker drained after voluntary preemption"
		}
		o.emit(ctx, j.Namespace, j.Name, j.UID, "TrainingJob", fmt.Sprintf("attempt/%d/outcome", a.Number), a.OutcomeReason, kind, message,
			"queue", j.Spec.QueueName, "attempt", a.Number, "phase", status.Phase, "drainedAt", a.DrainedAt)
	} else if status.Phase != before.Phase && status.Phase != api.PhasePreempting && status.Phase != api.PhaseAdmitted {
		if c := meta.FindStatusCondition(status.Conditions, string(status.Phase)); c != nil && c.Status == metav1.ConditionTrue {
			kind := corev1.EventTypeNormal
			if status.Phase == api.PhaseFailed {
				kind = corev1.EventTypeWarning
			}
			o.emit(ctx, j.Namespace, j.Name, j.UID, "TrainingJob", "status/"+j.ResourceVersion+"/phase", c.Reason, kind, c.Message,
				"queue", j.Spec.QueueName, "generation", c.ObservedGeneration, "phase", status.Phase)
		}
	}
	for _, name := range [...]string{api.ConditionSuspendBlocked, ConditionDrainPending} {
		c := meta.FindStatusCondition(status.Conditions, name)
		if c == nil || c.Status != metav1.ConditionTrue {
			continue
		}
		old := meta.FindStatusCondition(before.Conditions, name)
		if old != nil && old.Status == c.Status && old.Reason == c.Reason && old.ObservedGeneration == c.ObservedGeneration {
			continue
		}
		o.emit(ctx, j.Namespace, j.Name, j.UID, "TrainingJob", "status/"+j.ResourceVersion+"/"+name, c.Reason, corev1.EventTypeWarning, c.Message,
			"queue", j.Spec.QueueName, "generation", c.ObservedGeneration, "phase", status.Phase)
	}
	return nil
}

func queueKey(q *api.TrainingQueue) observability.QueueKey {
	return observability.QueueKey{Name: q.Name, UID: q.UID}
}

func (s *Scheduler) queueSamples(snap ledger.Snapshot, v namespaceView, now time.Time) map[observability.QueueKey]observability.QueueSample {
	samples := make(map[observability.QueueKey]observability.QueueSample, len(v.queues))
	for _, p := range v.policy.Pending {
		if _, reserved := v.held[p.UID]; reserved {
			continue
		}
		q := queueKey(v.queues[v.jobs[p.UID].Spec.QueueName])
		sample := samples[q]
		sample.Wait = max(sample.Wait, p.QueuedDuration)
		samples[q] = sample
	}
	for uid, j := range v.jobs {
		queue := v.queues[j.Spec.QueueName]
		if terminalJob(j) || !j.DeletionTimestamp.IsZero() || queue == nil {
			continue
		}
		var at time.Time
		if c := j.Status.LatestCheckpoint; c != nil {
			at = c.FirstAcceptedAt.Time
		}
		if key, ok := v.held[uid]; ok {
			h := snap.State.Holds[key]
			if h.Queue.UID != queue.UID {
				continue // a replaced queue does not inherit an old hold's observation
			}
			r := h.Report
			if c := j.Status.LatestCheckpoint; r.Checkpoint.Sequence > 0 && (c == nil || c.Attempt < key.Number || c.Attempt == key.Number && c.Sequence < r.Checkpoint.Sequence) {
				at = r.CheckpointAcceptedAt
			}
		}
		if at.IsZero() {
			continue
		}
		q := queueKey(queue)
		sample := samples[q]
		sample.CheckpointAge = max(sample.CheckpointAge, now.Sub(at))
		sample.HasCheckpoint = true
		samples[q] = sample
	}
	return samples
}
