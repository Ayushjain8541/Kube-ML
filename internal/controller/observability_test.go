package controller_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"
	"kubeml.dev/scheduler/internal/observability"
)

func TestSchedulerObservesDurablePreemptionOnce(t *testing.T) {
	f := newSchedulerFixture(t, 5, api.GraceExpiryUseLastCommitted, 1000, 1500)
	install := func() *prometheus.Registry {
		reg := prometheus.NewPedanticRegistry()
		m, err := observability.Register(reg)
		must(t, err)
		f.scheduler.SetMetrics(m)
		return reg
	}
	reg := install()
	// Make the checkpoint stale for costing without recording a different report.
	f.incoming.Spec.DesiredState = api.DesiredStateSuspend
	must(t, f.live.Update(f.ctx, f.incoming))
	f.report(t, execution.AttemptID(f.key), 1, 1, 10, "")
	f.reconcile(t)
	f.now = f.now.Add(time.Minute)
	f.get(t, f.incoming)
	f.incoming.Spec.DesiredState = api.DesiredStateRun
	must(t, f.live.Update(f.ctx, f.incoming))
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace)
	f.reconcile(t)
	assertEvents := func(reason string, want int) {
		t.Helper()
		var events corev1.EventList
		must(t, f.live.List(f.ctx, &events, client.InNamespace(f.job.Namespace)))
		count := 0
		for _, event := range events.Items {
			if event.Reason == reason {
				count++
				if event.InvolvedObject.UID != f.job.UID && event.InvolvedObject.UID != f.incoming.UID {
					t.Errorf("event has wrong subject: %+v", event)
				}
			}
		}
		if count != want {
			t.Fatalf("events with reason %s = %d, want %d", reason, count, want)
		}
	}
	assertEvents("PreemptionRequired", 1)
	if v := metric(t, reg, "kubeml_decisions_total", "reason", "PreemptionRequired"); v.GetCounter().GetValue() != 1 {
		t.Fatalf("decision proposals: %v", v)
	}
	if v := metric(t, reg, "kubeml_checkpoint_duration_seconds", "queue", "queue").GetHistogram(); v.GetSampleCount() != 1 || v.GetSampleSum() != 0.001 {
		t.Fatalf("checkpoint samples: %v", v)
	}
	if v := metric(t, reg, "kubeml_resources_reserved", "resource", "cpu_millicores"); v.GetGauge().GetValue() != 1000 {
		t.Fatalf("reserved CPU: %v", v)
	}
	if v := metric(t, reg, "kubeml_resources_occupied", "resource", "cpu_millicores"); v.GetGauge().GetValue() != 1000 {
		t.Fatalf("occupied CPU: %v", v)
	}
	if v := metric(t, reg, "kubeml_telemetry_fallback_total", "queue", "queue"); v.GetCounter().GetValue() != 1 {
		t.Fatalf("fallback decisions: %v", v)
	}
	f.now = f.phase(t, ledger.DecisionGrace).Deadline
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
	f.reconcile(t)
	assertEvents("StopAuthorized", 1)
	assertEvents("Preempted", 0)
	if h := metric(t, reg, "kubeml_preemption_grace_seconds", "reason", "StopAuthorized").GetHistogram(); h.GetSampleCount() != 1 || h.GetSampleSum() != 5 {
		t.Fatalf("grace includes wrong time or extra samples: %v", h)
	}
	f.restart(t, "observability-takeover")
	after := install()
	f.reconcile(t)
	assertEvents("PreemptionRequired", 1)
	assertEvents("StopAuthorized", 1)
	assertEvents("Preempted", 0)
	if v := metric(t, after, "kubeml_decisions_total", "reason", "PreemptionRequired"); v != nil {
		t.Fatalf("replayed proposal on takeover: %v", v)
	}
	if v := metric(t, after, "kubeml_checkpoint_duration_seconds", "queue", "queue"); v != nil {
		t.Fatalf("replayed checkpoint on takeover: %v", v)
	}
	f.confirmDrain(t)
	assertEvents("Preempted", 1)
	if v := metric(t, after, "kubeml_decisions_total", "reason", "Fits"); v != nil {
		t.Fatalf("preempting admission was counted a second time: %v", v)
	}
	f.get(t, f.incoming)
	if d := f.incoming.Status.LastDecision; d == nil || d.Reason != "PreemptionRequired" || d.ID == "" {
		t.Fatalf("completing automatic STOP erased the proposal: %+v", d)
	}
	f.get(t, f.job)
	if a := f.job.Status.Attempt; a == nil || a.DrainedAt == nil || a.OutcomeReason != "Preempted" {
		t.Fatalf("not a persisted retired victim: %+v", f.job.Status)
	}
	f.restart(t, "after-retirement")
	install()
	f.reconcile(t)
	assertEvents("Preempted", 1)
}

func TestSchedulerObservesQueueBudgetTransition(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
	reg := prometheus.NewPedanticRegistry()
	m, err := observability.Register(reg)
	must(t, err)
	f.scheduler.SetMetrics(m)
	q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "queue"}}
	f.get(t, q)
	q.Spec.Budget.CPUMilli = 900
	must(t, f.live.Update(f.ctx, q))
	f.reconcile(t)
	f.reconcile(t)
	if v := metric(t, reg, "kubeml_budget_violations_total", "reason", "QueueBudget"); v.GetCounter().GetValue() != 1 {
		t.Fatalf("cap shrink counted incorrectly: %v", v)
	}
	if v := metric(t, reg, "kubeml_resources_reserved", "resource", "cpu_millicores"); v.GetGauge().GetValue() != 1000 {
		t.Fatalf("cap shrink forgot live holds: %v", v)
	}
	f.restart(t, "budget-takeover")
	after := prometheus.NewPedanticRegistry()
	m, err = observability.Register(after)
	must(t, err)
	f.scheduler.SetMetrics(m)
	f.reconcile(t)
	if v := metric(t, after, "kubeml_budget_violations_total", "reason", "QueueBudget"); v.GetCounter().GetValue() != 0 {
		t.Fatalf("cap shrink replayed: %v", v)
	}
	f.report(t, execution.AttemptID(f.key), 1, 1, 1, "")
	f.now = f.now.Add(2 * time.Second)
	f.reconcile(t)
	if v := metric(t, after, "kubeml_recovery_duration_seconds", "queue", "queue"); v != nil {
		t.Fatalf("initial attempt reported a recovery that never ran: %v", v)
	}
}

func TestSchedulerObservesRestoreReportOnce(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
	must(t, f.live.Delete(f.ctx, f.incoming))
	reg := prometheus.NewPedanticRegistry()
	m, err := observability.Register(reg)
	must(t, err)
	f.scheduler.SetMetrics(m)
	f.desired(t, api.DesiredStateSuspend)
	f.reconcile(t)
	_, ctl := f.control(t)
	if ctl.CheckpointRequest == nil {
		t.Fatal("manual checkpoint request was not published")
	}
	f.report(t, execution.AttemptID(f.key), 1, 1, 10, ctl.CheckpointRequest.ID)
	f.reconcile(t)
	f.confirmDrain(t)
	f.expectPhase(t, api.PhaseSuspended, "Suspended")
	if v := metric(t, reg, "kubeml_recovery_duration_seconds", "queue", "queue"); v != nil {
		t.Fatalf("suspension incorrectly counted as restore: %v", v)
	}
	f.desired(t, api.DesiredStateRun)
	f.reconcile(t)
	f.key.Number++
	f.get(t, f.job)
	native := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.AttemptName(f.key)}}
	f.get(t, native)
	pod := f.lifecycleFixture.pod(t, native, "restore")
	_, err = f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	f.get(t, pod)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: f.pod.Spec.NodeName}}
	f.get(t, node)
	f.bind(t, pod, node)
	f.runningGate(t, pod)
	_, err = f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	f.get(t, pod)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", ContainerID: "containerd://restoring-worker", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
	f.now = f.hold(t).PermittedAt.Add(time.Second)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.ReportName(f.key)}}
	for seq := 1; seq <= 2; seq++ {
		f.get(t, cm)
		cm.Data[execution.ReportDataKey] = fmt.Sprintf(`{"attemptId":%q,"seq":%d,"checkpointCapable":true,"activeMillis":1500,"step":11,"restoreMillis":375}`, execution.AttemptID(f.key), seq)
		must(t, f.live.Update(f.ctx, cm))
		f.reconcile(t)
	}
	if h := metric(t, reg, "kubeml_recovery_duration_seconds", "queue", "queue").GetHistogram(); h.GetSampleCount() != 1 || h.GetSampleSum() != 0.375 {
		t.Fatalf("restore samples: %v", h)
	}
}

func TestSchedulerDirectDecisionsAndAccountingOnActivePasses(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 500)
	reg := prometheus.NewPedanticRegistry()
	m, err := observability.Register(reg)
	must(t, err)
	f.scheduler.SetMetrics(m)
	q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "queue"}}
	f.get(t, q)
	q.Spec.Backfill = true
	must(t, f.live.Update(f.ctx, q))
	head := &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: "gpu-head"}, Spec: f.job.Spec}
	head.Spec.Resources.CPUMilli, head.Spec.Resources.GPUs, head.Spec.Priority = 1, 1, 99
	must(t, f.live.Create(f.ctx, head))
	second := f.pending(t, "another", q.Name, 250, 90)
	third := f.pending(t, "third", q.Name, 200, 80)
	// Existing decision may be from an earlier aborted proposal on this job.
	second.Status.LastDecision = &api.SchedulingDecisionStatus{ID: "auto-old", Policy: api.PolicyCheckpointAware, Reason: "PreemptionRequired"}
	must(t, f.live.Status().Update(f.ctx, second))
	seen := map[string]bool{}
	for _, tc := range []struct {
		job      *api.TrainingJob
		reserved float64
		reason   string
	}{{f.incoming, 1500, "Fits"}, {second, 1750, "Backfill"}, {third, 1950, "Backfill"}} {
		f.reconcile(t)
		f.get(t, tc.job)
		d := tc.job.Status.LastDecision
		if d == nil || d.ID == "" || d.ID == "auto-old" || seen[d.ID] || d.Reason != tc.reason || d.Policy != api.PolicyCheckpointAware || tc.job.Status.Attempt == nil {
			t.Errorf("missing or incorrect durable decision on %s: %+v", tc.job.Name, tc.job.Status)
		} else {
			seen[d.ID] = true
		}
		if v := metric(t, reg, "kubeml_resources_reserved", "resource", "cpu_millicores").GetGauge().GetValue(); v != tc.reserved {
			t.Errorf("after %s, reserved %v, want %v", tc.job.Name, v, tc.reserved)
		}
		if v := metric(t, reg, "kubeml_resources_occupied", "resource", "cpu_millicores").GetGauge().GetValue(); v != 1000 {
			t.Errorf("after %s, occupied %v, want 1000", tc.job.Name, v)
		}
	}
}

func TestSchedulerReplaysDirectDecisionAfterStatusFailure(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 500)
	fault := errors.New("interrupted before admission status write")
	f.useClient(admissionStatusFault{Client: f.live, name: f.incoming.Name, err: fault})
	reg := prometheus.NewPedanticRegistry()
	m, err := observability.Register(reg)
	must(t, err)
	f.scheduler.SetMetrics(m)
	_, err = f.scheduler.Reconcile(f.ctx, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: f.job.Namespace}})
	if !errors.Is(err, fault) {
		t.Fatalf("wanted status fault, got %v", err)
	}
	if v := metric(t, reg, "kubeml_decisions_total", "reason", "Fits").GetCounter().GetValue(); v != 1 {
		t.Fatalf("reservation was not counted before the status failure: %v", v)
	}
	f.get(t, f.incoming)
	if f.incoming.Status.LastDecision != nil || f.incoming.Status.Attempt != nil {
		t.Fatalf("fault did not interrupt status: %+v", f.incoming.Status)
	}
	// Change the queue policy before takeover. The replay must use the policy
	// from the persisted reservation rather than today's policy.
	q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: f.incoming.Spec.QueueName}}
	f.get(t, q)
	q.Spec.Policy = api.PolicyFIFO
	must(t, f.live.Update(f.ctx, q))
	f.restart(t, "direct-admission-takeover")
	after := prometheus.NewPedanticRegistry()
	m, err = observability.Register(after)
	must(t, err)
	f.scheduler.SetMetrics(m)
	f.reconcile(t)
	f.get(t, f.incoming)
	d := f.incoming.Status.LastDecision
	if d == nil || d.ID == "" || d.Reason != "Fits" || d.Policy != api.PolicyCheckpointAware || f.incoming.Status.Attempt == nil {
		t.Fatalf("replay did not project the original reservation: %+v", f.incoming.Status)
	}
	id := d.ID
	f.reconcile(t)
	f.get(t, f.incoming)
	if f.incoming.Status.LastDecision.ID != id || metric(t, after, "kubeml_decisions_total", "reason", "Fits") != nil {
		t.Fatal("projected reservation was replaced or counted again")
	}
}

type admissionStatusFault struct {
	client.Client
	name string
	err  error
}

func (c admissionStatusFault) Status() client.SubResourceWriter {
	return admissionStatusWriter{SubResourceWriter: c.Client.Status(), fault: c}
}

type admissionStatusWriter struct {
	client.SubResourceWriter
	fault admissionStatusFault
}

func (w admissionStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if j, ok := obj.(*api.TrainingJob); ok && j.Name == w.fault.name && j.Status.Attempt != nil {
		return w.fault.err
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func metric(t *testing.T, r *prometheus.Registry, name, label, value string) *dto.Metric {
	t.Helper()
	families, err := r.Gather()
	must(t, err)
	for _, f := range families {
		if f.GetName() == name {
			for _, m := range f.Metric {
				for _, l := range m.Label {
					if l.GetName() == label && l.GetValue() == value {
						return m
					}
				}
			}
		}
	}
	return nil
}
