package controller_test

import (
	"context"
	"errors"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func recoveryFixture(t *testing.T, placement, crash int32) *schedulerFixture {
	t.Helper()
	f := newLifecycleFixture(t)
	job := &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "retry"}, Spec: f.job.Spec}
	job.Spec.MaxPlacementRetries, job.Spec.MaxCrashRetries = placement, crash
	must(t, f.live.Delete(f.ctx, f.job))
	must(t, f.live.Create(f.ctx, job))
	f.job, f.key.JobUID = job, job.UID
	pool := execution.PoolConfig{Capacity: api.Resources{CPUMilli: 2000, MemoryBytes: 1 << 30}, GateImage: "controller:v1", NodeSelector: map[string]string{"pool": "dedicated"}}
	s := &schedulerFixture{lifecycleFixture: f, pool: pool, now: time.Now().UTC().Truncate(time.Second).Add(time.Second)}
	s.useClient(f.live)
	q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: job.Namespace, Name: job.Spec.QueueName}}
	f.get(t, q)
	q.Spec.PlacementTimeoutSeconds, q.Spec.StartupTimeoutSeconds = 3, 10
	must(t, f.live.Update(f.ctx, q))
	return s
}

func (f *schedulerFixture) selectedPending(t *testing.T, bound bool) *corev1.Pod {
	t.Helper()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.AttemptName(f.key)}}
	f.get(t, job)
	pod := f.lifecycleFixture.pod(t, job, "pending")
	f.reconcile(t)
	f.get(t, pod)
	if bound {
		f.bind(t, pod, f.node(t))
		f.get(t, pod)
	}
	pod.Finalizers = append(pod.Finalizers, "example.com/drain")
	must(t, f.live.Update(f.ctx, pod))
	pod.Status.Phase = corev1.PodPending
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
	if bound {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}
	}
	must(t, f.live.Status().Update(f.ctx, pod))
	f.reconcile(t)
	return pod
}

func (f *schedulerFixture) finishNative(t *testing.T) {
	t.Helper()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.AttemptName(f.key)}}
	f.get(t, job)
	if job.DeletionTimestamp.IsZero() {
		t.Fatal("controller did not request foreground retirement")
	}
	job.Finalizers = nil
	must(t, client.IgnoreNotFound(f.live.Update(f.ctx, job)))
}

func (f *schedulerFixture) expectPhase(t *testing.T, phase api.Phase, reason string) {
	t.Helper()
	f.get(t, f.job)
	condition := meta.FindStatusCondition(f.job.Status.Conditions, string(phase))
	if f.job.Status.Phase != phase || reason != "" && (condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != reason) {
		t.Fatalf("want %s/%s, got %+v", phase, reason, f.job.Status)
	}
}

func TestPlacementTimeoutDrainsAndBacksOff(t *testing.T) {
	f := recoveryFixture(t, 1, 0)
	f.reconcile(t)
	pod := f.selectedPending(t, false)
	f.now = f.hold(t).ReservedAt.Add(3 * time.Second)
	f.reconcile(t)
	f.get(t, pod)
	if pod.DeletionTimestamp.IsZero() || f.hold(t).DrainStartedAt.IsZero() {
		t.Fatal("placement deadline did not initiate drain")
	}
	f.forceDisappearance(t, pod)
	f.reconcile(t)
	f.finishNative(t)

	// Interrupt between the two durable writes and between outcome and hold
	// release. Restart must finish each write without spending the retry twice.
	for _, phase := range []api.Phase{api.PhaseAdmitted, api.PhaseQueued} {
		f.useClient(failAfterStatus{Client: f.live, phase: phase, check: func(j *api.TrainingJob) {
			h := f.hold(t)
			if h.RetiredAt.IsZero() || h.Stop.Kind != ledger.StopNeverPermitted || j.Status.Attempt.DrainedAt == nil {
				t.Fatalf("status was persisted out of drain order: %+v, %+v", h, j.Status)
			}
		}})
		_, err := f.scheduler.Reconcile(f.ctx, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: f.job.Namespace}})
		if !errors.Is(err, errStatusInterrupted) {
			t.Fatalf("wanted restart at %s status boundary, got %v", phase, err)
		}
		f.restart(t, "after-"+string(phase))
	}
	f.reconcile(t)
	f.expectPhase(t, api.PhaseQueued, "PlacementTimeout")
	retry := f.job.Status.Retry
	aged := f.job.Status.QueuedMillis
	if retry == nil || retry.PlacementRetries != 1 || retry.CrashRetries != 0 || retry.NotBefore == nil || !retry.NotBefore.Time.Equal(f.now.Add(2*time.Second)) {
		t.Fatalf("placement retry was not accounted once with a two-second backoff: %+v", retry)
	}
	if len(f.snapshot(t).State.Holds) != 0 {
		t.Fatal("completed attempt still held")
	}
	f.now = f.now.Add(time.Second)
	f.reconcile(t)
	if len(f.snapshot(t).State.Holds) != 0 {
		t.Fatal("takeover re-admitted before the persisted backoff elapsed")
	}
	f.now = f.now.Add(time.Second)
	f.reconcile(t)
	f.get(t, f.job)
	if f.job.Status.QueuedMillis != aged {
		t.Fatalf("backoff aged the job from %d to %d ms", aged, f.job.Status.QueuedMillis)
	}
	f.key.Number++
	pod = f.selectedPending(t, false)
	f.now = f.now.Add(3 * time.Second)
	f.reconcile(t)
	f.forceDisappearance(t, pod)
	f.reconcile(t)
	f.finishNative(t)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseFailed, "PlacementTimeout")
	f.restart(t, "terminal-takeover")
	f.now = f.now.Add(time.Minute)
	f.reconcile(t)
	if f.job.Status.Attempt.Number != 2 || len(f.snapshot(t).State.Holds) != 0 {
		t.Fatal("a second placement retry escaped the job's one-retry budget")
	}
}

var errStatusInterrupted = errors.New("interrupted after durable status write")

type failAfterStatus struct {
	client.Client
	phase api.Phase
	check func(*api.TrainingJob)
}

type failAfterStatusWriter struct {
	client.SubResourceWriter
	fault failAfterStatus
}

func (f failAfterStatus) Status() client.SubResourceWriter {
	return failAfterStatusWriter{SubResourceWriter: f.Client.Status(), fault: f}
}

func (w failAfterStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if err := w.SubResourceWriter.Update(ctx, obj, opts...); err != nil {
		return err
	}
	if j, ok := obj.(*api.TrainingJob); ok && j.Status.Phase == w.fault.phase && j.Status.Attempt != nil && j.Status.Attempt.DrainedAt != nil {
		w.fault.check(j)
		return errStatusInterrupted
	}
	return nil
}

func TestBoundStartupTimeoutUsesCrashBudget(t *testing.T) {
	f := recoveryFixture(t, 0, 1)
	f.reconcile(t)
	pod := f.selectedPending(t, true)
	bound := f.hold(t).BoundAt
	if bound.IsZero() {
		t.Fatal("fixture did not record bind")
	}
	f.now = bound.Add(9 * time.Second)
	f.reconcile(t)
	f.get(t, pod)
	if !pod.DeletionTimestamp.IsZero() {
		t.Fatal("bound pod used the shorter placement deadline")
	}
	f.now = bound.Add(10 * time.Second)
	f.reconcile(t)
	f.get(t, pod)
	if pod.DeletionTimestamp.IsZero() {
		t.Fatal("bound ImagePullBackOff did not drain at startup deadline")
	}
	f.forceDisappearance(t, pod)
	f.reconcile(t)
	f.finishNative(t)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseQueued, "StartupTimeout")
	if r := f.job.Status.Retry; r == nil || r.CrashRetries != 1 || r.PlacementRetries != 0 {
		t.Fatalf("bound startup timeout spent the wrong retry budget: %+v", r)
	}
}

func TestRecoveryExitReasonsAndRequiredRestore(t *testing.T) {
	for _, tt := range []struct {
		code   int32
		phase  api.Phase
		reason string
	}{{0, api.PhaseSucceeded, "WorkerSucceeded"}, {1, api.PhaseQueued, "WorkerExited"}, {42, api.PhaseFailed, "RestoreFailed"}, {43, api.PhaseFailed, "CheckpointWriteFailed"}} {
		t.Run(tt.reason, func(t *testing.T) {
			f := recoveryFixture(t, 0, 1)
			pod, _ := f.permitted(t)
			f.reconcile(t)
			f.get(t, pod)
			pod.Status.Phase = corev1.PodFailed
			if tt.code == 0 {
				pod.Status.Phase = corev1.PodSucceeded
			}
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", ContainerID: "containerd://worker", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: "containerd://worker", ExitCode: tt.code, FinishedAt: metav1.Now()}}}}
			must(t, f.live.Status().Update(f.ctx, pod))
			f.reconcile(t)
			must(t, client.IgnoreNotFound(f.live.Delete(f.ctx, pod, client.GracePeriodSeconds(0))))
			f.reconcile(t)
			f.finishNative(t)
			f.reconcile(t)
			f.expectPhase(t, tt.phase, tt.reason)
			if tt.phase == api.PhaseQueued {
				retry := f.job.Status.Retry
				if retry == nil || retry.CrashRetries != 1 || retry.PlacementRetries != 0 || retry.NotBefore == nil {
					t.Fatalf("worker exit did not spend a crash retry: %+v", retry)
				}
				f.now = retry.NotBefore.Time
				f.reconcile(t)
				f.key.Number++
				_, ctl := f.control(t)
				if !ctl.MustRestore {
					t.Fatal("retry after a durable permit reset training without an SDK-validated checkpoint")
				}
			}
		})
	}
}

func TestRecoveryNodeLossWaitsForExactFence(t *testing.T) {
	f := recoveryFixture(t, 0, 0)
	pod, node := f.permitted(t)
	f.forceDisappearance(t, pod)
	must(t, f.live.Delete(f.ctx, node))
	f.reconcile(t)
	if h := f.hold(t); h.DrainStartedAt.IsZero() || h.Stop.Kind != "" {
		t.Fatalf("node loss did not stage a drain without proof: %+v", h)
	}
	f.restart(t, "node-loss")
	fencedAt := time.Now().UTC().Format(time.RFC3339Nano)
	fence := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.FenceConfigMap}, Data: map[string]string{execution.FenceDataKey: `{"wrong-node-uid":{"fencedAt":"` + fencedAt + `","evidence":"power removed"}}`}}
	must(t, f.live.Create(f.ctx, fence))
	f.reconcile(t)
	if h := f.hold(t); h.Stop.Kind != "" {
		t.Fatalf("wrong node UID supplied proof: %+v", h)
	}
	fence.Data[execution.FenceDataKey] = `{"` + string(node.UID) + `":{"fencedAt":"` + fencedAt + `","evidence":"power removed"}}`
	must(t, f.live.Update(f.ctx, fence))
	f.reconcile(t)
	f.finishNative(t)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseFailed, "NodeLost")
}

func TestRecoveryQueueDeletionDoesNotDropHolds(t *testing.T) {
	f := recoveryFixture(t, 0, 0)
	pod, _ := f.permitted(t)
	q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: f.job.Spec.QueueName}}
	f.get(t, q)
	must(t, f.live.Delete(f.ctx, q))
	f.get(t, pod)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", ContainerID: "containerd://worker",
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
	f.reconcile(t)
	if h := f.hold(t); h.Pod.UID != pod.UID || !h.DrainStartedAt.IsZero() {
		t.Fatalf("deleting the queue stopped or forgot previously authorized work: %+v", h)
	}
	f.expectPhase(t, api.PhaseRunning, "WorkerStarted")
	pending := f.pending(t, "no-queue", q.Name, 500, 0)
	f.reconcile(t)
	f.get(t, pending)
	if pending.Status.QueueReason != "MissingQueue" || pending.Status.Attempt != nil {
		t.Fatalf("deleted queue admitted new work: %+v", pending.Status)
	}
}

func TestRecoveryMissingNativeKeepsPermittedPodCharged(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
	must(t, f.live.Delete(f.ctx, f.incoming))
	native := f.native(t)
	must(t, f.live.Delete(f.ctx, native, client.PropagationPolicy(metav1.DeletePropagationBackground)))
	if err := f.live.Get(f.ctx, client.ObjectKeyFromObject(native), native); !apierrors.IsNotFound(err) {
		t.Fatalf("fixture native Job did not disappear: %v", err)
	}
	f.reconcile(t)
	f.get(t, f.pod)
	if f.pod.DeletionTimestamp.IsZero() || f.hold(t).Stop.Kind != "" || f.permit(t) != "" {
		t.Fatal("missing native Job must drain, but cannot prove its worker stopped")
	}
}

func TestRecoveryUnboundTerminalPodIsNotPlacementTimeout(t *testing.T) {
	f := recoveryFixture(t, 0, 1)
	f.reconcile(t)
	pod := f.selectedPending(t, false)
	pod.Status.Phase = corev1.PodFailed
	must(t, f.live.Status().Update(f.ctx, pod))
	f.reconcile(t)
	f.get(t, pod)
	if pod.DeletionTimestamp.IsZero() {
		t.Fatal("a terminal unbound selected Pod must be retired even without a placement timeout")
	}
	f.forceDisappearance(t, pod)
	f.reconcile(t)
	f.finishNative(t)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseQueued, "StartupFailed")
}

func TestRecoveryReplaysPreviouslyStagedDrain(t *testing.T) {
	f := recoveryFixture(t, 0, 1)
	f.reconcile(t)
	pod := f.selectedPending(t, false)
	_, err := f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	f.restart(t, "already-draining")
	f.now = f.now.Add(time.Minute)
	f.forceDisappearance(t, pod)
	f.reconcile(t)
	f.finishNative(t)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseQueued, "AttemptInterrupted")
}

func TestRecoveryUnconfirmedCleanupDoesNotBlockSurplus(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
	must(t, f.live.Delete(f.ctx, f.incoming))
	small := f.pending(t, "surplus", f.job.Spec.QueueName, 500, 0)
	f.desired(t, api.DesiredStateCancel)
	must(t, f.live.Create(f.ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.FenceConfigMap},
		Data:       map[string]string{execution.FenceDataKey: "{not valid}"},
	}))
	if _, err := f.scheduler.Reconcile(f.ctx, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: f.job.Namespace}}); err == nil {
		t.Fatal("bad infrastructure fence was not surfaced")
	}
	if h := f.hold(t); h.DrainStartedAt.IsZero() || h.Stop.Kind != "" {
		t.Fatalf("unconfirmed cleanup raced ahead of proof: %+v", h)
	}
	f.get(t, f.job)
	condition := meta.FindStatusCondition(f.job.Status.Conditions, "DrainPending")
	if condition == nil || condition.Reason != "NativeCleanupError" {
		t.Fatalf("cleanup error was not reported on its parent: %+v", f.job.Status)
	}
	f.hasJob(t, small, true)
}
