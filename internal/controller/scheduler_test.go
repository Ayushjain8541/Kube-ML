package controller_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/controller"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type schedulerFixture struct {
	*lifecycleFixture
	scheduler *controller.Scheduler
	incoming  *api.TrainingJob
	pod       *corev1.Pod
	now       time.Time
	pool      execution.PoolConfig
}

func newSchedulerFixture(t *testing.T, grace int32, expiry api.GraceExpiry, victimCPU, incomingCPU int64) *schedulerFixture {
	t.Helper()
	f := newLifecycleFixture(t)
	pool := execution.PoolConfig{Capacity: api.Resources{CPUMilli: 2000, MemoryBytes: 1 << 30}, GateImage: "controller:v1", NodeSelector: map[string]string{"pool": "dedicated"}}
	q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "queue"}}
	f.get(t, q)
	q.Spec.Policy, q.Spec.GraceSeconds, q.Spec.GraceExpiry = api.PolicyCheckpointAware, grace, expiry
	q.Spec.MinRunSeconds, q.Spec.CooldownSeconds = 0, 60
	must(t, f.live.Update(f.ctx, q))
	if victimCPU != f.job.Spec.Resources.CPUMilli {
		old := f.job
		f.job = &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: old.Namespace, Name: "victim"}, Spec: old.Spec}
		f.job.Spec.Resources.CPUMilli = victimCPU
		must(t, f.live.Delete(f.ctx, old))
		must(t, f.live.Create(f.ctx, f.job))
		f.key.JobUID = f.job.UID
	}
	pod, _ := f.permitted(t)
	f.get(t, pod)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", ContainerID: "containerd://worker", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
	f2 := &schedulerFixture{lifecycleFixture: f, now: time.Now().UTC().Add(time.Second), pool: pool, pod: pod}
	f2.scheduler = controller.NewScheduler(f.live, f.store, f.attempts, pool.Capacity, func() time.Time { return f2.now })
	f2.incoming = f2.pending(t, "incoming", q.Name, incomingCPU, 100)
	return f2
}

func (f *schedulerFixture) pending(t *testing.T, name, queue string, cpu int64, priority int32) *api.TrainingJob {
	t.Helper()
	job := &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: name}, Spec: f.job.Spec}
	job.Spec.QueueName, job.Spec.Resources.CPUMilli, job.Spec.Priority = queue, cpu, priority
	must(t, f.live.Create(f.ctx, job))
	return job
}

func (f *schedulerFixture) reconcile(t *testing.T) ctrl.Result {
	t.Helper()
	result, err := f.scheduler.Reconcile(f.ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: f.job.Namespace}})
	must(t, err)
	return result
}

func (f *schedulerFixture) report(t *testing.T, attempt string, seq, version, step int, ack string) {
	t.Helper()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.ReportName(f.key)}}
	f.get(t, cm)
	raw := fmt.Sprintf(`{"attemptId":%q,"seq":%d,"checkpointCapable":true,"activeMillis":1000,"step":%d,"restoreMillis":0`, attempt, seq, step)
	if version != 0 {
		raw += fmt.Sprintf(`,"checkpoint":{"attempt":1,"sequence":%d,"step":%d,"activeMillis":1000,"writeMillis":1}`, version, step)
	}
	if ack != "" {
		raw += fmt.Sprintf(`,"ackRequestId":%q`, ack)
	}
	cm.Data[execution.ReportDataKey] = raw + "}"
	must(t, f.live.Update(f.ctx, cm))
}

func (f *schedulerFixture) snapshot(t *testing.T) ledger.Snapshot {
	t.Helper()
	s, err := f.store.Load(f.ctx)
	must(t, err)
	return s
}

func (f *schedulerFixture) phase(t *testing.T, want ledger.DecisionPhase) *ledger.Decision {
	t.Helper()
	d := f.snapshot(t).State.Decision
	if want == "" && d == nil || d != nil && d.Phase == want {
		return d
	}
	t.Fatalf("want decision phase %q, got %#v", want, d)
	return nil
}

func (f *schedulerFixture) control(t *testing.T) (*corev1.ConfigMap, execution.Control) {
	t.Helper()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.ControlName(f.key)}}
	f.get(t, cm)
	var ctl execution.Control
	must(t, json.Unmarshal([]byte(cm.Data[execution.ControlDataKey]), &ctl))
	return cm, ctl
}

func (f *schedulerFixture) startGrace(t *testing.T, version int) string {
	t.Helper()
	f.report(t, execution.AttemptID(f.key), 1, version, 10, "")
	f.reconcile(t)
	d := f.phase(t, ledger.DecisionGrace)
	f.reconcile(t)
	_, ctl := f.control(t)
	if ctl.CheckpointRequest == nil || ctl.CheckpointRequest.ID != d.ID || !ctl.CheckpointRequest.Deadline.Equal(d.Deadline) {
		t.Fatalf("the persisted request was not published: %#v", ctl)
	}
	return d.ID
}

func (f *schedulerFixture) hasJob(t *testing.T, job *api.TrainingJob, want bool) {
	t.Helper()
	key := client.ObjectKey{Namespace: job.Namespace, Name: execution.AttemptName(ledger.AttemptKey{JobUID: job.UID, Number: 1})}
	err := f.live.Get(f.ctx, key, &batchv1.Job{})
	if want {
		must(t, err)
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("native Job %s exists or read failed: %v", key, err)
	}
}

func (f *schedulerFixture) confirmDrain(t *testing.T) {
	t.Helper()
	f.get(t, f.pod)
	f.pod.Status.Phase = corev1.PodFailed
	f.pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: 143, Reason: "Error", FinishedAt: metav1.Now(), ContainerID: f.pod.Status.ContainerStatuses[0].ContainerID}}
	must(t, f.live.Status().Update(f.ctx, f.pod))
	// envtest lacks the kubelet and garbage collector: retire the proved Pod
	// and remove the foreground finalizer after the real controller requests it.
	f.reconcile(t)
	if err := f.live.Get(f.ctx, client.ObjectKeyFromObject(f.pod), f.pod); err == nil {
		must(t, client.IgnoreNotFound(f.live.Delete(f.ctx, f.pod, client.GracePeriodSeconds(0))))
	} else if !apierrors.IsNotFound(err) {
		must(t, err)
	}
	f.reconcile(t)
	f.finishForeground(t)
	f.reconcile(t)
	f.reconcile(t)
}

func TestGraceRequiresMatchingCommit(t *testing.T) {
	f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
	id := f.startGrace(t, 1)
	graceStarted := f.now
	f.report(t, string(f.key.JobUID)+"/2", 2, 2, 11, id)
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace)
	f.report(t, execution.AttemptID(f.key), 2, 1, 10, id)
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace)
	f.report(t, execution.AttemptID(f.key), 2, 2, 11, id) // duplicate seq, changed payload
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace)
	f.report(t, execution.AttemptID(f.key), 3, 2, 11, id)
	f.now = f.now.Add(time.Second)
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
	f.hasJob(t, f.incoming, false)
	f.reconcile(t)
	f.confirmDrain(t)
	f.hasJob(t, f.incoming, true)
	f.get(t, f.job)
	if f.job.Status.Phase != api.PhaseQueued || f.job.Status.Attempt.DrainedAt == nil || f.job.Status.CooldownUntil == nil {
		t.Fatalf("voluntary stop failed to persist queued retirement: %+v", f.job.Status)
	}
	f.get(t, f.incoming)
	if f.incoming.Status.Attempt == nil || f.incoming.Status.Attempt.AdmittedAt == nil {
		t.Fatal("no admission timestamp after the confirmed drain")
	}
	t.Logf("checkpoint-to-admission latency including drain: %s", f.incoming.Status.Attempt.AdmittedAt.Time.Sub(graceStarted.Truncate(time.Second)))
}

func TestGraceRevalidatesCurrentAckAtConsumption(t *testing.T) {
	f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
	id := f.startGrace(t, 1)
	f.report(t, execution.AttemptID(f.key), 2, 2, 11, id)
	cm, ctl := f.control(t)
	ctl.CheckpointRequest = &execution.CheckpointRequest{ID: "no-longer-current", Deadline: ctl.CheckpointRequest.Deadline}
	raw, err := json.Marshal(ctl)
	must(t, err)
	cm.Data[execution.ControlDataKey] = string(raw)
	must(t, f.live.Update(f.ctx, cm))
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace)
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace) // repair must not turn an already seen report into an ack
	f.report(t, execution.AttemptID(f.key), 3, 2, 11, id)
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace) // neither can a new report repeat an already seen version
	f.report(t, execution.AttemptID(f.key), 4, 3, 12, id)
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
}

type mutateOnControlRead struct {
	client.Client
	key    client.ObjectKey
	count  int
	mutate func()
}

func (r *mutateOnControlRead) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.ConfigMap); ok && key == r.key {
		r.count++
		if r.count == 2 {
			r.mutate()
		}
	}
	return r.Client.Get(ctx, key, obj, opts...)
}

func TestGraceRevalidatesReportChangedBetweenReads(t *testing.T) {
	f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
	id := f.startGrace(t, 1)
	f.report(t, execution.AttemptID(f.key), 2, 2, 11, id)
	// Supersede the report after its consumption read but before the controller
	// corroborates it with the request. The earlier report is evidence of a
	// commit, but must not authorize STOP.
	live := &mutateOnControlRead{Client: f.live,
		key:    client.ObjectKey{Namespace: f.job.Namespace, Name: execution.ControlName(f.key)},
		mutate: func() { f.report(t, execution.AttemptID(f.key), 3, 2, 11, "") }}
	a := execution.NewAttempts(live, f.store, f.job.Namespace, f.attempts.WriterEpoch(), f.pool)
	f.scheduler = controller.NewScheduler(live, f.store, a, f.pool.Capacity, func() time.Time { return f.now })
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace)
	f.report(t, execution.AttemptID(f.key), 4, 3, 12, id)
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
}

func TestGraceExpiry(t *testing.T) {
	for _, tc := range []struct {
		name    string
		expiry  api.GraceExpiry
		version int
		phase   ledger.DecisionPhase
	}{
		{"AbortEvenWithCheckpoint", api.GraceExpiryAbort, 1, ""},
		{"UseLastCommitted", api.GraceExpiryUseLastCommitted, 1, ledger.DecisionStop},
		{"MissingEvidence", api.GraceExpiryUseLastCommitted, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSchedulerFixture(t, 5, tc.expiry, 1000, 1500)
			id := f.startGrace(t, tc.version)
			f.now = f.phase(t, ledger.DecisionGrace).Deadline
			if tc.expiry == api.GraceExpiryAbort {
				f.report(t, execution.AttemptID(f.key), 2, 2, 11, id) // at expiry, not before
			}
			f.reconcile(t)
			f.phase(t, tc.phase)
			if tc.phase == "" && (f.permit(t) != f.pod.UID || !f.hold(t).DrainStartedAt.IsZero()) {
				t.Fatal("an expired decision without sufficient evidence stopped the worker")
			}
		})
	}
}

func TestGraceExpiryRequiresEveryVictim(t *testing.T) {
	f := newSchedulerFixture(t, 5, api.GraceExpiryUseLastCommitted, 500, 1750)
	firstJob, firstKey := f.job, f.key
	second := f.pending(t, "second-victim", f.job.Spec.QueueName, 500, 0)
	f.job, f.key = second, ledger.AttemptKey{JobUID: second.UID, Number: 1}
	secondKey := f.key
	must(t, f.lifecycle.Admit(f.ctx, second))
	pod := f.lifecycleFixture.pod(t, f.native(t), "worker")
	_, err := f.attempts.Ensure(f.ctx, second, secondKey)
	must(t, err)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: f.job.Namespace}}
	f.get(t, node)
	f.bind(t, pod, node)
	f.runningGate(t, pod)
	_, err = f.attempts.Ensure(f.ctx, second, secondKey)
	must(t, err)
	f.get(t, pod)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", ContainerID: "containerd://second",
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
	f.now = time.Now().UTC().Add(time.Second)
	f.report(t, execution.AttemptID(secondKey), 1, 0, 10, "")
	f.job, f.key = firstJob, firstKey
	f.startGrace(t, 1)
	d := f.phase(t, ledger.DecisionGrace)
	if len(d.Victims) != 2 {
		t.Fatalf("1750m needs both 500m holds: %+v", d.Victims)
	}
	f.now = d.Deadline.Add(-50 * time.Millisecond)
	if wake := f.reconcile(t).RequeueAfter; wake != 50*time.Millisecond {
		t.Fatalf("expected a wakeup at grace deadline, got %s", wake)
	}
	f.now = d.Deadline
	f.reconcile(t)
	f.phase(t, "")
	for _, key := range []ledger.AttemptKey{firstKey, secondKey} {
		if h, held := f.snapshot(t).State.Holds[key]; !held || !h.DrainStartedAt.IsZero() {
			t.Fatalf("partial fallback evidence permitted a stop: %+v", h)
		}
	}
	f.hasJob(t, f.incoming, false)
}

func TestGraceImmediateModeRequiresReportedCheckpointAndSkipsRequest(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryUseLastCommitted, 1000, 1500)
	f.report(t, execution.AttemptID(f.key), 1, 0, 10, "")
	f.reconcile(t)
	f.phase(t, "")
	f.report(t, execution.AttemptID(f.key), 2, 1, 11, "")
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace)
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
	_, control := f.control(t)
	if control.CheckpointRequest != nil || control.PermitPodUID != f.pod.UID {
		t.Fatalf("immediate mode must not ask for a new checkpoint or stop before STOP is durable: %+v", control)
	}
	f.reconcile(t)
	if f.permit(t) != "" {
		t.Fatal("STOP failed to revoke the worker permit")
	}
}

func TestRestartReplaysDecision(t *testing.T) {
	f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
	id := f.startGrace(t, 1)
	cm, _ := f.control(t)
	before := f.native(t).UID
	accepted := f.hold(t).Report
	restart := func(leader string) {
		store, err := ledger.NewStore(lifecycleEnv.Config, f.job.Namespace, "ledger", f.ledgerUID(t), "")
		must(t, err)
		s, err := store.BeginEpoch(f.ctx, leader)
		must(t, err)
		f.store = store
		attempts := execution.NewAttempts(f.live, store, f.job.Namespace, s.State.Epoch, f.pool)
		f.scheduler = controller.NewScheduler(f.live, store, attempts, f.pool.Capacity, func() time.Time { return f.now })
	}
	restart("second")
	f.now = f.now.Add(10 * time.Second)
	f.reconcile(t)
	duplicate, ctl := f.control(t)
	if duplicate.ResourceVersion != cm.ResourceVersion || ctl.CheckpointRequest.ID != id || f.native(t).UID != before {
		t.Fatal("restart rewrote the request or recreated an attempt")
	}
	if replayed := f.hold(t).Report; replayed != accepted {
		t.Fatalf("new epoch altered the original telemetry receipt: %+v -> %+v", accepted, replayed)
	}
	f.report(t, execution.AttemptID(f.key), 1, 2, 11, id)
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace)
	f.report(t, execution.AttemptID(f.key), 2, 2, 11, id)
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
	restart("third")
	f.reconcile(t)
	f.hasJob(t, f.incoming, false)
	if f.hold(t).DrainStartedAt.IsZero() || len(f.snapshot(t).State.Holds) != 1 {
		t.Fatal("restart failed to replay STOP without charging or releasing another hold")
	}
	f.confirmDrain(t)
	f.hasJob(t, f.incoming, true)
}

func (f *schedulerFixture) ledgerUID(t *testing.T) types.UID {
	t.Helper()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "ledger"}}
	f.get(t, cm)
	return cm.UID
}

func TestDeletedIncomingAfterStopStillDrains(t *testing.T) {
	f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
	id := f.startGrace(t, 1)
	f.report(t, execution.AttemptID(f.key), 2, 2, 11, id)
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
	must(t, f.live.Delete(f.ctx, f.incoming))
	f.reconcile(t)
	if f.hold(t).DrainStartedAt.IsZero() || f.permit(t) != "" {
		t.Fatal("deleting incoming abandoned its already authorized victim drain")
	}
	f.hasJob(t, f.incoming, false)
	f.confirmDrain(t)
	if _, held := f.snapshot(t).State.Holds[f.key]; held {
		t.Fatal("drained victim still held capacity")
	}
	f.hasJob(t, f.incoming, false)
}

func TestDecisionProtectsIncomingButAllowsSurplus(t *testing.T) {
	for _, phase := range []ledger.DecisionPhase{ledger.DecisionGrace, ledger.DecisionStop} {
		t.Run(string(phase), func(t *testing.T) {
			f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
			id := f.startGrace(t, 1)
			if phase == ledger.DecisionStop {
				f.report(t, execution.AttemptID(f.key), 2, 2, 11, id)
				f.reconcile(t)
				f.phase(t, phase)
			}
			q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "other"}, Spec: api.TrainingQueueSpec{Budget: f.pool.Capacity}}
			must(t, f.live.Create(f.ctx, q))
			large := f.pending(t, "large", q.Name, 750, 1)
			f.reconcile(t)
			f.hasJob(t, large, false)
			small := f.pending(t, "small", q.Name, 500, 2)
			f.reconcile(t)
			f.hasJob(t, small, true)
			must(t, f.live.Delete(f.ctx, f.incoming))
			// A second queue requests the remaining 500m. Neither admission
			// borrows the 1000m still charged to the victim.
			rest := f.pending(t, "remaining", q.Name, 500, 3)
			f.reconcile(t)
			f.hasJob(t, rest, true)
			f.hasJob(t, large, false)
		})
	}
}

func TestRestartRejectsLedgerBindingReplacementAndCorruption(t *testing.T) {
	for _, damage := range []string{"ledger replacement", "ledger data corruption", "binding replacement", "binding replacement with rewritten UID", "binding corruption", "missing binding", "managed pod before binding"} {
		t.Run(damage, func(t *testing.T) {
			f := newLifecycleFixture(t)
			ns := f.job.Namespace
			book := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: ledger.DefaultName}}
			binding := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: ledger.IdentityName}}
			must(t, f.live.Create(f.ctx, book))
			open := func() (*ledger.Store, error) { return ledger.OpenBoundStore(f.ctx, f.live, lifecycleEnv.Config, ns) }
			if damage == "missing binding" {
				_, err := open()
				if !errors.Is(err, ledger.ErrInvalidState) {
					t.Fatalf("missing binding: %v", err)
				}
				return
			}
			if damage == "binding corruption" {
				binding.Data = map[string]string{"ledgerUID": string(book.UID)}
			}
			must(t, f.live.Create(f.ctx, binding))
			if damage == "managed pod before binding" {
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orphan", Labels: map[string]string{ledger.ManagedLabel: "true"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "never-started"}}}}
				must(t, f.live.Create(f.ctx, pod))
			}
			first, err := open()
			if damage == "managed pod before binding" || damage == "binding corruption" {
				if !errors.Is(err, ledger.ErrInvalidState) {
					t.Fatalf("unsafe binding: %v", err)
				}
				f.get(t, binding)
				if binding.Immutable != nil {
					t.Fatal("failed bind mutated the provisioning record")
				}
				return
			}
			must(t, err)
			_, err = first.BeginEpoch(f.ctx, "first")
			must(t, err)
			second, err := open()
			must(t, err)
			s, err := second.BeginEpoch(f.ctx, "second")
			must(t, err)
			if s.State.Epoch.Number != 2 {
				t.Fatalf("restarted ledger at epoch %d", s.State.Epoch.Number)
			}
			f.get(t, book)
			f.get(t, binding)
			switch damage {
			case "ledger replacement":
				must(t, f.live.Delete(f.ctx, book))
				must(t, f.live.Create(f.ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: book.Name}}))
			case "ledger data corruption":
				book.Data["state.json"] = "{}"
				must(t, f.live.Update(f.ctx, book))
			case "binding replacement":
				must(t, f.live.Delete(f.ctx, binding))
				must(t, f.live.Create(f.ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: binding.Name}, Data: binding.Data, Immutable: binding.Immutable}))
			case "binding replacement with rewritten UID":
				must(t, f.live.Delete(f.ctx, binding))
				replacement := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: binding.Name}}
				must(t, f.live.Create(f.ctx, replacement))
				replacement.Data, replacement.Immutable = binding.Data, binding.Immutable
				replacement.Data["bindingUID"] = string(replacement.UID)
				must(t, f.live.Update(f.ctx, replacement))
			}
			third, err := open()
			if err == nil {
				_, err = third.BeginEpoch(f.ctx, "third")
			}
			if !errors.Is(err, ledger.ErrInvalidState) {
				t.Fatalf("%s reauthorized the ledger: %v", damage, err)
			}
		})
	}
}
