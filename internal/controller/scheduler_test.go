package controller_test

import (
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

func (f *schedulerFixture) ledgerUID(t *testing.T) types.UID {
	t.Helper()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "ledger"}}
	f.get(t, cm)
	return cm.UID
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

func TestGraceDeletedQueueProjectsMissingQueue(t *testing.T) {
	f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
	f.startGrace(t, 1)
	q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: f.job.Spec.QueueName}}
	f.get(t, q)
	must(t, f.live.Delete(f.ctx, q))
	f.reconcile(t)
	f.phase(t, "")
	f.get(t, f.incoming)
	if f.incoming.Status.Phase != api.PhaseQueued || f.incoming.Status.QueueReason != "MissingQueue" ||
		f.incoming.Status.ObservedGeneration != f.incoming.Generation {
		t.Fatalf("queue deletion left stale grace status: %+v", f.incoming.Status)
	}
	f.hasJob(t, f.incoming, false)
}

func TestDecisionWaitingReasonBelongsToEachJob(t *testing.T) {
	f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
	queue := func(name string, cpu int64) string {
		q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: name}, Spec: api.TrainingQueueSpec{Budget: f.pool.Capacity}}
		q.Spec.Budget.CPUMilli = cpu
		must(t, f.live.Create(f.ctx, q))
		return q.Name
	}
	queueBlocked := f.pending(t, "queue-limited", queue("tight", 400), 500, 2)
	poolBlocked := f.pending(t, "pool-limited", queue("roomy", 2000), 1200, 1)
	f.reconcile(t)
	for _, tc := range []struct {
		job    *api.TrainingJob
		reason string
	}{{queueBlocked, "QueueBudget"}, {poolBlocked, "PoolContention"}} {
		f.get(t, tc.job)
		if tc.job.Status.QueueReason != tc.reason || tc.job.Status.ObservedGeneration != tc.job.Generation {
			t.Errorf("%s reason = %q, want %q", tc.job.Name, tc.job.Status.QueueReason, tc.reason)
		}
		f.hasJob(t, tc.job, false)
	}
}
