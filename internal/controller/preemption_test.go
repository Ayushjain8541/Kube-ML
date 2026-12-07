package controller_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/controller"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (f *schedulerFixture) addWorker(t *testing.T, name string, cpu int64) *api.TrainingJob {
	t.Helper()
	j := f.pending(t, name, f.job.Spec.QueueName, cpu, 0)
	key := ledger.AttemptKey{JobUID: j.UID, Number: 1}
	must(t, f.lifecycle.Admit(f.ctx, j))
	job, saved := f.job, f.key
	f.job, f.key = j, key
	pod := f.lifecycleFixture.pod(t, f.native(t), "worker")
	f.job, f.key = job, saved
	_, err := f.attempts.Ensure(f.ctx, j, key)
	must(t, err)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: f.job.Namespace}}
	f.get(t, node)
	f.bind(t, pod, node)
	f.runningGate(t, pod)
	_, err = f.attempts.Ensure(f.ctx, j, key)
	must(t, err)
	f.get(t, pod)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", ContainerID: "containerd://second",
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
	f.now = time.Now().UTC().Add(time.Second)
	return j
}

func (f *schedulerFixture) reportBy(t *testing.T, key ledger.AttemptKey, seq, version, step int, ack string) {
	t.Helper()
	old := f.key
	f.key = key
	f.report(t, execution.AttemptID(key), seq, version, step, ack)
	f.key = old
}

// haltAckRead puts the mutation before the actual API call, without replacing
// any API response. The test covers the original per-victim path and the
// single-list path, so it does not become green by removing the trigger.
type haltAckRead struct {
	client.Client
	key        client.ObjectKey
	after      int
	mutate     func()
	beforeList bool
}

func (r *haltAckRead) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if key == r.key && r.after > 0 {
		r.after--
		if r.after == 0 {
			r.mutate()
		}
	}
	return r.Client.Get(ctx, key, obj, opts...)
}

func (r *haltAckRead) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.ConfigMapList); ok && r.beforeList && r.after > 0 {
		r.after = 0
		r.mutate()
	}
	return r.Client.List(ctx, list, opts...)
}

func TestGraceCorroboratesAllVictimsInOneSnapshot(t *testing.T) {
	for _, hook := range []string{"second-victim-check", "second-parent-check"} {
		t.Run(hook, func(t *testing.T) {
			f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 500, 1750)
			second := f.addWorker(t, "second-victim", 500)
			f.reportBy(t, ledger.AttemptKey{JobUID: second.UID, Number: 1}, 1, 1, 10, "")
			id := f.startGrace(t, 1)
			d := f.phase(t, ledger.DecisionGrace)
			if len(d.Victims) != 2 {
				t.Fatalf("fixture needs both victims: %+v", d.Victims)
			}
			firstKey, secondKey := d.Victims[0].Key, d.Victims[1].Key
			f.reportBy(t, firstKey, 2, 2, 11, id)
			f.reportBy(t, secondKey, 2, 2, 11, id)
			// The issuer loses victim one's acknowledgement while the scheduler
			// is checking victim two. In the sequential implementation victim
			// one has already corroborated both report and control at this point.
			live := &haltAckRead{Client: f.live,
				key: client.ObjectKey{Namespace: f.job.Namespace, Name: execution.ControlName(secondKey)}, after: 2, beforeList: true,
				mutate: func() { f.reportBy(t, firstKey, 3, 2, 11, "") }}
			if hook == "second-parent-check" {
				live.key.Name, live.after, live.beforeList = d.Victims[1].JobName, 1, false
			}
			f.useClient(live)
			f.reconcile(t)
			f.phase(t, ledger.DecisionGrace)
			f.reportBy(t, firstKey, 4, 3, 12, id)
			f.reconcile(t)
			f.phase(t, ledger.DecisionStop)
		})
	}
}

func (f *schedulerFixture) useClient(live client.Client) {
	a := execution.NewAttempts(live, f.store, f.job.Namespace, f.attempts.WriterEpoch(), f.pool)
	f.scheduler = controller.NewScheduler(live, f.store, a, f.pool.Capacity, func() time.Time { return f.now })
}

func TestGraceInvalidatedVictimRetractsPublishedRequest(t *testing.T) {
	for _, change := range []string{"suspend", "queue-deleted"} {
		t.Run(change, func(t *testing.T) {
			f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
			id := f.startGrace(t, 1)
			if change == "suspend" {
				f.get(t, f.job)
				f.job.Spec.DesiredState = api.DesiredStateSuspend
				must(t, f.live.Update(f.ctx, f.job))
			} else {
				q := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: f.job.Spec.QueueName}}
				f.get(t, q)
				must(t, f.live.Delete(f.ctx, q))
			}
			f.reconcile(t)
			f.phase(t, "")
			_, ctl := f.control(t)
			if ctl.PermitPodUID != f.pod.UID || !f.hold(t).DrainStartedAt.IsZero() {
				t.Fatalf("invalidating %s touched the permit or authorized a drain: %+v", change, ctl)
			}
			if change == "suspend" && (ctl.CheckpointRequest == nil || ctl.CheckpointRequest.ID == id) ||
				change == "queue-deleted" && ctl.CheckpointRequest != nil {
				t.Fatalf("invalidating %s did not retract automatic request %s: %+v", change, id, ctl)
			}
		})
	}
}

func (f *schedulerFixture) restart(t *testing.T, leader string) {
	t.Helper()
	store, err := ledger.NewStore(lifecycleEnv.Config, f.job.Namespace, "ledger", f.ledgerUID(t), "")
	must(t, err)
	s, err := store.BeginEpoch(f.ctx, leader)
	must(t, err)
	f.store = store
	f.attempts = execution.NewAttempts(f.live, store, f.job.Namespace, s.State.Epoch, f.pool)
	f.useClient(f.live)
}

func TestRestartRetractsOnlyStaleAutomaticRequest(t *testing.T) {
	for _, oldRequest := range []string{"automatic", "manual"} {
		t.Run(oldRequest, func(t *testing.T) {
			f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 500, 1750)
			id := f.startGrace(t, 1)
			previous := f.phase(t, ledger.DecisionGrace)
			oldCM, oldControl := f.control(t)
			if oldRequest == "manual" {
				oldControl.CheckpointRequest.ID = "manual-suspend"
				writeTestControl(t, f, oldCM, oldControl)
			}
			second := f.addWorker(t, "other-victim", 500)
			secondKey := ledger.AttemptKey{JobUID: second.UID, Number: 1}
			f.reportBy(t, secondKey, 1, 0, 10, "")
			must(t, f.live.Delete(f.ctx, f.incoming))
			f.incoming = f.pending(t, "replacement-incoming", f.job.Spec.QueueName, 1500, 100)
			snap := f.snapshot(t)
			snap.State.Decision = nil // crashed after durable abort, before retracting the published request
			snap, err := f.store.Update(f.ctx, snap, snap.State)
			must(t, err)
			next := *previous
			next.ID = "auto-c1d7d1b0-d397-4581-9fa1-01c25a4e741b"
			next.Incoming = ledger.AttemptIdentity{Key: ledger.AttemptKey{JobUID: f.incoming.UID, Number: 1}, JobName: f.incoming.Name}
			next.Victims = []ledger.AttemptIdentity{{Key: secondKey, JobName: second.Name}}
			next.Baselines = []int64{0}
			snap.State.Decision = &next
			_, err = f.store.Update(f.ctx, snap, snap.State)
			must(t, err)
			key := f.key
			f.key = secondKey
			newCM, newControl := f.control(t)
			newControl.CheckpointRequest = &execution.CheckpointRequest{ID: next.ID, Deadline: next.Deadline}
			writeTestControl(t, f, newCM, newControl)
			f.key = key
			f.restart(t, "takeover")
			must(t, f.attempts.RemoveStaleAutomaticRequest(f.ctx, f.key))
			_, afterAutomatic := f.control(t)
			if oldRequest == "manual" && (afterAutomatic.CheckpointRequest == nil || afterAutomatic.CheckpointRequest.ID != "manual-suspend") {
				t.Fatalf("automatic helper changed a manual request: %+v", afterAutomatic.CheckpointRequest)
			}
			f.reconcile(t)
			_, got := f.control(t)
			if got.CheckpointRequest != nil {
				t.Fatalf("takeover left abandoned request %s (%s) published: %+v", id, oldRequest, got.CheckpointRequest)
			}
			f.key = secondKey
			keptCM, kept := f.control(t)
			if kept.CheckpointRequest == nil || kept.CheckpointRequest.ID != next.ID || keptCM.ResourceVersion != newCM.ResourceVersion {
				t.Fatalf("takeover rewrote the exact active request: %+v", kept.CheckpointRequest)
			}
		})
	}
}

func writeTestControl(t *testing.T, f *schedulerFixture, cm *corev1.ConfigMap, ctl execution.Control) {
	t.Helper()
	raw, err := json.Marshal(ctl)
	must(t, err)
	cm.Data[execution.ControlDataKey] = string(raw)
	must(t, f.live.Update(f.ctx, cm))
}

// Observe the real API status write at the point before its caller can release
// the ledger hold. No status result is fabricated.
type retirementStatusClient struct {
	client.Client
	verify func(*api.TrainingJob)
}
type retirementStatusWriter struct {
	client.SubResourceWriter
	verify func(*api.TrainingJob)
}

func (r retirementStatusClient) Status() client.SubResourceWriter {
	return retirementStatusWriter{SubResourceWriter: r.Client.Status(), verify: r.verify}
}
func (r retirementStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if err := r.SubResourceWriter.Update(ctx, obj, opts...); err != nil {
		return err
	}
	if j, ok := obj.(*api.TrainingJob); ok {
		r.verify(j)
	}
	return nil
}

func TestGracePersistsAdmittedFalseBeforeRelease(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
	f.report(t, execution.AttemptID(f.key), 1, 1, 10, "")
	f.reconcile(t)
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
	f.reconcile(t)
	verified := false
	f.useClient(retirementStatusClient{Client: f.live, verify: func(job *api.TrainingJob) {
		if verified || job.UID != f.job.UID || job.Status.Phase != api.PhaseQueued {
			return
		}
		verified = true
		admitted := meta.FindStatusCondition(job.Status.Conditions, api.ConditionAdmitted)
		queued := meta.FindStatusCondition(job.Status.Conditions, api.ConditionQueued)
		if admitted == nil || admitted.Status != metav1.ConditionFalse || admitted.ObservedGeneration != job.Generation ||
			queued == nil || queued.Status != metav1.ConditionTrue || job.Status.QueueReason != "Preempted" {
			t.Fatalf("retirement did not persist paired admission and queue status: admitted=%+v, queued=%+v, reason=%q", admitted, queued, job.Status.QueueReason)
		}
		if h := f.hold(t); h.RetiredAt.IsZero() || job.Status.Attempt.DrainedAt == nil || job.Status.CooldownUntil == nil {
			t.Fatalf("outcome was not observed between proof and release: %+v", job.Status)
		}
	}})
	f.confirmDrain(t)
	if !verified {
		t.Fatal("did not observe the victim's queued outcome")
	}
	f.hasJob(t, f.incoming, true)
}

func TestGraceWithoutReportCannotUseUnreportedCommit(t *testing.T) {
	f := newSchedulerFixture(t, 5, api.GraceExpiryUseLastCommitted, 1000, 1500)
	f.startGrace(t, 0)
	// A commit may exist on the PVC but the worker can die before updating
	// this ConfigMap. Only the restore SDK may discover it from the filesystem;
	// the scheduler still sees the earlier capability-only report.
	receipt := f.hold(t).Report
	f.useClient(&haltAckRead{Client: f.live, after: 1, beforeList: true, mutate: func() {
		t.Fatal("listed acknowledgements without an accepted receipt")
	}})
	f.reconcile(t)
	f.phase(t, ledger.DecisionGrace)
	f.now = f.phase(t, ledger.DecisionGrace).Deadline
	f.reconcile(t)
	f.phase(t, "")
	f.get(t, f.job)
	if f.hold(t).Report != receipt || receipt.Checkpoint.Sequence != 0 || f.job.Status.LatestCheckpoint != nil || f.permit(t) != f.pod.UID {
		t.Fatal("the scheduler inferred durability or stopped without a reported commit")
	}
	f.hasJob(t, f.incoming, false)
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
	ctl.CheckpointRequest = &execution.CheckpointRequest{ID: "auto-no-longer-current", Deadline: ctl.CheckpointRequest.Deadline}
	writeTestControl(t, f, cm, ctl)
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

func TestGraceRevalidatesReportChangedBetweenReads(t *testing.T) {
	f := newSchedulerFixture(t, 30, api.GraceExpiryAbort, 1000, 1500)
	id := f.startGrace(t, 1)
	f.report(t, execution.AttemptID(f.key), 2, 2, 11, id)
	// Write the same report bytes at a different resourceVersion immediately
	// before the final list. A duplicate cannot inherit the accepted receipt.
	live := &haltAckRead{Client: f.live, after: 1, beforeList: true, mutate: func() {
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.ReportName(f.key)}}
		f.get(t, cm)
		cm.Annotations = map[string]string{"snapshot-test": "changed"}
		must(t, f.live.Update(f.ctx, cm))
	}}
	f.useClient(live)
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
	firstKey := f.key
	second := f.addWorker(t, "second-victim", 500)
	secondKey := ledger.AttemptKey{JobUID: second.UID, Number: 1}
	f.reportBy(t, secondKey, 1, 0, 10, "")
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
	f.restart(t, "second")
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
	f.restart(t, "third")
	f.reconcile(t)
	f.hasJob(t, f.incoming, false)
	if f.hold(t).DrainStartedAt.IsZero() || len(f.snapshot(t).State.Holds) != 1 {
		t.Fatal("restart failed to replay STOP without charging or releasing another hold")
	}
	f.confirmDrain(t)
	f.hasJob(t, f.incoming, true)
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
