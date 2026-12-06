package controller_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/controller"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestOnlyOnePodCanClaimReservation(t *testing.T) {
	f := newLifecycleFixture(t)
	must(t, f.lifecycle.Admit(f.ctx, f.job))
	native := f.native(t)
	first, duplicate := f.pod(t, native, "a"), f.pod(t, native, "b")
	attachEntered, attachRelease := f.park(t, http.MethodPut, "/pods")
	result := make(chan error, 1)
	go func() { _, err := f.attempts.Ensure(f.ctx, f.job, f.key); result <- err }()
	select {
	case <-attachEntered:
	case err := <-result:
		t.Fatalf("did not reach finalizer attachment: %v", err)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	selected := f.hold(t).Pod.UID
	if selected != first.UID && selected != duplicate.UID {
		t.Fatalf("ledger did not select a live owned pod: %q", selected)
	}
	if selected == duplicate.UID {
		first, duplicate = duplicate, first
	}
	gateEntered, gateRelease := f.park(t, http.MethodPut, "/pods")
	close(attachRelease)
	select {
	case <-gateEntered:
	case err := <-result:
		t.Fatalf("did not reach a separate scheduling gate removal: %v", err)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	f.get(t, first)
	if len(first.Finalizers) == 0 || len(first.Spec.SchedulingGates) != 1 {
		t.Fatal("selected pod must have a persisted finalizer before gate removal")
	}
	close(gateRelease)
	must(t, <-result)
	f.get(t, first)
	f.get(t, duplicate)
	if len(first.Spec.SchedulingGates) != 0 || len(first.Finalizers) == 0 || len(duplicate.Spec.SchedulingGates) != 1 || len(duplicate.Finalizers) != 0 || f.permit(t) != "" {
		t.Fatalf("unbound pod or its duplicate was incorrectly authorized: selected=%+v duplicate=%+v", first.ObjectMeta, duplicate.ObjectMeta)
	}
	node := f.node(t)
	f.bind(t, first, node)
	f.runningGate(t, first)
	_, err := f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	hold := f.hold(t)
	if hold.Pod.UID != first.UID || hold.Node.UID != node.UID || hold.PermittedAt.IsZero() || f.permit(t) != first.UID {
		t.Fatalf("permit was not bound to the selected pod and node: %+v", hold)
	}
	f.get(t, duplicate)
	if len(duplicate.Spec.SchedulingGates) != 1 {
		t.Fatal("duplicate lost its gate after the selected pod acquired a permit")
	}
	base := native.Name
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: native.Namespace, Name: base}}
	f.get(t, role)
	want := []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{base + "-ctl"}, Verbs: []string{"get"}},
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{base + "-report"}, Verbs: []string{"get", "update", "patch"}},
	}
	if !reflect.DeepEqual(role.Rules, want) {
		t.Fatalf("attempt credentials have wrong privileges: got %+v, want %+v", role.Rules, want)
	}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: native.Namespace, Name: base}}
	f.get(t, sa)
	if sa.AutomountServiceAccountToken == nil || *sa.AutomountServiceAccountToken || native.Spec.Template.Spec.ServiceAccountName != sa.Name {
		t.Fatal("attempt is not using its isolated, non-automounting ServiceAccount")
	}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: native.Namespace, Name: base}}
	f.get(t, binding)
	if binding.RoleRef != (rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: base}) || !reflect.DeepEqual(binding.Subjects, []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: native.Namespace, Name: base}}) {
		t.Fatalf("credential grant has unexpected subject or role: %+v", binding)
	}
}

func TestMissingPodOnLostNodeIsNotStopProof(t *testing.T) {
	f := newLifecycleFixture(t)
	pod, node := f.permitted(t)
	// Simulate an API terminal phase synthesized after kubelet contact was lost.
	f.get(t, pod)
	pod.Status.Phase, pod.Status.Reason = corev1.PodFailed, "NodeLost"
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "ContainerStatusUnknown", ExitCode: 137}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
	out, err := f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || f.hold(t).Stop.Kind != "" || f.hold(t).DrainStartedAt.IsZero() {
		t.Fatal("a synthetic terminal phase was accepted as kubelet stop proof")
	}
	f.get(t, pod)
	if len(pod.Finalizers) == 0 || f.permit(t) != "" {
		t.Fatal("stop failed to protect the pod or revoke the permit")
	}
	// Simulate loss of the API records despite the controller's finalizer.
	f.forceDisappearance(t, pod)
	must(t, f.live.Delete(f.ctx, node))
	fencedAt := time.Now().UTC().Format(time.RFC3339Nano)
	fence := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "kubeml-fences"}, Data: map[string]string{"fences.json": `{"wrong-node-uid":{"fencedAt":"` + fencedAt + `","evidence":"power removed"}}`}}
	must(t, f.live.Create(f.ctx, fence))
	out, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || f.hold(t).Stop.Kind != "" {
		t.Fatal("pod absence or fence for another Node UID released the hold")
	}
	fence.Data["fences.json"] = `{"` + string(node.UID) + `":{"fencedAt":"` + fencedAt + `","evidence":"power removed"}}`
	must(t, f.live.Update(f.ctx, fence))
	out, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || f.hold(t).Stop.Kind != ledger.StopNodeFenced {
		t.Fatal("expected durable fence proof, but Job must finish foreground deletion before release")
	}
	f.finishForeground(t)
	out, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if !out.Stopped || f.hold(t).RetiredAt.IsZero() {
		t.Fatal("exact node fence plus complete retirement did not allow release")
	}
	must(t, f.lifecycle.RecordRetirement(f.ctx, f.key))
	f.get(t, f.job)
	foundRestore := false
	for _, condition := range f.job.Status.Conditions {
		if condition.Type == "CheckpointRestoreRequired" && condition.Status == metav1.ConditionTrue {
			foundRestore = true
		}
	}
	if !foundRestore || f.job.Status.Attempt == nil || f.job.Status.Attempt.DrainedAt == nil {
		t.Fatalf("potential execution and completed drain were not mirrored before hold release: %+v", f.job.Status)
	}
	snapshot, err := f.store.Load(f.ctx)
	must(t, err)
	delete(snapshot.State.Holds, f.key)
	_, err = f.store.Update(f.ctx, snapshot, snapshot.State)
	must(t, err)
	must(t, f.lifecycle.Admit(f.ctx, f.job))
	next := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: strings.TrimSuffix(f.base(), "-1") + "-2-ctl"}}
	f.get(t, next)
	var ctl struct {
		MustRestore bool `json:"mustRestore"`
	}
	must(t, json.Unmarshal([]byte(next.Data["control.json"]), &ctl))
	if !ctl.MustRestore {
		t.Fatal("fresh attempt can start without restoring after a possibly executing attempt")
	}
}

func TestMissingPodOnLostNodeIsNotStopProofForDrainingDuplicate(t *testing.T) {
	f := newLifecycleFixture(t)
	pod, _ := f.permitted(t)
	duplicate := f.pod(t, f.native(t), "duplicate")
	duplicate.Finalizers = []string{"example.com/cleanup"}
	must(t, f.live.Update(f.ctx, duplicate))
	f.get(t, pod)
	at := metav1.Now()
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", ContainerID: "containerd://worker", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: "containerd://worker", ExitCode: 1, FinishedAt: at}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
	out, err := f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || f.hold(t).Stop.Kind != ledger.StopPodTerminal {
		t.Fatal("worker proof should persist without prematurely retiring owned duplicates")
	}
	f.get(t, duplicate)
	if duplicate.DeletionTimestamp == nil {
		t.Fatal("stop did not drain the owned gated duplicate")
	}
}

func TestBoundPodDoesNotReceivePermitBeforeGateRuns(t *testing.T) {
	f := newLifecycleFixture(t)
	must(t, f.lifecycle.Admit(f.ctx, f.job))
	pod := f.pod(t, f.native(t), "selected")
	_, err := f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	node := f.node(t)
	f.bind(t, pod, node)
	obs, err := f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	if obs.BoundAt.IsZero() || !f.hold(t).PermittedAt.IsZero() || f.permit(t) != "" {
		t.Fatalf("binding must persist startup timing before any init status: %+v", obs)
	}
	f.get(t, pod)
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "permit", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
	obs, err = f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	h := f.hold(t)
	if h.Node.UID != node.UID || h.BoundAt.IsZero() || obs.BoundAt.IsZero() ||
		!h.PermittedAt.IsZero() || f.permit(t) != "" || obs.Reason != execution.ReasonStartupPending {
		t.Fatalf("binding must start its startup clock without authorizing a gate with no runtime ID: hold=%+v observation=%+v", h, obs)
	}
	out, err := f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Proof.Kind != ledger.StopNeverPermitted {
		t.Fatalf("bound but never-permitted Pod does not need an execution fence: %+v", out)
	}
}

func TestWorkerImageFailureDrainsOnlyWithKubeletTeardown(t *testing.T) {
	for _, replacementNode := range []bool{false, true} {
		name := "same node"
		if replacementNode {
			name = "replacement node"
		}
		t.Run(name, func(t *testing.T) {
			f := newLifecycleFixture(t)
			pod, node := f.permitted(t)
			f.get(t, pod)
			gate := &pod.Status.InitContainerStatuses[0]
			gate.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Completed", ContainerID: gate.ContainerID, ExitCode: 0, FinishedAt: metav1.Now()}}
			pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodInitialized, Status: corev1.ConditionTrue}}
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}
			must(t, f.live.Status().Update(f.ctx, pod))
			out, err := f.attempts.Stop(f.ctx, f.key)
			must(t, err)
			if out.Stopped || out.Proof.Kind != "" {
				t.Fatalf("waiting for an image does not itself prove teardown: %+v", out)
			}
			f.get(t, pod)
			pod.Status.Phase = corev1.PodFailed
			pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				Reason: "ContainerStatusUnknown", ExitCode: 137, Message: "The container could not be located when the pod was terminated",
			}}
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "DeletionByPodGC"})
			must(t, f.live.Status().Update(f.ctx, pod))
			out, err = f.attempts.Stop(f.ctx, f.key)
			must(t, err)
			if out.Stopped || out.Proof.Kind != "" {
				t.Fatalf("PodGC-disrupted Pod must not use startup teardown exception: %+v", out)
			}
			pod.Status.Conditions = pod.Status.Conditions[:1]
			must(t, f.live.Status().Update(f.ctx, pod))
			if replacementNode {
				must(t, f.live.Delete(f.ctx, node))
				if replacement := f.node(t); replacement.UID == node.UID {
					t.Fatal("fixture reused Node UID")
				}
			}
			out, err = f.attempts.Stop(f.ctx, f.key)
			must(t, err)
			if replacementNode {
				if out.Stopped || out.Proof.Kind != "" {
					t.Fatalf("startup teardown on a replacement Node UID released the hold: %+v", out)
				}
				return
			}
			if out.Stopped || f.hold(t).Stop.Kind != ledger.StopPodTerminal {
				t.Fatalf("expected durable kubelet teardown proof, not yet retired: %+v", out)
			}
			f.get(t, pod)
			if len(pod.Finalizers) != 0 {
				t.Fatal("durable startup teardown did not clear the Pod finalizer")
			}
			// No kubelet runs in envtest; simulate completion of graceful Pod removal.
			must(t, f.live.Delete(f.ctx, pod, client.GracePeriodSeconds(0)))
			_, err = f.attempts.Stop(f.ctx, f.key)
			must(t, err)
			f.finishForeground(t)
			out, err = f.attempts.Stop(f.ctx, f.key)
			must(t, err)
			if !out.Stopped {
				t.Fatalf("startup failure still held after proven teardown and foreground retirement: %+v", out)
			}
		})
	}
}

func TestInterruptedGateDrainsOnlyWithKubeletTeardown(t *testing.T) {
	f := newLifecycleFixture(t)
	pod, _ := f.permitted(t)
	f.get(t, pod)
	if pod.Status.InitContainerStatuses[0].State.Running == nil || f.hold(t).PermittedAt.IsZero() {
		t.Fatal("fixture needs a durable authorization without successful gate exit")
	}
	gateImage := pod.Spec.InitContainers[0].Image
	out, err := f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || out.Proof.Kind != "" {
		t.Fatalf("a running gate is not stop proof: %+v", out)
	}
	f.get(t, pod)
	pod.Status.Phase = corev1.PodFailed
	gate := &pod.Status.InitContainerStatuses[0]
	gate.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "ContainerStatusUnknown", ExitCode: 137}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "PodInitializing"}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
	out, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || out.Proof.Kind != "" || f.hold(t).Stop.Kind != "" {
		t.Fatalf("generic unknown init status does not attest kubelet teardown: %+v", out)
	}
	pod.Status.InitContainerStatuses[0].State.Terminated.Message = "The container could not be located when the pod was terminated"
	must(t, f.live.Status().Update(f.ctx, pod))
	pod.Spec.InitContainers[0].Image = "other:v1"
	must(t, f.live.Update(f.ctx, pod))
	out, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || out.Proof.Kind != "" {
		t.Fatalf("same-name init not pinned by the Job cannot attest gate teardown: %+v", out)
	}
	pod.Spec.InitContainers[0].Image = gateImage
	must(t, f.live.Update(f.ctx, pod))
	out, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || f.hold(t).Stop.Kind != ledger.StopPodTerminal {
		t.Fatalf("expected durable kubelet gate teardown proof before retirement: %+v", out)
	}
	f.get(t, pod)
	if len(pod.Finalizers) != 0 {
		t.Fatal("verified gate teardown did not clear the selected Pod finalizer")
	}
	// Envtest does not run a kubelet or the foreground garbage collector.
	must(t, f.live.Delete(f.ctx, pod, client.GracePeriodSeconds(0)))
	_, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	f.finishForeground(t)
	out, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if !out.Stopped {
		t.Fatalf("interrupted gate still held after its proven teardown and Job retirement: %+v", out)
	}
}

func TestReportFinalizerCannotBlockForegroundRetirement(t *testing.T) {
	f := newLifecycleFixture(t)
	must(t, f.lifecycle.Admit(f.ctx, f.job))
	native := f.native(t)
	report := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: native.Namespace, Name: native.Name + "-report"}}
	f.get(t, report)
	owner := metav1.GetControllerOfNoCopy(report)
	if owner == nil || owner.UID != native.UID || owner.Name != native.Name || owner.Kind != "Job" || owner.APIVersion != "batch/v1" ||
		owner.BlockOwnerDeletion == nil || *owner.BlockOwnerDeletion {
		t.Fatalf("mutable report must retain exact ownership without blocking Job foreground deletion: %+v", report.OwnerReferences)
	}
	// Model a finalizer set through the worker's report update permission.
	report.Finalizers = []string{"worker.example.com/retain"}
	must(t, f.live.Update(f.ctx, report))
	out, err := f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped {
		t.Fatal("Job still exists")
	}
	// Envtest has no GC controller: mark the retained dependent for deletion
	// and complete owner foreground deletion while that dependent still exists.
	must(t, f.live.Delete(f.ctx, report))
	f.finishForeground(t)
	out, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	f.get(t, report)
	if !out.Stopped || report.DeletionTimestamp.IsZero() || len(report.Finalizers) != 1 {
		t.Fatalf("retained nonblocking report interfered with execution retirement: result=%+v report=%+v", out, report.ObjectMeta)
	}
}

func TestPermitReplayKeepsIdentityAcrossWriterEpoch(t *testing.T) {
	f := newLifecycleFixture(t)
	must(t, f.lifecycle.Admit(f.ctx, f.job))
	pod := f.pod(t, f.native(t), "selected")
	_, err := f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	f.bind(t, pod, f.node(t))
	f.runningGate(t, pod)
	entered, release := f.park(t, http.MethodPut, "/configmaps/"+f.base()+"-ctl")
	old := make(chan error, 1)
	go func() { _, err := f.attempts.Ensure(f.ctx, f.job, f.key); old <- err }()
	select {
	case <-entered:
	case err := <-old:
		t.Fatalf("did not reach original permit publication: %v", err)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	authorized := f.hold(t)
	if authorized.PermittedAt.IsZero() || f.permit(t) != "" {
		t.Fatal("fixture did not pause between durable authorization and publication")
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "ledger"}}
	f.get(t, cm)
	store, err := ledger.NewStore(lifecycleEnv.Config, cm.Namespace, cm.Name, cm.UID, "")
	must(t, err)
	s, err := store.BeginEpoch(f.ctx, "new-writer")
	must(t, err)
	attempts := execution.NewAttempts(f.live, store, f.job.Namespace, s.State.Epoch,
		execution.PoolConfig{GateImage: "controller:v2", NodeSelector: map[string]string{"pool": "dedicated"}})
	f.get(t, pod)
	pod.Status.InitContainerStatuses = nil // The gate is no longer known to be running.
	must(t, f.live.Status().Update(f.ctx, pod))
	_, err = attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	if f.permit(t) != "" {
		t.Fatal("replay published a permit without evidence of a running gate")
	}
	f.runningGate(t, pod)
	_, err = attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	close(release)
	if err := <-old; !apierrors.IsConflict(err) {
		t.Fatalf("delayed original writer should conflict after replay, got %v", err)
	}
	if h := f.hold(t); h != authorized || f.permit(t) != pod.UID {
		t.Fatalf("new epoch changed authorized execution identity or timestamp: %+v -> %+v", authorized, h)
	}
}

func TestCancelDuringAdmissionCannotStartStaleJob(t *testing.T) {
	for _, method := range []string{http.MethodPut, http.MethodPost} {
		t.Run(method, func(t *testing.T) {
			f := newLifecycleFixture(t)
			entered, release := f.park(t, method, "/jobs")
			result := make(chan error, 1)
			submitted := f.job.DeepCopy()
			go func() { result <- f.lifecycle.Admit(f.ctx, submitted) }()
			select {
			case <-entered:
			case err := <-result:
				t.Fatalf("admission did not reach the Job request: %v", err)
			case <-f.ctx.Done():
				t.Fatal(f.ctx.Err())
			}
			f.get(t, f.job)
			f.job.Spec.DesiredState = api.DesiredStateCancel
			must(t, f.live.Update(f.ctx, f.job))
			out, err := f.attempts.Stop(f.ctx, f.key)
			must(t, err)
			if method == http.MethodPut {
				if out.Stopped {
					t.Fatal("Job retired before foreground deletion")
				}
				f.finishForeground(t)
				out, err = f.attempts.Stop(f.ctx, f.key)
				must(t, err)
			}
			if !out.Stopped || f.hold(t).Stop.Kind != ledger.StopNeverPermitted {
				t.Fatal("never-permitted attempt did not clear after cleanup")
			}
			must(t, f.lifecycle.RecordRetirement(f.ctx, f.key))
			snapshot, err := f.store.Load(f.ctx)
			must(t, err)
			previous := snapshot.State.Holds[f.key]
			delete(snapshot.State.Holds, f.key)
			_, err = f.store.Update(f.ctx, snapshot, snapshot.State)
			must(t, err)
			var replacementUID types.UID
			if method == http.MethodPut {
				replacement := execution.BuildJob(f.job, previous, execution.PoolConfig{GateImage: "controller:v1", NodeSelector: map[string]string{"pool": "dedicated"}})
				must(t, f.live.Create(f.ctx, replacement))
				replacementUID = replacement.UID
				if replacementUID == previous.NativeJob.UID {
					t.Fatal("replacement unexpectedly reused retired Job UID")
				}
			}
			close(release)
			admitErr := <-result
			native := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: f.base()}}
			err = f.live.Get(f.ctx, client.ObjectKeyFromObject(native), native)
			if method == http.MethodPost {
				must(t, err)
				if native.Spec.Suspend == nil || !*native.Spec.Suspend || len(native.Spec.Template.Spec.SchedulingGates) != 1 {
					t.Fatal("late-created orphan can execute")
				}
				must(t, f.attempts.SweepOrphans(f.ctx))
				f.finishForeground(t)
			} else {
				must(t, err)
				if !apierrors.IsConflict(admitErr) || native.UID != replacementUID || native.Spec.Suspend == nil || !*native.Spec.Suspend {
					t.Fatalf("stale unsuspend was not fenced from replacement Job: update=%v Job UID=%v suspend=%v", admitErr, native.UID, native.Spec.Suspend)
				}
			}
			snapshot, err = f.store.Load(f.ctx)
			must(t, err)
			if len(snapshot.State.Holds) != 0 {
				t.Fatalf("stale admission created a second hold: %+v", snapshot.State.Holds)
			}
		})
	}
}

func TestCancelDuringAdmissionFencesDelayedPermitWrite(t *testing.T) {
	f := newLifecycleFixture(t)
	must(t, f.lifecycle.Admit(f.ctx, f.job))
	pod := f.pod(t, f.native(t), "selected")
	_, err := f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	f.bind(t, pod, f.node(t))
	f.runningGate(t, pod)
	entered, release := f.park(t, http.MethodPut, "/configmaps/"+f.base()+"-ctl")
	result := make(chan error, 1)
	go func() { _, err := f.attempts.Ensure(f.ctx, f.job, f.key); result <- err }()
	select {
	case <-entered:
	case err := <-result:
		t.Fatalf("did not reach permit publication: %v", err)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	if f.hold(t).PermittedAt.IsZero() || f.permit(t) != "" {
		t.Fatal("the durable permit must precede publishing to the pod")
	}
	out, err := f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || f.hold(t).Stop.Kind != "" {
		t.Fatal("a durably authorized pod requires stop proof even before an observed control write")
	}
	close(release)
	if err := <-result; !apierrors.IsConflict(err) {
		t.Fatalf("stale permit PUT after drain intent must conflict, got %v", err)
	}
	if again, err := f.attempts.Ensure(f.ctx, f.job, f.key); !errors.Is(err, execution.ErrUnauthorized) {
		t.Fatalf("draining attempt was not rejected: observation=%+v, err=%v", again, err)
	}
	f.forceDisappearance(t, pod)
	out, err = f.attempts.Stop(f.ctx, f.key)
	must(t, err)
	if out.Stopped || f.permit(t) != "" || f.hold(t).Stop.Kind != "" {
		t.Fatal("absent pod or conflicting permit PUT was incorrectly accepted as stop proof")
	}
}

var lifecycleEnv *envtest.Environment

func TestMain(m *testing.M) {
	code := m.Run()
	if lifecycleEnv != nil {
		if err := lifecycleEnv.Stop(); err != nil {
			println(err.Error())
			code = 1
		}
	}
	os.Exit(code)
}

type lifecycleFixture struct {
	ctx       context.Context
	live      client.Client
	store     *ledger.Store
	attempts  *execution.Attempts
	lifecycle *controller.Lifecycle
	job       *api.TrainingJob
	key       ledger.AttemptKey
	pause     atomic.Pointer[requestPause]
}

type requestPause struct {
	method, path     string
	entered, release chan struct{}
}

type lifecycleTransport func(*http.Request) (*http.Response, error)

func (f lifecycleTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func newLifecycleFixture(t *testing.T) *lifecycleFixture {
	t.Helper()
	if lifecycleEnv == nil {
		lifecycleEnv = &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd/bases"}, ErrorIfCRDPathMissing: true}
		_, err := lifecycleEnv.Start()
		must(t, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	scheme := runtime.NewScheme()
	must(t, corev1.AddToScheme(scheme))
	must(t, batchv1.AddToScheme(scheme))
	must(t, rbacv1.AddToScheme(scheme))
	must(t, api.AddToScheme(scheme))
	cfg := lifecycleEnv.Config
	live, err := client.New(cfg, client.Options{Scheme: scheme})
	must(t, err)
	f := &lifecycleFixture{ctx: ctx, live: live}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "attempt-"}}
	must(t, live.Create(ctx, ns))
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "ledger"}}
	must(t, live.Create(ctx, cm))
	f.store, err = ledger.NewStore(cfg, ns.Name, cm.Name, cm.UID, cm.ResourceVersion)
	must(t, err)
	epoch, err := f.store.BeginEpoch(ctx, "test")
	must(t, err)
	cap := api.Resources{CPUMilli: 2000, MemoryBytes: 1073741824}
	queue := &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "queue"}, Spec: api.TrainingQueueSpec{Budget: cap}}
	must(t, live.Create(ctx, queue))
	f.job = &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "training"}, Spec: api.TrainingJobSpec{QueueName: queue.Name, Image: "trainer:v1", Command: []string{"train"}, Resources: api.Resources{CPUMilli: 500, MemoryBytes: 1048576}, Checkpoint: api.CheckpointSpec{Size: resource.MustParse("1Gi")}}}
	must(t, live.Create(ctx, f.job))
	f.key = ledger.AttemptKey{JobUID: f.job.UID, Number: 1}
	wrapped := *cfg
	wrapped.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return lifecycleTransport(func(req *http.Request) (*http.Response, error) {
			if p := f.pause.Load(); p != nil && req.Method == p.method && (strings.HasSuffix(req.URL.Path, p.path) || strings.Contains(req.URL.Path, p.path+"/")) && f.pause.CompareAndSwap(p, nil) {
				close(p.entered)
				select {
				case <-p.release:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			return rt.RoundTrip(req)
		})
	})
	writer, err := client.New(&wrapped, client.Options{Scheme: scheme})
	must(t, err)
	pool := execution.PoolConfig{Capacity: cap, GateImage: "controller:v1", NodeSelector: map[string]string{"pool": "dedicated"}}
	f.attempts = execution.NewAttempts(writer, f.store, ns.Name, epoch.State.Epoch, pool)
	f.lifecycle = controller.NewLifecycle(writer, f.store, f.attempts, cap)
	return f
}

func (f *lifecycleFixture) park(t *testing.T, method, path string) (<-chan struct{}, chan struct{}) {
	t.Helper()
	p := &requestPause{method: method, path: path, entered: make(chan struct{}), release: make(chan struct{})}
	if !f.pause.CompareAndSwap(nil, p) {
		t.Fatal("request already parked")
	}
	return p.entered, p.release
}

func (f *lifecycleFixture) base() string {
	return "km-" + strings.ReplaceAll(string(f.job.UID), "-", "") + "-1"
}

func (f *lifecycleFixture) get(t *testing.T, obj client.Object) {
	t.Helper()
	must(t, f.live.Get(f.ctx, client.ObjectKeyFromObject(obj), obj))
}

func (f *lifecycleFixture) native(t *testing.T) *batchv1.Job {
	t.Helper()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: f.base()}}
	f.get(t, job)
	return job
}

func (f *lifecycleFixture) pod(t *testing.T, job *batchv1.Job, suffix string) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: job.Namespace, Name: job.Name + "-" + suffix, Labels: job.Spec.Template.Labels,
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))}}, Spec: *job.Spec.Template.Spec.DeepCopy()}
	must(t, f.live.Create(f.ctx, pod))
	return pod
}

func (f *lifecycleFixture) node(t *testing.T) *corev1.Node {
	t.Helper()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: f.job.Namespace, Labels: map[string]string{"pool": "dedicated"}}}
	must(t, f.live.Create(f.ctx, node))
	return node
}

func (f *lifecycleFixture) bind(t *testing.T, pod *corev1.Pod, node *corev1.Node) {
	t.Helper()
	binding := &corev1.Binding{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace, UID: pod.UID}, Target: corev1.ObjectReference{Kind: "Node", Name: node.Name, UID: node.UID}}
	must(t, f.live.SubResource("binding").Create(f.ctx, pod, binding))
}

func (f *lifecycleFixture) runningGate(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	f.get(t, pod)
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "permit", ContainerID: "containerd://gate",
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
	must(t, f.live.Status().Update(f.ctx, pod))
}

func (f *lifecycleFixture) hold(t *testing.T) ledger.Hold {
	t.Helper()
	snapshot, err := f.store.Load(f.ctx)
	must(t, err)
	h, ok := snapshot.State.Holds[f.key]
	if !ok {
		t.Fatal("attempt has no live hold")
	}
	return h
}

func (f *lifecycleFixture) permit(t *testing.T) types.UID {
	t.Helper()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: f.base() + "-ctl"}}
	f.get(t, cm)
	var control struct {
		Permit types.UID `json:"permitPodUid"`
	}
	must(t, json.Unmarshal([]byte(cm.Data["control.json"]), &control))
	return control.Permit
}

func (f *lifecycleFixture) permitted(t *testing.T) (*corev1.Pod, *corev1.Node) {
	t.Helper()
	must(t, f.lifecycle.Admit(f.ctx, f.job))
	pod := f.pod(t, f.native(t), "only")
	_, err := f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	f.get(t, pod)
	node := f.node(t)
	f.bind(t, pod, node)
	f.runningGate(t, pod)
	_, err = f.attempts.Ensure(f.ctx, f.job, f.key)
	must(t, err)
	if f.permit(t) != pod.UID {
		t.Fatal("fixture pod did not get a permit")
	}
	return pod, node
}

func (f *lifecycleFixture) forceDisappearance(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	f.get(t, pod)
	pod.Finalizers = nil
	err := f.live.Update(f.ctx, pod)
	if !apierrors.IsNotFound(err) {
		must(t, err)
	}
	err = f.live.Delete(f.ctx, pod, client.GracePeriodSeconds(0))
	if !apierrors.IsNotFound(err) {
		must(t, err)
	}
}

func (f *lifecycleFixture) finishForeground(t *testing.T) {
	t.Helper()
	job := f.native(t)
	if job.DeletionTimestamp == nil || !reflect.DeepEqual(job.Finalizers, []string{metav1.FinalizerDeleteDependents}) {
		t.Fatalf("not a foreground Job deletion: %+v", job.ObjectMeta)
	}
	// envtest has no garbage-collection controller.
	job.Finalizers = nil
	err := f.live.Update(f.ctx, job)
	if !apierrors.IsNotFound(err) {
		must(t, err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
