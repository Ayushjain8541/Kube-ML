package controller_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (f *schedulerFixture) desired(t *testing.T, state api.DesiredState) {
	t.Helper()
	f.get(t, f.job)
	f.job.Spec.DesiredState = state
	must(t, f.live.Update(f.ctx, f.job))
}

func TestManualSuspendNeedsCheckpoint(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
	must(t, f.live.Delete(f.ctx, f.incoming))
	f.reconcile(t)
	f.desired(t, api.DesiredStateSuspend)
	f.reconcile(t)
	_, ctl := f.control(t)
	if ctl.CheckpointRequest == nil || !strings.HasPrefix(ctl.CheckpointRequest.ID, "manual-") || !ctl.CheckpointRequest.Deadline.Equal(f.now.Add(30*time.Second)) {
		t.Fatalf("manual suspend did not publish the bounded default request: %+v", ctl)
	}
	old := ctl.CheckpointRequest
	f.restart(t, "manual-request")
	f.reconcile(t)
	cm, ctl := f.control(t)
	if ctl.CheckpointRequest == nil || ctl.CheckpointRequest.ID != old.ID || !ctl.CheckpointRequest.Deadline.Equal(old.Deadline) {
		t.Fatalf("takeover replaced the live request: %+v", ctl)
	}
	f.now = old.Deadline
	f.reconcile(t)
	f.expectPhase(t, api.PhaseRunning, "")
	if !meta.IsStatusConditionTrue(f.job.Status.Conditions, api.ConditionSuspendBlocked) {
		t.Fatalf("expired suspend not blocked: %+v", f.job.Status)
	}
	cleared, ctl := f.control(t)
	if ctl.CheckpointRequest != nil || cleared.ResourceVersion == cm.ResourceVersion || ctl.PermitPodUID != f.pod.UID {
		t.Fatalf("expires the request, not the permit: %+v", ctl)
	}
	f.reconcile(t)
	f.restart(t, "manual-blocked")
	f.reconcile(t)
	unchanged, _ := f.control(t)
	if unchanged.ResourceVersion != cleared.ResourceVersion {
		t.Fatal("blocked suspend spun or rewrote control after restart")
	}
	// Late ack for the expired request can advance the telemetry watermark,
	// but is only a trigger to start a fresh handshake, never proof to stop.
	f.report(t, execution.AttemptID(f.key), 1, 1, 10, old.ID)
	f.reconcile(t)
	_, ctl = f.control(t)
	if ctl.CheckpointRequest == nil || ctl.CheckpointRequest.ID == old.ID || !f.hold(t).DrainStartedAt.IsZero() {
		t.Fatalf("stale acknowledgement stopped or failed to rearm: %+v", ctl)
	}
	id := ctl.CheckpointRequest.ID
	f.report(t, execution.AttemptID(f.key), 2, 1, 10, id)
	f.reconcile(t)
	if !f.hold(t).DrainStartedAt.IsZero() {
		t.Fatal("acknowledgement without a checkpoint newer than the request baseline authorized stop")
	}
	f.report(t, execution.AttemptID(f.key), 3, 2, 11, id)
	f.reconcile(t)
	if f.hold(t).DrainStartedAt.IsZero() {
		t.Fatal("corroborated fresh manual ack did not authorize stop")
	}
	f.confirmDrain(t)
	f.expectPhase(t, api.PhaseSuspended, "Suspended")
	f.now = f.now.Add(time.Hour)
	f.reconcile(t)
	if len(f.snapshot(t).State.Holds) != 0 {
		t.Fatal("suspended attempt was automatically readmitted")
	}
	f.desired(t, api.DesiredStateRun)
	f.reconcile(t)
	f.key.Number++
	_, ctl = f.control(t)
	if !ctl.MustRestore || ctl.CheckpointRequest != nil {
		t.Fatalf("resume must use a fresh restoring attempt: %+v", ctl)
	}
}

func TestManualSuspendRearmsOnNewGeneration(t *testing.T) {
	f := newSchedulerFixture(t, 5, api.GraceExpiryAbort, 1000, 1500)
	id := f.startGrace(t, 1)
	f.desired(t, api.DesiredStateSuspend)
	f.reconcile(t)
	f.phase(t, "")
	_, ctl := f.control(t)
	if ctl.CheckpointRequest == nil || ctl.CheckpointRequest.ID == id || !strings.HasPrefix(ctl.CheckpointRequest.ID, "manual-") {
		t.Fatalf("manual suspend didn't invalidate the automatic GRACE: %+v", ctl)
	}
	old := ctl.CheckpointRequest
	f.now = old.Deadline
	f.reconcile(t)
	f.desired(t, api.DesiredStateRun)
	f.desired(t, api.DesiredStateSuspend)
	f.reconcile(t)
	_, ctl = f.control(t)
	if ctl.CheckpointRequest == nil || ctl.CheckpointRequest.ID == old.ID {
		t.Fatalf("new suspend generation did not rearm: %+v", ctl)
	}
}

func TestManualSuspendUnpermittedStillDrains(t *testing.T) {
	f := recoveryFixture(t, 0, 0)
	f.reconcile(t)
	pod := f.selectedPending(t, false)
	f.desired(t, api.DesiredStateSuspend)
	f.reconcile(t)
	f.get(t, pod)
	if pod.DeletionTimestamp.IsZero() || f.hold(t).Stop.Kind != ledger.StopNeverPermitted {
		t.Fatal("never-permitted suspend did not still drain the native Pod")
	}
	f.forceDisappearance(t, pod)
	f.reconcile(t)
	f.finishNative(t)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseSuspended, "Suspended")
	f.desired(t, api.DesiredStateRun)
	f.reconcile(t)
	f.key.Number++
	_, ctl := f.control(t)
	if ctl.MustRestore {
		t.Fatal("never-permitted attempt incorrectly required a checkpoint")
	}
}

func TestManualSuspendChecksLiveAcknowledgementAndClock(t *testing.T) {
	for _, mutation := range []string{"report-revision", "deadline"} {
		t.Run(mutation, func(t *testing.T) {
			f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
			must(t, f.live.Delete(f.ctx, f.incoming))
			f.desired(t, api.DesiredStateSuspend)
			f.reconcile(t)
			_, ctl := f.control(t)
			request := ctl.CheckpointRequest
			f.report(t, execution.AttemptID(f.key), 1, 1, 10, request.ID)
			hook := &haltAckRead{Client: f.live, after: 1, beforeList: true, mutate: func() {
				if mutation == "deadline" {
					f.now = request.Deadline
				} else {
					f.report(t, execution.AttemptID(f.key), 2, 1, 10, "")
				}
			}}
			f.useClient(hook)
			f.reconcile(t)
			if !f.hold(t).DrainStartedAt.IsZero() {
				t.Fatalf("%s changed at the live acknowledgement boundary but stop was authorized", mutation)
			}
			f.reconcile(t)
			if mutation == "deadline" {
				f.expectPhase(t, api.PhaseRunning, "")
				if !meta.IsStatusConditionTrue(f.job.Status.Conditions, api.ConditionSuspendBlocked) {
					t.Fatal("deadline crossed during live proof check but suspension was not blocked")
				}
			} else {
				f.report(t, execution.AttemptID(f.key), 3, 2, 11, request.ID)
				f.reconcile(t)
				if f.hold(t).DrainStartedAt.IsZero() {
					t.Fatal("fresh, corroborated replacement acknowledgement did not authorize stop")
				}
			}
		})
	}
}

func TestManualSuspendFreezesQueuedAging(t *testing.T) {
	f := recoveryFixture(t, 0, 0)
	f.now = f.job.CreationTimestamp.Time.Add(2 * time.Second)
	f.desired(t, api.DesiredStateSuspend)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseSuspended, "Suspended")
	f.now = f.now.Add(time.Hour)
	f.restart(t, "queued-suspend")
	f.reconcile(t)
	f.desired(t, api.DesiredStateRun)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseAdmitted, "Reserved")
	if f.job.Status.QueuedMillis != 2000 || f.job.Status.Attempt.Number != 1 {
		t.Fatalf("the hour suspended aged or reserved a queued job: %+v", f.job.Status)
	}
}

func TestManualSuspendAtSubmissionDoesNotAccrueQueuedAging(t *testing.T) {
	f := recoveryFixture(t, 0, 0)
	job := &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "paused-at-submission"}, Spec: f.job.Spec}
	job.Spec.DesiredState = api.DesiredStateSuspend
	must(t, f.live.Delete(f.ctx, f.job))
	must(t, f.live.Create(f.ctx, job))
	f.job, f.key.JobUID = job, job.UID
	f.now = job.CreationTimestamp.Time.Add(time.Hour)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseSuspended, "Suspended")
	f.desired(t, api.DesiredStateRun)
	f.reconcile(t)
	f.expectPhase(t, api.PhaseAdmitted, "Reserved")
	if f.job.Status.QueuedMillis != 0 {
		t.Fatalf("a job submitted suspended accrued queue aging: %+v", f.job.Status)
	}
}

func TestManualSuspendAfterCommittedAutomaticStop(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
	f.report(t, execution.AttemptID(f.key), 1, 1, 10, "")
	f.reconcile(t)
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
	f.desired(t, api.DesiredStateSuspend)
	f.reconcile(t)
	f.phase(t, ledger.DecisionStop)
	_, ctl := f.control(t)
	if ctl.CheckpointRequest != nil || ctl.PermitPodUID != "" {
		t.Fatalf("a manual request replaced the already authorized automatic stop: %+v", ctl)
	}
	f.confirmDrain(t)
	f.expectPhase(t, api.PhaseSuspended, "Suspended")
	if f.job.Status.Attempt.OutcomeReason != "Preempted" {
		t.Fatalf("manual suspend did not preserve the exact automatic outcome: %+v", f.job.Status.Attempt)
	}
	f.hasJob(t, f.incoming, true)
}

func TestCancelAndDeleteDrain(t *testing.T) {
	for _, retention := range []string{api.PVCDelete, api.PVCRetain, "wrong-owner"} {
		for _, cancel := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cancel=%t", retention, cancel), func(t *testing.T) {
				f := recoveryFixture(t, 0, 0)
				if retention == api.PVCRetain {
					job := &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "retain"}, Spec: f.job.Spec}
					job.Spec.Checkpoint.PVCOnDelete = api.PVCRetain
					must(t, f.live.Delete(f.ctx, f.job))
					must(t, f.live.Create(f.ctx, job))
					f.job, f.key.JobUID = job, job.UID
				}
				f.pod, _ = f.permitted(t)
				f.get(t, f.pod)
				f.pod.Status.Phase = corev1.PodRunning
				f.pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", ContainerID: "containerd://worker", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
				must(t, f.live.Status().Update(f.ctx, f.pod))
				f.reconcile(t)
				pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.CheckpointClaimName(f.job.UID)}}
				f.get(t, pvc)
				if retention == "wrong-owner" {
					pvc.OwnerReferences = nil
					must(t, f.live.Update(f.ctx, pvc))
				} else if retention == api.PVCDelete {
					pvc.Finalizers = append(pvc.Finalizers, "example.com/claim-cleanup")
					must(t, f.live.Update(f.ctx, pvc))
				}
				if cancel {
					f.desired(t, api.DesiredStateCancel)
				} else {
					must(t, f.live.Delete(f.ctx, f.job))
				}
				f.reconcile(t)
				f.get(t, f.job)
				f.get(t, f.pod)
				f.get(t, pvc)
				if f.pod.DeletionTimestamp.IsZero() || !pvc.DeletionTimestamp.IsZero() || len(f.job.Finalizers) == 0 || f.hold(t).Stop.Kind != "" {
					t.Fatal("terminating Pod must retain capacity, the parent finalizer, and the claim")
				}
				f.restart(t, "terminating")
				f.confirmDrain(t)
				if cancel {
					f.expectPhase(t, api.PhaseCancelled, "Cancelled")
					f.get(t, pvc)
					if !pvc.DeletionTimestamp.IsZero() {
						t.Fatal("Cancel alone deleted the claim")
					}
					must(t, f.live.Delete(f.ctx, f.job))
					f.restart(t, "cancelled-delete")
				}
				f.reconcile(t)
				err := f.live.Get(f.ctx, client.ObjectKeyFromObject(pvc), pvc)
				if retention == api.PVCDelete {
					must(t, err)
					f.get(t, f.job)
					pending := meta.FindStatusCondition(f.job.Status.Conditions, "DrainPending")
					if pvc.DeletionTimestamp.IsZero() || len(f.job.Finalizers) == 0 || pending == nil || pending.Reason != "CheckpointCleanupPending" || len(f.snapshot(t).State.Holds) != 0 {
						t.Fatalf("PVC cleanup did not preserve only the parent finalizer and report the stall: job=%+v pvc=%+v", f.job.Status, pvc.ObjectMeta)
					}
					// envtest has no PVC protection controller.
					pvc.Finalizers = nil
					must(t, client.IgnoreNotFound(f.live.Update(f.ctx, pvc)))
					if err := f.live.Get(f.ctx, client.ObjectKeyFromObject(pvc), pvc); !apierrors.IsNotFound(err) {
						t.Fatalf("owned PVC was not deleted: %v", err)
					}
				} else {
					must(t, err)
					if !pvc.DeletionTimestamp.IsZero() {
						t.Fatal("retained or foreign PVC was deleted")
					}
				}
				f.reconcile(t)
				if err := f.live.Get(f.ctx, client.ObjectKeyFromObject(f.job), f.job); !apierrors.IsNotFound(err) {
					t.Fatalf("parent finalizer was not removed after safe cleanup: %v", err)
				}
			})
		}
	}
}

func TestCancelAndDeleteDoesNotDeleteReplacementPVC(t *testing.T) {
	f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
	must(t, f.live.Delete(f.ctx, f.incoming))
	f.desired(t, api.DesiredStateCancel)
	f.reconcile(t)
	f.confirmDrain(t)
	f.expectPhase(t, api.PhaseCancelled, "Cancelled")
	must(t, f.live.Delete(f.ctx, f.job))
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.CheckpointClaimName(f.job.UID)}}
	f.get(t, claim)
	replacement := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Namespace: claim.Namespace, Name: claim.Name, Labels: claim.Labels,
	}, Spec: claim.Spec}
	f.useClient(&beforePVCDelete{Client: f.live, swap: func() {
		claim.Finalizers = nil // envtest lacks the PVC protection controller
		must(t, f.live.Update(f.ctx, claim))
		must(t, f.live.Delete(f.ctx, claim))
		must(t, f.live.Create(f.ctx, replacement))
	}})
	f.reconcile(t)
	f.reconcile(t)
	f.get(t, replacement)
	if replacement.UID == claim.UID || !replacement.DeletionTimestamp.IsZero() {
		t.Fatalf("cleanup was not bound to the original claim identity: %+v", replacement.ObjectMeta)
	}
	if err := f.live.Get(f.ctx, client.ObjectKeyFromObject(f.job), f.job); !apierrors.IsNotFound(err) {
		t.Fatalf("foreign replacement blocked safe parent deletion: %v", err)
	}
}

type beforePVCDelete struct {
	client.Client
	swap func()
}

func (c *beforePVCDelete) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*corev1.PersistentVolumeClaim); ok && c.swap != nil {
		swap := c.swap
		c.swap = nil
		swap()
	}
	return c.Client.Delete(ctx, obj, opts...)
}
