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
	ctrl "sigs.k8s.io/controller-runtime"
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
	for _, mutation := range []string{"report-revision", "deadline", "resume", "deadline-during-parent-read"} {
		t.Run(mutation, func(t *testing.T) {
			f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
			must(t, f.live.Delete(f.ctx, f.incoming))
			f.desired(t, api.DesiredStateSuspend)
			f.reconcile(t)
			_, ctl := f.control(t)
			request := ctl.CheckpointRequest
			f.report(t, execution.AttemptID(f.key), 1, 1, 10, request.ID)
			hook := &haltAckRead{Client: f.live, after: 1, beforeList: true}
			hook.mutate = func() {
				switch mutation {
				case "resume":
					f.desired(t, api.DesiredStateRun)
				case "deadline":
					f.now = request.Deadline
				case "deadline-during-parent-read":
					hook.key, hook.after = client.ObjectKeyFromObject(f.job), 1
					hook.mutate = func() { f.now = request.Deadline }
				default:
					f.report(t, execution.AttemptID(f.key), 2, 1, 10, "")
				}
			}
			f.useClient(hook)
			f.reconcile(t)
			if !f.hold(t).DrainStartedAt.IsZero() {
				t.Fatalf("%s changed at the live acknowledgement boundary but stop was authorized", mutation)
			}
			if f.permit(t) != f.pod.UID {
				t.Fatalf("%s changed at the live acknowledgement boundary but the worker lost its permit", mutation)
			}
			f.reconcile(t)
			switch mutation {
			case "resume":
				f.expectPhase(t, api.PhaseRunning, "WorkerStarted")
				_, ctl := f.control(t)
				if ctl.CheckpointRequest != nil || ctl.PermitPodUID != f.pod.UID {
					t.Fatalf("new Run intent did not revoke only the abandoned checkpoint request: %+v", ctl)
				}
			case "deadline", "deadline-during-parent-read":
				f.expectPhase(t, api.PhaseRunning, "")
				if !meta.IsStatusConditionTrue(f.job.Status.Conditions, api.ConditionSuspendBlocked) {
					t.Fatal("deadline crossed during live proof check but suspension was not blocked")
				}
			default:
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

func TestCancelAndDeleteDuringAutomaticStop(t *testing.T) {
	for _, deleting := range []bool{false, true} {
		t.Run(fmt.Sprintf("delete=%t", deleting), func(t *testing.T) {
			f := newSchedulerFixture(t, 0, api.GraceExpiryAbort, 1000, 1500)
			f.report(t, execution.AttemptID(f.key), 1, 1, 10, "")
			f.reconcile(t)
			f.reconcile(t)
			decision := f.phase(t, ledger.DecisionStop)
			pvc := f.protectCheckpointPVC(t)
			if deleting {
				f.get(t, f.job)
				must(t, f.live.Delete(f.ctx, f.job))
			} else {
				f.desired(t, api.DesiredStateCancel)
			}

			f.reconcile(t)
			f.expectUnconfirmedDrain(t, pvc, "DrainUnconfirmed")
			fence := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.FenceConfigMap},
				Data: map[string]string{execution.FenceDataKey: "{not valid}"}}
			must(t, f.live.Create(f.ctx, fence))
			if _, err := f.scheduler.Reconcile(f.ctx, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: f.job.Namespace}}); err == nil {
				t.Fatal("malformed fence error was swallowed")
			}
			f.expectUnconfirmedDrain(t, pvc, "NativeCleanupError")
			if f.phase(t, ledger.DecisionStop).ID != decision.ID {
				t.Fatal("Cancel/delete superseded the automatic STOP")
			}
			f.hasJob(t, f.incoming, false)
			f.restart(t, "cancel-during-automatic-stop")
			verified := false
			f.useClient(retirementStatusClient{Client: f.live, verify: func(j *api.TrainingJob) {
				if j.UID != f.job.UID || j.Status.Attempt == nil || j.Status.Attempt.OutcomeReason != "Preempted" || verified {
					return
				}
				verified = true
				if j.Status.Attempt.DrainedAt == nil || meta.IsStatusConditionTrue(j.Status.Conditions, "DrainPending") || f.hold(t).RetiredAt.IsZero() {
					t.Fatalf("automatic outcome was not persisted with proof before release: %+v", j.Status)
				}
			}})
			f.confirmDrain(t)
			if !verified {
				t.Fatal("did not observe automatic retirement")
			}
			f.expectPhase(t, api.PhaseCancelled, "Cancelled")
			f.hasJob(t, f.incoming, true)
			f.get(t, pvc)
			if pvc.DeletionTimestamp.IsZero() == deleting {
				t.Fatalf("unexpected PVC cleanup for deleting=%t: %+v", deleting, pvc.ObjectMeta)
			}
		})
	}
}

func TestCancelAndDeleteTakeoverAfterIndependentStop(t *testing.T) {
	for _, outcome := range []api.Phase{api.PhaseSuspended, api.PhaseQueued} {
		for _, intent := range []string{"Cancel", "Delete", "DeleteRetain"} {
			t.Run(fmt.Sprintf("%s/%s", outcome, intent), func(t *testing.T) {
				f := recoveryFixture(t, 1, 1)
				if intent == "DeleteRetain" {
					job := &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: "retained"}, Spec: f.job.Spec}
					job.Spec.Checkpoint.PVCOnDelete = api.PVCRetain
					must(t, f.live.Delete(f.ctx, f.job))
					must(t, f.live.Create(f.ctx, job))
					f.job, f.key.JobUID = job, job.UID
				}
				pod, node := f.permitted(t)
				f.pod = pod
				f.get(t, pod)
				pod.Status.Phase = corev1.PodRunning
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "worker", ContainerID: "containerd://worker",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
				must(t, f.live.Status().Update(f.ctx, pod))
				f.now = time.Now().UTC().Add(time.Second)
				f.reconcile(t)
				pvc := f.protectCheckpointPVC(t)
				if outcome == api.PhaseSuspended {
					f.desired(t, api.DesiredStateSuspend)
					f.reconcile(t)
					_, ctl := f.control(t)
					f.report(t, execution.AttemptID(f.key), 1, 1, 10, ctl.CheckpointRequest.ID)
				} else {
					// Node loss proposes a crash retry, but a missing node
					// cannot prove an already permitted worker stopped.
					must(t, f.live.Delete(f.ctx, node))
				}
				f.reconcile(t)
				if h := f.hold(t); h.Outcome.Phase != outcome || h.DrainStartedAt.IsZero() || h.Stop.Kind != "" {
					t.Fatalf("fixture did not stage independent %s without proof: %+v", outcome, h)
				}
				if intent == "Cancel" {
					f.desired(t, api.DesiredStateCancel)
				} else {
					f.get(t, f.job)
					must(t, f.live.Delete(f.ctx, f.job))
				}
				f.restart(t, "cancel-independently-draining")
				f.reconcile(t)
				f.expectUnconfirmedDrain(t, pvc, "DrainUnconfirmed")
				verified := false
				f.useClient(retirementStatusClient{Client: f.live, verify: func(j *api.TrainingJob) {
					if j.UID != f.job.UID || j.Status.Phase != api.PhaseCancelled || verified {
						return
					}
					verified = true
					a, r := j.Status.Attempt, j.Status.Retry
					spentRetry := r != nil && (r.CrashRetries != 0 || r.PlacementRetries != 0 || r.NotBefore != nil)
					if a == nil || a.Number != f.key.Number || a.DrainedAt == nil || a.OutcomeReason != "Cancelled" ||
						spentRetry || !meta.IsStatusConditionTrue(j.Status.Conditions, execution.RestoreRequiredCondition) || f.hold(t).RetiredAt.IsZero() {
						t.Fatalf("new intent lost proof or restore requirement, or spent a retry: %+v", j.Status)
					}
				}})
				f.confirmDrain(t)
				f.now = f.now.Add(time.Minute)
				f.reconcile(t)
				if !verified || len(f.snapshot(t).State.Holds) != 0 {
					t.Fatal("takeover did not finish cancel or started a replacement attempt")
				}
				f.get(t, pvc)
				switch intent {
				case "Cancel":
					f.expectPhase(t, api.PhaseCancelled, "Cancelled")
					if !pvc.DeletionTimestamp.IsZero() {
						t.Fatal("Cancel alone touched the checkpoint claim")
					}
				case "Delete":
					f.expectPhase(t, api.PhaseCancelled, "Cancelled")
					if pvc.DeletionTimestamp.IsZero() || len(f.job.Finalizers) == 0 {
						t.Fatal("Delete did not keep its finalizer through PVC cleanup")
					}
					pvc.Finalizers = nil // envtest has no PVC protection controller
					must(t, client.IgnoreNotFound(f.live.Update(f.ctx, pvc)))
					f.reconcile(t)
				case "DeleteRetain":
					if !pvc.DeletionTimestamp.IsZero() {
						t.Fatal("Delete touched a retained checkpoint claim")
					}
				}
				if intent != "Cancel" {
					if err := f.live.Get(f.ctx, client.ObjectKeyFromObject(f.job), f.job); !apierrors.IsNotFound(err) {
						t.Fatalf("deleting parent still present after cleanup: %v", err)
					}
				}
			})
		}
	}
}

func (f *schedulerFixture) protectCheckpointPVC(t *testing.T) *corev1.PersistentVolumeClaim {
	t.Helper()
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: f.job.Namespace, Name: execution.CheckpointClaimName(f.job.UID)}}
	f.get(t, claim)
	claim.Finalizers = append(claim.Finalizers, "example.com/claim-cleanup")
	must(t, f.live.Update(f.ctx, claim))
	return claim
}

func (f *schedulerFixture) expectUnconfirmedDrain(t *testing.T, pvc *corev1.PersistentVolumeClaim, wantReason string) {
	t.Helper()
	f.get(t, f.job)
	f.get(t, pvc)
	cond := meta.FindStatusCondition(f.job.Status.Conditions, "DrainPending")
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != wantReason || cond.ObservedGeneration != f.job.Generation {
		t.Fatalf("want current DrainPending=%s, got %+v", wantReason, f.job.Status)
	}
	if h := f.hold(t); h.Stop.Kind != "" || !h.RetiredAt.IsZero() || !pvc.DeletionTimestamp.IsZero() ||
		len(f.job.Finalizers) == 0 || f.job.Status.Phase == api.PhaseCancelled || f.job.Status.Attempt == nil || f.job.Status.Attempt.DrainedAt != nil {
		t.Fatalf("hold, finalizer and claim must survive without proof: %+v / %+v", h, f.job.Status)
	}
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
