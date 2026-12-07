package execution

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	strictjson "sigs.k8s.io/json"
)

const (
	FenceConfigMap = "kubeml-fences"
	FenceDataKey   = "fences.json"

	ReasonJobMissing         = "JobMissing"
	ReasonPodMissing         = "PodMissing"
	ReasonPending            = "Pending"
	ReasonUnschedulable      = "Unschedulable"
	ReasonStartupPending     = "StartupPending"
	ReasonNodeLost           = "NodeLost"
	ReasonWorkerRunning      = "WorkerRunning"
	ReasonWorkerSucceeded    = "WorkerSucceeded"
	ReasonWorkerExited       = "WorkerExited"
	ReasonRestoreFailed      = "RestoreFailed"
	ReasonCheckpointFailed   = "CheckpointWriteFailed"
	ReasonStartupFailed      = "StartupFailed"
	ReasonAttemptTerminating = "AttemptTerminating"
)

type Observation struct {
	Job, Pod, Node        ledger.ObjectIdentity
	ReservedAt, BoundAt   time.Time
	PermittedAt           time.Time
	StartedAt, FinishedAt time.Time
	WorkerExitCode        *int32
	PodPhase              corev1.PodPhase
	Reason                string
}

type StopResult struct {
	Stopped bool
	Proof   ledger.StopProof
}

// Stop records intent before effectful API requests. A true result attests
// both proof and retirement are durable; the caller can then mirror its retry
// or terminal outcome and release the hold in a separate ledger CAS.
func (a *Attempts) Stop(ctx context.Context, key ledger.AttemptKey) (StopResult, error) {
	s, h, err := a.lookup(ctx, key)
	if err != nil {
		return StopResult{}, err
	}
	if !h.RetiredAt.IsZero() {
		return StopResult{Stopped: true, Proof: h.Stop}, nil
	}
	if h.DrainStartedAt.IsZero() {
		h.DrainStartedAt = h.Stop.At // Previously recorded proof already establishes intent.
		if h.DrainStartedAt.IsZero() {
			h.DrainStartedAt = atLeast(maxTime(h.ReservedAt, h.BoundAt, h.PermittedAt))
		}
		s, err = a.save(ctx, s, h)
		if err != nil {
			return StopResult{}, err
		}
	}
	job, err := a.nativeJob(ctx, h)
	if err != nil {
		return StopResult{}, err
	}
	if job != nil && h.NativeJob.UID == "" {
		// A creator may have completed just before the durable drain intent.
		// Such a Job has not passed the reservation gate and must be suspended.
		if !ptr.Deref(job.Spec.Suspend, false) {
			return StopResult{}, ErrUnauthorized
		}
		if h.Stop.Kind == ledger.StopNeverPermitted {
			// A verified never-permitted attempt cannot adopt a late UID
			// after proof. Sweep the suspended Job separately after release.
			job = nil
		} else {
			h.NativeJob = identity(job)
			if _, err := a.save(ctx, s, h); err != nil {
				return StopResult{}, err
			}
		}
	}
	if job != nil && job.DeletionTimestamp.IsZero() && (!ptr.Deref(job.Spec.Suspend, false) || job.Annotations[drainMarker] == "") {
		if _, err := a.authorizeDrain(ctx, h); err != nil {
			return StopResult{}, err
		}
		// Mark even an already suspended Job to fence stale unsuspend requests.
		job.Spec.Suspend = ptr.To(true)
		markDraining(job)
		if err := a.live.Update(ctx, job); err != nil {
			return StopResult{}, err
		}
	}
	if err := a.revoke(ctx, h); err != nil {
		return StopResult{}, err
	}
	pods, err := a.ownedPods(ctx, h)
	if err != nil {
		return StopResult{}, err
	}
	if h.Stop.Kind == "" {
		kind, err := a.stopProof(ctx, h, job, pods)
		if err != nil {
			return StopResult{}, err
		}
		if kind != "" {
			snapshot, err := a.authorizeDrain(ctx, h)
			if err != nil {
				return StopResult{}, err
			}
			h.Stop = ledger.StopProof{Kind: kind, At: atLeast(h.DrainStartedAt)}
			if h.NativeJob.UID == "" {
				// No Job UID could have been authorized. Record the stop and
				// retirement together; a delayed POST can only make a
				// suspended orphan, not a child of a recorded Job UID.
				h.RetiredAt = h.Stop.At
				if _, err := a.save(ctx, snapshot, h); err != nil {
					return StopResult{}, err
				}
				return StopResult{Stopped: true, Proof: h.Stop}, nil
			}
			if _, err := a.save(ctx, snapshot, h); err != nil {
				return StopResult{}, err
			}
		}
	}
	for _, pod := range pods {
		if err := a.drainPod(ctx, h, pod); err != nil {
			return StopResult{}, err
		}
	}
	result := StopResult{Proof: h.Stop}
	if h.Stop.Kind == "" {
		return result, nil
	}
	pods, err = a.ownedPods(ctx, h)
	if err != nil || len(pods) != 0 {
		return result, err
	}
	// Foreground retirement keeps the Job visible until Kubernetes has
	// removed its blocking dependents. The worker-writable report is nonblocking.
	if job != nil {
		if job.DeletionTimestamp.IsZero() {
			if _, err := a.authorizeDrain(ctx, h); err != nil {
				return result, err
			}
			if err := a.delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil {
				return result, err
			}
		}
		return result, nil
	}
	snapshot, err := a.authorizeDrain(ctx, h)
	if err != nil {
		return result, err
	}
	h.RetiredAt = atLeast(h.Stop.At)
	if _, err := a.save(ctx, snapshot, h); err != nil {
		return result, err
	}
	result.Stopped = true
	return result, nil
}

// SweepOrphans foreground-deletes only unused, still-gated late Job creates.
// A held attempt or a Job with any evidence of execution is left untouched.
func (a *Attempts) SweepOrphans(ctx context.Context) error {
	var jobs batchv1.JobList
	if err := a.live.List(ctx, &jobs, client.InNamespace(a.namespace), client.MatchingLabels{ledger.ManagedLabel: "true"}); err != nil {
		return err
	}
	for i := range jobs.Items {
		job := &jobs.Items[i]
		owner := metav1.GetControllerOfNoCopy(job)
		number, err := strconv.ParseInt(job.Labels[AttemptLabel], 10, 64)
		if owner == nil || err != nil || number < 1 || !job.DeletionTimestamp.IsZero() ||
			!ptr.Deref(job.Spec.Suspend, false) || job.Annotations[drainMarker] != "" ||
			job.Status.StartTime != nil || job.Status.Active != 0 || job.Status.Succeeded != 0 || job.Status.Failed != 0 ||
			!slices.ContainsFunc(job.Spec.Template.Spec.SchedulingGates, func(g corev1.PodSchedulingGate) bool { return g.Name == schedulingGate }) {
			continue
		}
		key := ledger.AttemptKey{JobUID: types.UID(job.Labels[JobUIDLabel]), Number: number}
		candidate := ledger.Hold{Key: key, JobName: owner.Name, NativeJob: identity(job)}
		if job.Name != AttemptName(key) || !ownsJob(job, candidate) {
			continue
		}
		snapshot, err := a.snapshot(ctx)
		if err != nil {
			return err
		}
		if recognizesJob(snapshot.State.Holds, key, job.UID) {
			continue
		}
		var parent api.TrainingJob
		found, err := a.get(ctx, a.key(candidate.JobName), &parent)
		if err != nil {
			return err
		}
		// Reserve may only select numbers greater than the durable attempt
		// counter of a live TrainingJob with this UID. Uncertain objects
		// are left suspended; deleting them is not needed for admission.
		if found && parent.UID == key.JobUID && (parent.Status.Attempt == nil || parent.Status.Attempt.Number < number) {
			continue
		}
		pods, err := a.ownedPods(ctx, candidate)
		if err != nil {
			return err
		}
		if len(pods) != 0 {
			continue
		}
		snapshot, err = a.snapshot(ctx)
		if err != nil {
			return err
		}
		if !recognizesJob(snapshot.State.Holds, key, job.UID) {
			if err := a.delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil {
				return err
			}
		}
	}
	return nil
}

func recognizesJob(holds map[ledger.AttemptKey]ledger.Hold, key ledger.AttemptKey, uid types.UID) bool {
	if _, held := holds[key]; held {
		return true
	}
	for _, hold := range holds {
		if hold.NativeJob.UID == uid {
			return true
		}
	}
	return false
}

func (a *Attempts) authorizeDrain(ctx context.Context, expected ledger.Hold) (ledger.Snapshot, error) {
	s, h, err := a.lookup(ctx, expected.Key)
	if err != nil {
		return s, err
	}
	if h != expected {
		return s, ledger.ErrConflict
	}
	if h.DrainStartedAt.IsZero() {
		return s, ErrUnauthorized
	}
	return s, nil
}

func (a *Attempts) revoke(ctx context.Context, h ledger.Hold) error {
	if h.NativeJob.UID == "" {
		return nil
	}
	cm, err := a.control(ctx, h)
	if err != nil || cm == nil {
		return err
	}
	ctl, err := readControl(cm, h.Key)
	if err != nil {
		return err
	}
	if cm.Annotations[drainMarker] != "" && ctl.PermitPodUID == "" && ctl.CheckpointRequest == nil {
		return nil
	}
	if _, err := a.authorizeDrain(ctx, h); err != nil {
		return err
	}
	markDraining(cm)
	ctl.PermitPodUID, ctl.CheckpointRequest = "", nil
	return a.writeCheckpointControl(ctx, cm, ctl)
}

func (a *Attempts) ownedPods(ctx context.Context, h ledger.Hold) ([]*corev1.Pod, error) {
	if h.NativeJob.UID == "" {
		return nil, nil
	}
	// Labels are not proof of absence: even an owned Pod whose labels were
	// changed must be included in the final live cleanup check.
	var list corev1.PodList
	if err := a.live.List(ctx, &list, client.InNamespace(a.namespace)); err != nil {
		return nil, err
	}
	var owned []*corev1.Pod
	for i := range list.Items {
		pod := &list.Items[i]
		for _, owner := range pod.OwnerReferences {
			if owner.UID == h.NativeJob.UID {
				if !ownedBy(pod, h.NativeJob, batchv1.SchemeGroupVersion.String(), "Job") {
					return nil, fmt.Errorf("%w: pod %s has inconsistent references to Job %s", ErrUnauthorized, pod.Name, h.NativeJob.Name)
				}
				owned = append(owned, pod)
				break
			}
		}
	}
	return owned, nil
}

func (a *Attempts) drainPod(ctx context.Context, h ledger.Hold, pod *corev1.Pod) error {
	if pod.DeletionTimestamp.IsZero() {
		if _, err := a.authorizeDrain(ctx, h); err != nil {
			return err
		}
		if err := a.delete(ctx, pod); err != nil {
			return err
		}
	}
	if !slices.Contains(pod.Finalizers, podFinalizer) || (pod.UID == h.Pod.UID && h.Stop.Kind == "") {
		return nil
	}
	var fresh corev1.Pod
	found, err := a.get(ctx, client.ObjectKeyFromObject(pod), &fresh)
	if err != nil || !found || fresh.UID != pod.UID {
		return err
	}
	if !ownedBy(&fresh, h.NativeJob, batchv1.SchemeGroupVersion.String(), "Job") {
		return ErrUnauthorized
	}
	if !slices.Contains(fresh.Finalizers, podFinalizer) {
		return nil
	}
	if _, err := a.authorizeDrain(ctx, h); err != nil {
		return err
	}
	fresh.Finalizers = slices.DeleteFunc(fresh.Finalizers, func(name string) bool { return name == podFinalizer })
	return a.live.Update(ctx, &fresh)
}

func (a *Attempts) delete(ctx context.Context, obj client.Object, options ...client.DeleteOption) error {
	uid, rv := obj.GetUID(), obj.GetResourceVersion()
	options = append(options, client.Preconditions{UID: &uid, ResourceVersion: &rv})
	err := a.live.Delete(ctx, obj, options...)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (a *Attempts) stopProof(ctx context.Context, h ledger.Hold, job *batchv1.Job, pods []*corev1.Pod) (ledger.StopKind, error) {
	if h.PermittedAt.IsZero() {
		return ledger.StopNeverPermitted, nil
	}
	for _, pod := range pods {
		if identity(pod) == h.Pod && pod.Spec.NodeName == h.Node.Name {
			if termination(pod.Status.ContainerStatuses, workerName) != nil {
				return ledger.StopPodTerminal, nil
			}
			// With restartPolicy Never, a real failed init container prevents
			// the worker from starting even when a permit may have been sent.
			if init := termination(pod.Status.InitContainerStatuses, gateName); pod.Status.Phase == corev1.PodFailed && init != nil && init.ExitCode != 0 {
				return ledger.StopPodTerminal, nil
			}
			if hasStartupTeardown(pod, job) {
				var node corev1.Node
				found, err := a.get(ctx, client.ObjectKey{Name: h.Node.Name}, &node)
				if err != nil {
					return "", err
				}
				if found && node.UID == h.Node.UID && !nodeUnavailable(&node) {
					return ledger.StopPodTerminal, nil
				}
			}
		}
	}
	var cm corev1.ConfigMap
	found, err := a.get(ctx, a.key(FenceConfigMap), &cm)
	if err != nil || !found || !cm.DeletionTimestamp.IsZero() || cm.Data[FenceDataKey] == "" {
		return "", err
	}
	// Only infrastructure operators may acknowledge confirmed isolation (not
	// API removal or heartbeat loss). See the chart's operator fence format.
	var fences map[string]struct {
		FencedAt time.Time `json:"fencedAt"`
		Evidence string    `json:"evidence"`
	}
	if issues, err := strictjson.UnmarshalStrict([]byte(cm.Data[FenceDataKey]), &fences); err != nil || len(issues) != 0 {
		return "", fmt.Errorf("invalid fence data in %s/%s: %v %v", cm.Name, FenceDataKey, err, issues)
	}
	f, exists := fences[string(h.Node.UID)]
	if exists && !f.FencedAt.Before(h.PermittedAt) && !f.FencedAt.After(time.Now()) && strings.TrimSpace(f.Evidence) != "" {
		return ledger.StopNodeFenced, nil
	}
	return "", nil
}

// Kubernetes v1.34's kubelet SyncTerminatedPod calls status.Manager.TerminatePod
// only after runtime teardown and volume unmount. TerminatePod substitutes its
// marker for missing termination states of started init containers and of
// workers in initialized Pods.
func hasStartupTeardown(pod *corev1.Pod, job *batchv1.Job) bool {
	if pod.DeletionTimestamp.IsZero() || !terminalPhase(pod.Status.Phase) || podNodeLost(pod) {
		return false
	}
	if hasKubeletTeardownMarker(pod.Status.InitContainerStatuses, gateName) && hasJobPinnedGate(pod, job) {
		return true
	}
	gate := termination(pod.Status.InitContainerStatuses, gateName)
	return gate != nil && gate.ExitCode == 0 && slices.ContainsFunc(pod.Spec.InitContainers, isPermitGate) &&
		hasKubeletTeardownMarker(pod.Status.ContainerStatuses, workerName)
}

func hasKubeletTeardownMarker(statuses []corev1.ContainerStatus, name string) bool {
	return slices.ContainsFunc(statuses, func(s corev1.ContainerStatus) bool {
		t := s.State.Terminated
		return s.Name == name && t != nil && t.Reason == "ContainerStatusUnknown" && t.ExitCode == 137 &&
			t.Message == "The container could not be located when the pod was terminated" &&
			t.ContainerID == "" && t.StartedAt.IsZero() && t.FinishedAt.IsZero() && t.Signal == 0
	})
}

func podNodeLost(pod *corev1.Pod) bool {
	return pod.Status.Reason == "NodeLost" || pod.Status.Reason == "NodeShutdown" ||
		slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue && c.Reason == "DeletionByPodGC"
		})
}

// Requiring a runtime ID and finish time excludes synthetic terminal/unknown
// statuses written after lost kubelet contact or Pod disappearance.
func termination(statuses []corev1.ContainerStatus, name string) *corev1.ContainerStateTerminated {
	for i := range statuses {
		s := &statuses[i]
		if s.Name != name {
			continue
		}
		t := s.State.Terminated
		if t != nil && t.Reason != "ContainerStatusUnknown" && t.ContainerID != "" && !t.FinishedAt.IsZero() && (s.ContainerID == "" || s.ContainerID == t.ContainerID) {
			return t
		}
	}
	return nil
}

func (a *Attempts) Observe(ctx context.Context, key ledger.AttemptKey) (Observation, error) {
	_, h, err := a.lookup(ctx, key)
	if err != nil {
		return Observation{}, err
	}
	return a.observe(ctx, h)
}

func (a *Attempts) observe(ctx context.Context, h ledger.Hold) (Observation, error) {
	job, err := a.nativeJob(ctx, h)
	if err != nil {
		return Observation{}, err
	}
	pod, err := a.selectedPod(ctx, h)
	if err != nil {
		return Observation{}, err
	}
	obs := observation(h, job, pod)
	if obs.Node.Name != "" && obs.WorkerExitCode == nil {
		var node corev1.Node
		found, err := a.get(ctx, client.ObjectKey{Name: obs.Node.Name}, &node)
		if err != nil {
			return Observation{}, err
		}
		if !found || h.Node.UID != "" && node.UID != h.Node.UID || nodeUnavailable(&node) {
			obs.Reason = ReasonNodeLost
		}
	}
	if obs.WorkerExitCode == nil && obs.Reason != ReasonNodeLost {
		switch {
		case job == nil && h.NativeJob.UID != "":
			obs.Reason = ReasonJobMissing
		case job != nil && !job.DeletionTimestamp.IsZero() || pod != nil && !pod.DeletionTimestamp.IsZero():
			obs.Reason = ReasonAttemptTerminating
		}
	}
	return obs, nil
}

func nodeUnavailable(node *corev1.Node) bool {
	return !node.DeletionTimestamp.IsZero() || slices.ContainsFunc(node.Status.Conditions, func(c corev1.NodeCondition) bool {
		return c.Type == corev1.NodeReady && c.Status == corev1.ConditionUnknown
	})
}

func observation(h ledger.Hold, job *batchv1.Job, pod *corev1.Pod) Observation {
	obs := Observation{Job: h.NativeJob, Pod: h.Pod, Node: h.Node, ReservedAt: h.ReservedAt, BoundAt: h.BoundAt, PermittedAt: h.PermittedAt, Reason: ReasonPending}
	if job == nil && h.NativeJob.UID != "" {
		obs.Reason = ReasonJobMissing
	}
	if pod == nil {
		if h.Pod.UID != "" && job != nil {
			obs.Reason = ReasonPodMissing
		}
		return obs
	}
	obs.PodPhase = pod.Status.Phase
	if pod.Spec.NodeName == "" {
		if terminalPhase(pod.Status.Phase) {
			obs.Reason = ReasonStartupFailed
			return obs
		}
		if slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable
		}) {
			obs.Reason = ReasonUnschedulable
		}
		return obs
	}
	obs.Node.Name = pod.Spec.NodeName
	obs.Reason = ReasonStartupPending
	if podNodeLost(pod) {
		obs.Reason = ReasonNodeLost
	}
	if t := termination(pod.Status.ContainerStatuses, workerName); t != nil {
		obs.StartedAt, obs.FinishedAt, obs.WorkerExitCode = t.StartedAt.Time, t.FinishedAt.Time, &t.ExitCode
		switch t.ExitCode {
		case 0:
			obs.Reason = ReasonWorkerSucceeded
		case 42:
			obs.Reason = ReasonRestoreFailed
		case 43:
			obs.Reason = ReasonCheckpointFailed
		default:
			obs.Reason = ReasonWorkerExited
		}
		return obs
	}
	if obs.Reason != ReasonNodeLost {
		if terminalPhase(pod.Status.Phase) {
			obs.Reason = ReasonStartupFailed
			return obs
		}
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == workerName && status.State.Running != nil {
				obs.StartedAt, obs.Reason = status.State.Running.StartedAt.Time, ReasonWorkerRunning
				break
			}
		}
	}
	return obs
}

func terminalPhase(phase corev1.PodPhase) bool {
	return phase == corev1.PodFailed || phase == corev1.PodSucceeded
}

func maxTime(first time.Time, rest ...time.Time) time.Time {
	for _, t := range rest {
		if t.After(first) {
			first = t
		}
	}
	return first
}
