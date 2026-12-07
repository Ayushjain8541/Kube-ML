package execution

import (
	"context"
	"encoding/json"
	"time"

	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ReportSample reads the worker-owned report before the controller-owned
// control. They aren't atomic: a consumer must match both to durable intent.
// An absent or untrusted child supplies no report or acknowledgement.
type ReportSample struct {
	Raw                   string
	ReportUID, ControlUID types.UID
	Request               *CheckpointRequest
}

func (a *Attempts) ReadReport(ctx context.Context, key ledger.AttemptKey) (ReportSample, error) {
	return a.readReport(ctx, key, false)
}

// ReadReportForAck rejects a report that changed across the control read.
// The matching resourceVersions give the controller a consistent observation
// of the report and request, without pretending the objects update atomically.
func (a *Attempts) ReadReportForAck(ctx context.Context, key ledger.AttemptKey) (ReportSample, error) {
	return a.readReport(ctx, key, true)
}

func (a *Attempts) readReport(ctx context.Context, key ledger.AttemptKey, verify bool) (ReportSample, error) {
	_, h, err := a.lookup(ctx, key)
	if err != nil || h.PermittedAt.IsZero() || !h.DrainStartedAt.IsZero() {
		return ReportSample{}, err
	}
	obs, err := a.observeRunning(ctx, h)
	if err != nil || obs.Reason != ReasonWorkerRunning {
		return ReportSample{}, err
	}
	var report corev1.ConfigMap
	ok, err := a.get(ctx, a.key(ReportName(key)), &report)
	if err != nil || !ok || !report.DeletionTimestamp.IsZero() || !wireLabelsMatch(&report, key) ||
		!ownedBy(&report, h.NativeJob, batchv1.SchemeGroupVersion.String(), "Job") {
		return ReportSample{}, err
	}
	sample := ReportSample{Raw: report.Data[ReportDataKey], ReportUID: report.UID}
	cm, err := a.control(ctx, h)
	if err != nil || cm == nil || !cm.DeletionTimestamp.IsZero() || cm.Annotations[drainMarker] != "" {
		return sample, err
	}
	ctl, err := readControl(cm, key)
	if err != nil || ctl.PermitPodUID != h.Pod.UID {
		return sample, nil
	}
	if verify {
		var latest corev1.ConfigMap
		ok, err := a.get(ctx, client.ObjectKeyFromObject(&report), &latest)
		if err != nil || !ok || latest.UID != report.UID || latest.ResourceVersion != report.ResourceVersion {
			return ReportSample{}, err
		}
	}
	sample.ControlUID, sample.Request = cm.UID, ctl.CheckpointRequest
	return sample, nil
}

// ObserveRunning uses the exact authorized Job, Pod and Node identities.
// Terminating/suspended children are not eligible for a voluntary decision.
func (a *Attempts) ObserveRunning(ctx context.Context, key ledger.AttemptKey) (Observation, error) {
	_, h, err := a.lookup(ctx, key)
	if err != nil || h.PermittedAt.IsZero() || !h.DrainStartedAt.IsZero() {
		return Observation{}, err
	}
	return a.observeRunning(ctx, h)
}

func (a *Attempts) observeRunning(ctx context.Context, h ledger.Hold) (Observation, error) {
	job, err := a.nativeJob(ctx, h)
	if err != nil || job == nil || !job.DeletionTimestamp.IsZero() || ptr.Deref(job.Spec.Suspend, false) || job.Annotations[drainMarker] != "" {
		return Observation{}, err
	}
	pod, err := a.selectedPod(ctx, h)
	if err != nil || pod == nil || !pod.DeletionTimestamp.IsZero() || terminalPhase(pod.Status.Phase) || pod.Spec.NodeName != h.Node.Name {
		return Observation{}, err
	}
	obs := observation(h, job, pod)
	if obs.Reason != ReasonWorkerRunning {
		return obs, nil
	}
	var node corev1.Node
	ok, err := a.get(ctx, client.ObjectKey{Name: h.Node.Name}, &node)
	if err != nil || !ok || node.UID != h.Node.UID || nodeUnavailable(&node) {
		return Observation{}, err
	}
	return obs, nil
}

// SyncCheckpointRequest publishes only the current decision's request and
// removes obsolete requests. No caller can invent a request through this API.
func (a *Attempts) SyncCheckpointRequest(ctx context.Context, key ledger.AttemptKey, now time.Time) error {
	_, h, err := a.lookup(ctx, key)
	if err != nil || h.PermittedAt.IsZero() || !h.DrainStartedAt.IsZero() {
		return err
	}
	cm, err := a.control(ctx, h)
	if err != nil || cm == nil || !cm.DeletionTimestamp.IsZero() || cm.Annotations[drainMarker] != "" {
		return err
	}
	ctl, err := readControl(cm, key)
	if err != nil || ctl.PermitPodUID != h.Pod.UID {
		return err
	}
	s, _, err := a.authorizeStart(ctx, h)
	if err != nil {
		return err
	}
	var desired *CheckpointRequest
	if d := s.State.Decision; d != nil && d.Phase == ledger.DecisionGrace && d.Expiry != "" && now.Before(d.Deadline) {
		for _, victim := range d.Victims {
			if victim.Key == key {
				desired = &CheckpointRequest{ID: d.ID, Deadline: d.Deadline}
				break
			}
		}
	}
	if desired == nil && ctl.CheckpointRequest == nil || desired != nil && ctl.CheckpointRequest != nil &&
		desired.ID == ctl.CheckpointRequest.ID && desired.Deadline.Equal(ctl.CheckpointRequest.Deadline) && ctl.CheckpointRequest.Deadline.Location() == time.UTC {
		return nil
	}
	ctl.CheckpointRequest = desired
	raw, err := json.Marshal(ctl)
	if err != nil {
		return err
	}
	cm.Data[ControlDataKey] = string(raw)
	// Update carries live UID/RV. A delayed request cannot overwrite Stop's
	// marker or a newer request on this ConfigMap.
	return a.live.Update(ctx, cm)
}
