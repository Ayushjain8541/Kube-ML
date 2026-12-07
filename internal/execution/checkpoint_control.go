package execution

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// AutomaticRequestPrefix reserves these control request IDs for the
// namespace scheduler. Manual requests must use a different prefix.
const AutomaticRequestPrefix = "auto-"

const ManualRequestPrefix = "manual-"

// ReportSample reads the worker-owned report before the controller-owned
// control. They aren't atomic: a consumer must match both to durable intent.
// An absent or untrusted child supplies no report or acknowledgement.
type ReportSample struct {
	Raw                           string
	ReportUID, ControlUID         types.UID
	ReportVersion, ControlVersion string
	Request                       *CheckpointRequest
	MustRestore                   bool
}

func (a *Attempts) ReadReport(ctx context.Context, key ledger.AttemptKey) (ReportSample, error) {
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
	if err != nil || !ok || !attemptConfigMap(&report, h) {
		return ReportSample{}, err
	}
	cm, err := a.control(ctx, h)
	return reportSample(h, &report, cm), err
}

// ReadAcknowledgementReports takes one most-recent namespaced LIST for all
// exact victim reports and controls. No cached or RV=0 read is sufficient:
// corroborating victims independently could accept a set that never coexisted.
func (a *Attempts) ReadAcknowledgementReports(ctx context.Context, d *ledger.Decision, holds map[ledger.AttemptKey]ledger.Hold) (map[ledger.AttemptKey]ReportSample, error) {
	uids := make([]string, 0, len(d.Victims))
	for _, v := range d.Victims {
		uids = append(uids, string(v.Key.JobUID))
	}
	items, err := a.checkpointSnapshot(ctx, uids)
	if err != nil {
		return nil, err
	}
	byName := make(map[string]*corev1.ConfigMap, len(items))
	for i := range items {
		cm := &items[i]
		byName[cm.Name] = cm
	}
	out := make(map[ledger.AttemptKey]ReportSample, len(d.Victims))
	for _, v := range d.Victims {
		report, ctl := byName[ReportName(v.Key)], byName[ControlName(v.Key)]
		h := holds[v.Key]
		if attemptConfigMap(report, h) {
			out[v.Key] = reportSample(h, report, ctl)
		}
	}
	return out, nil
}

func (a *Attempts) checkpointSnapshot(ctx context.Context, uids []string) ([]corev1.ConfigMap, error) {
	filter, err := labels.NewRequirement(JobUIDLabel, selection.In, uids)
	if err != nil {
		return nil, err
	}
	var list corev1.ConfigMapList
	if err := a.live.List(ctx, &list, client.InNamespace(a.namespace), client.MatchingLabelsSelector{
		Selector: labels.NewSelector().Add(*filter),
	}); err != nil {
		return nil, err
	}
	if list.ResourceVersion == "" || list.Continue != "" {
		return nil, fmt.Errorf("checkpoint acknowledgement requires one complete ConfigMap snapshot")
	}
	return list.Items, nil
}

// ReadManualAcknowledgement corroborates the report and its command at the
// same live API observation boundary.
func (a *Attempts) ReadManualAcknowledgement(ctx context.Context, expected ledger.Hold) (ReportSample, error) {
	_, h, err := a.lookup(ctx, expected.Key)
	if err != nil {
		return ReportSample{}, err
	}
	if h != expected {
		return ReportSample{}, ledger.ErrConflict
	}
	obs, err := a.observeRunning(ctx, h)
	if err != nil || obs.Reason != ReasonWorkerRunning {
		return ReportSample{}, err
	}
	items, err := a.checkpointSnapshot(ctx, []string{string(h.Key.JobUID)})
	if err != nil {
		return ReportSample{}, err
	}
	var cm, report *corev1.ConfigMap
	controlName, reportName := ControlName(h.Key), ReportName(h.Key)
	for i := range items {
		switch items[i].Name {
		case controlName:
			cm = &items[i]
		case reportName:
			report = &items[i]
		}
	}
	if !attemptConfigMap(report, h) {
		return ReportSample{}, nil
	}
	return reportSample(h, report, cm), nil
}

// SyncManualRequest publishes or retracts only manual control. It does not
// authorize a start: a current Suspend generation is deliberately not Run.
func (a *Attempts) SyncManualRequest(ctx context.Context, key ledger.AttemptKey, now time.Time) error {
	_, h, err := a.lookup(ctx, key)
	if err != nil || h.PermittedAt.IsZero() || !h.DrainStartedAt.IsZero() {
		return err
	}
	cm, err := a.control(ctx, h)
	if err != nil || cm == nil || !cm.DeletionTimestamp.IsZero() || cm.Annotations[drainMarker] != "" {
		return err
	}
	ctl, err := readControl(cm, key)
	if err != nil {
		return ErrUnauthorized
	}
	current := ctl.CheckpointRequest
	if current != nil && !strings.HasPrefix(current.ID, ManualRequestPrefix) || current == nil && h.Manual.ID == "" {
		return nil // other control namespaces own their own cleanup
	}
	var parent api.TrainingJob
	found, err := a.get(ctx, a.key(h.JobName), &parent)
	if err != nil {
		return err
	}
	snap, live, err := a.lookup(ctx, key)
	if err != nil {
		return err
	}
	if live != h {
		return ledger.ErrConflict
	}
	if d := snap.State.Decision; d != nil && d.Phase == ledger.DecisionStop {
		for _, v := range d.Victims {
			if v.Key == key {
				return nil // the automatic STOP owns all effects on this victim
			}
		}
	}
	m := h.Manual
	active := m.ID != "" && !m.Blocked && now.Before(m.Deadline) && ctl.PermitPodUID == h.Pod.UID &&
		found && parent.UID == key.JobUID && parent.DeletionTimestamp.IsZero() && parent.Generation == m.Generation &&
		parent.Spec.DesiredState == api.DesiredStateSuspend && parent.Status.Phase != api.PhaseCancelled &&
		parent.Status.Phase != api.PhaseFailed && parent.Status.Phase != api.PhaseSucceeded
	if active {
		if current != nil && current.ID == m.ID && current.Deadline.Equal(m.Deadline) && current.Deadline.Location() == time.UTC {
			return nil
		}
		ctl.CheckpointRequest = &CheckpointRequest{ID: m.ID, Deadline: m.Deadline}
	} else if current != nil {
		ctl.CheckpointRequest = nil
	} else {
		return nil
	}
	return a.writeCheckpointControl(ctx, cm, ctl)
}

func attemptConfigMap(cm *corev1.ConfigMap, h ledger.Hold) bool {
	return cm != nil && cm.DeletionTimestamp.IsZero() && wireLabelsMatch(cm, h.Key) &&
		ownedBy(cm, h.NativeJob, batchv1.SchemeGroupVersion.String(), "Job")
}

func reportSample(h ledger.Hold, report, cm *corev1.ConfigMap) ReportSample {
	sample := ReportSample{Raw: report.Data[ReportDataKey], ReportUID: report.UID, ReportVersion: report.ResourceVersion}
	if !attemptConfigMap(cm, h) || cm.Annotations[drainMarker] != "" {
		return sample
	}
	ctl, err := readControl(cm, h.Key)
	if err == nil && ctl.PermitPodUID == h.Pod.UID {
		sample.ControlUID, sample.ControlVersion, sample.Request = cm.UID, cm.ResourceVersion, ctl.CheckpointRequest
		sample.MustRestore = ctl.MustRestore
	}
	return sample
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

// PublishAutomaticRequest only publishes the durable current GRACE request.
// It cannot replace a manual request or publish to an unrunnable parent.
func (a *Attempts) PublishAutomaticRequest(ctx context.Context, key ledger.AttemptKey, now time.Time) error {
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
	d := s.State.Decision
	if !automaticRequestFor(d, key) || !now.Before(d.Deadline) {
		return nil
	}
	if current := ctl.CheckpointRequest; current != nil {
		if current.ID != d.ID {
			return nil // leave other IDs to their respective cleanup paths
		}
		if current.Deadline.Equal(d.Deadline) && current.Deadline.Location() == time.UTC {
			return nil
		}
	}
	ctl.CheckpointRequest = &CheckpointRequest{ID: d.ID, Deadline: d.Deadline}
	return a.writeCheckpointControl(ctx, cm, ctl)
}

// RemoveStaleAutomaticRequest withdraws only the observed obsolete automatic
// request by exact UID/RV. Cleanup doesn't need a runnable parent and neither
// grants a permit nor reinstates a request after a restart.
func (a *Attempts) RemoveStaleAutomaticRequest(ctx context.Context, key ledger.AttemptKey) error {
	_, h, err := a.lookup(ctx, key)
	if err != nil || h.PermittedAt.IsZero() {
		return err
	}
	cm, err := a.control(ctx, h)
	if err != nil || cm == nil || !cm.DeletionTimestamp.IsZero() {
		return err
	}
	ctl, err := readControl(cm, key)
	if err != nil || ctl.CheckpointRequest == nil || !strings.HasPrefix(ctl.CheckpointRequest.ID, AutomaticRequestPrefix) {
		return nil
	}
	s, live, err := a.lookup(ctx, key)
	if err != nil {
		return err
	}
	if live.NativeJob != h.NativeJob || live.Pod != h.Pod {
		return ledger.ErrConflict
	}
	if d := s.State.Decision; automaticRequestFor(d, key) && ctl.CheckpointRequest.ID == d.ID {
		return nil
	}
	ctl.CheckpointRequest = nil
	return a.writeCheckpointControl(ctx, cm, ctl)
}

func automaticRequestFor(d *ledger.Decision, key ledger.AttemptKey) bool {
	if d != nil && d.Phase == ledger.DecisionGrace && d.Expiry != "" && strings.HasPrefix(d.ID, AutomaticRequestPrefix) {
		for _, v := range d.Victims {
			if v.Key == key {
				return true
			}
		}
	}
	return false
}

func (a *Attempts) writeCheckpointControl(ctx context.Context, cm *corev1.ConfigMap, ctl Control) error {
	raw, err := json.Marshal(ctl)
	if err != nil {
		return err
	}
	cm.Data[ControlDataKey] = string(raw)
	// Update carries live UID/RV. A delayed request cannot overwrite Stop's
	// marker or a newer request on this ConfigMap.
	return a.live.Update(ctx, cm)
}
