package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	strictjson "sigs.k8s.io/json"
)

var ErrUnauthorized = errors.New("native attempt is not authorized")

// Attempts is scoped to one namespace and writer tenure. All reads, including
// absence tests, require a direct API client (not the manager's cached client).
type Attempts struct {
	live      client.Client
	store     *ledger.Store
	namespace string
	epoch     ledger.Epoch
	pool      PoolConfig
}

func NewAttempts(live client.Client, store *ledger.Store, namespace string, epoch ledger.Epoch, pool PoolConfig) *Attempts {
	return &Attempts{live: live, store: store, namespace: namespace, epoch: epoch, pool: pool}
}

func (a *Attempts) WriterEpoch() ledger.Epoch { return a.epoch }
func (a *Attempts) Namespace() string         { return a.namespace }

func (a *Attempts) Ensure(ctx context.Context, job *api.TrainingJob, key ledger.AttemptKey) (Observation, error) {
	if len(a.pool.NodeSelector) == 0 || a.pool.GateImage == "" {
		return Observation{}, fmt.Errorf("%w: dedicated node selector and gate image are required", ErrUnauthorized)
	}
	_, h, err := a.lookup(ctx, key)
	if err != nil {
		return Observation{}, err
	}
	if job.UID != key.JobUID || job.Name != h.JobName || job.Namespace != a.namespace {
		return Observation{}, ErrUnauthorized
	}
	_, training, err := a.authorizeStart(ctx, h)
	if err != nil {
		return Observation{}, err
	}
	native, err := a.nativeJob(ctx, h)
	if err != nil {
		return Observation{}, err
	}
	if native == nil {
		if h.NativeJob.UID != "" {
			return a.observe(ctx, h) // Never recreate a recorded Job UID.
		}
		if _, _, err := a.authorizeStart(ctx, h); err != nil {
			return Observation{}, err
		}
		native = BuildJob(training, h, a.pool)
		if err := a.live.Create(ctx, native); err != nil {
			return Observation{}, err
		}
	}
	if h.NativeJob.UID == "" {
		if !ptr.Deref(native.Spec.Suspend, false) || !native.DeletionTimestamp.IsZero() || native.Annotations[drainMarker] != "" {
			return Observation{}, ErrUnauthorized
		}
		snapshot, _, err := a.authorizeStart(ctx, h)
		if err != nil {
			return Observation{}, err
		}
		h.NativeJob = identity(native)
		if _, err := a.save(ctx, snapshot, h); err != nil {
			return Observation{}, err
		}
	}
	if !native.DeletionTimestamp.IsZero() {
		return a.observe(ctx, h)
	}
	if ptr.Deref(native.Spec.Suspend, false) {
		if native.Annotations[drainMarker] != "" {
			return Observation{}, ErrUnauthorized
		}
		if err := a.ensureAssets(ctx, training, native, h); err != nil {
			return Observation{}, err
		}
		if _, _, err := a.authorizeStart(ctx, h); err != nil {
			return Observation{}, err
		}
		native.Spec.Suspend = ptr.To(false)
		// The object was read/created live and carries its UID and exact RV.
		if err := a.live.Update(ctx, native); err != nil {
			return Observation{}, err
		}
	}
	return a.advancePod(ctx, native, h)
}

func (a *Attempts) ensureAssets(ctx context.Context, training *api.TrainingJob, native *batchv1.Job, h ledger.Hold) error {
	claim := checkpointClaim(training)
	assets, err := attemptAssets(training, native, h)
	if err != nil {
		return err
	}
	for _, wanted := range append([]client.Object{claim}, assets...) {
		existing := wanted.DeepCopyObject().(client.Object)
		found, err := a.get(ctx, client.ObjectKeyFromObject(wanted), existing)
		if err != nil {
			return err
		}
		if !found {
			if !h.PermittedAt.IsZero() {
				return fmt.Errorf("%w: resource %s lost after execution was permitted", ErrUnauthorized, wanted.GetName())
			}
			if _, _, err := a.authorizeStart(ctx, h); err != nil {
				return err
			}
			if err := a.live.Create(ctx, wanted); err != nil {
				return err
			}
			continue
		}
		if !existing.GetDeletionTimestamp().IsZero() || !assetMatches(existing, wanted, training, native, h.Key) {
			return fmt.Errorf("%w: unexpected attempt resource %s", ErrUnauthorized, wanted.GetName())
		}
	}
	return nil
}

func assetMatches(existing, wanted client.Object, training *api.TrainingJob, native *batchv1.Job, key ledger.AttemptKey) bool {
	if claim, ok := existing.(*corev1.PersistentVolumeClaim); ok {
		if claim.Labels[JobUIDLabel] != string(key.JobUID) {
			return false
		}
		if training.Spec.Checkpoint.PVCOnDelete == api.PVCRetain {
			return len(claim.OwnerReferences) == 0
		}
		return ownedBy(claim, identity(training), api.GroupVersion.String(), "TrainingJob")
	}
	if !wireLabelsMatch(existing, key) || !ownedBy(existing, identity(native), batchv1.SchemeGroupVersion.String(), "Job") {
		return false
	}
	switch obj := existing.(type) {
	case *corev1.ServiceAccount:
		return obj.AutomountServiceAccountToken != nil && !*obj.AutomountServiceAccountToken
	case *rbacv1.Role:
		return reflect.DeepEqual(obj.Rules, wanted.(*rbacv1.Role).Rules)
	case *rbacv1.RoleBinding:
		expected := wanted.(*rbacv1.RoleBinding)
		return obj.RoleRef == expected.RoleRef && reflect.DeepEqual(obj.Subjects, expected.Subjects)
	case *corev1.ConfigMap:
		if obj.Name == ControlName(key) {
			ctl, err := readControl(obj, key)
			return err == nil && ctl.RetainVersions > 0 && obj.Annotations[drainMarker] == ""
		}
		if obj.Name == ReportName(key) {
			return !ptr.Deref(metav1.GetControllerOfNoCopy(obj).BlockOwnerDeletion, false)
		}
	}
	return true
}

func (a *Attempts) advancePod(ctx context.Context, native *batchv1.Job, h ledger.Hold) (Observation, error) {
	if h.Pod.UID == "" {
		var pods corev1.PodList
		if err := a.live.List(ctx, &pods, client.InNamespace(a.namespace), client.MatchingLabels(attemptLabels(h.Key))); err != nil {
			return Observation{}, err
		}
		var chosen *corev1.Pod
		for i := range pods.Items {
			p := &pods.Items[i]
			if p.Spec.NodeName == "" && p.DeletionTimestamp.IsZero() && !terminalPhase(p.Status.Phase) &&
				ownsPod(p, h) && hasSchedulingGate(p) && (chosen == nil || p.Name < chosen.Name) {
				chosen = p
			}
		}
		if chosen == nil {
			return observation(h, native, nil), nil
		}
		snapshot, _, err := a.authorizeStart(ctx, h)
		if err != nil {
			return Observation{}, err
		}
		h.Pod = identity(chosen)
		if _, err := a.save(ctx, snapshot, h); err != nil {
			return Observation{}, err
		}
	}
	pod, err := a.selectedPod(ctx, h)
	if err != nil {
		return Observation{}, err
	}
	if pod == nil {
		return a.observe(ctx, h)
	}
	publishable := pod.DeletionTimestamp.IsZero() && !terminalPhase(pod.Status.Phase)
	if publishable {
		if !slices.Contains(pod.Finalizers, podFinalizer) {
			if _, _, err := a.authorizeStart(ctx, h); err != nil {
				return Observation{}, err
			}
			pod.Finalizers = append(pod.Finalizers, podFinalizer)
			if err := a.live.Update(ctx, pod); err != nil {
				return Observation{}, err
			}
		}
		if hasSchedulingGate(pod) {
			if _, _, err := a.authorizeStart(ctx, h); err != nil {
				return Observation{}, err
			}
			pod.Spec.SchedulingGates = slices.DeleteFunc(pod.Spec.SchedulingGates, func(g corev1.PodSchedulingGate) bool { return g.Name == schedulingGate })
			if err := a.live.Update(ctx, pod); err != nil {
				return Observation{}, err
			}
		}
	}
	if pod.Spec.NodeName == "" || len(pod.Spec.SchedulingGates) != 0 {
		return observation(h, native, pod), nil
	}
	var node corev1.Node
	found, err := a.get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, &node)
	if err != nil {
		return Observation{}, err
	}
	if !found || (h.Node.UID != "" && h.Node != identity(&node)) {
		obs := observation(h, native, pod)
		if obs.WorkerExitCode == nil {
			obs.Reason = ReasonNodeLost
		}
		return obs, nil
	}
	for name, value := range a.pool.NodeSelector {
		if actual, ok := node.Labels[name]; !ok || actual != value {
			return Observation{}, fmt.Errorf("%w: pod bound outside the dedicated pool", ErrUnauthorized)
		}
	}
	if h.Node.UID == "" {
		snapshot, _, err := a.authorizeStart(ctx, h)
		if err != nil {
			return Observation{}, err
		}
		// Placement starts the startup clock even if volumes, the gate image,
		// or the runtime have not let the init container start yet.
		h.Node, h.BoundAt = identity(&node), atLeast(h.ReservedAt)
		if _, err := a.save(ctx, snapshot, h); err != nil {
			return Observation{}, err
		}
	}
	if !publishable {
		return a.observe(ctx, h)
	}
	if nodeUnavailable(&node) || podNodeLost(pod) {
		obs := observation(h, native, pod)
		obs.Reason = ReasonNodeLost
		return obs, nil
	}
	if h.PermittedAt.IsZero() {
		if !gateRunning(pod, native) {
			return observation(h, native, pod), nil
		}
		snapshot, _, err := a.authorizeStart(ctx, h)
		if err != nil {
			return Observation{}, err
		}
		h.PermittedAt = atLeast(h.BoundAt)
		if _, err := a.save(ctx, snapshot, h); err != nil {
			return Observation{}, err
		}
	}
	if err := a.publish(ctx, h); err != nil {
		return Observation{}, err
	}
	return observation(h, native, pod), nil
}

func (a *Attempts) publish(ctx context.Context, h ledger.Hold) error {
	cm, err := a.control(ctx, h)
	if err != nil {
		return err
	}
	if cm == nil || !cm.DeletionTimestamp.IsZero() || cm.Annotations[drainMarker] != "" {
		return ErrUnauthorized
	}
	ctl, err := readControl(cm, h.Key)
	if err != nil {
		return err
	}
	if ctl.PermitPodUID == h.Pod.UID {
		return nil
	}
	if ctl.PermitPodUID != "" {
		return ErrUnauthorized
	}
	job, err := a.nativeJob(ctx, h)
	if err != nil {
		return err
	}
	if job == nil || !job.DeletionTimestamp.IsZero() || ptr.Deref(job.Spec.Suspend, false) || job.Annotations[drainMarker] != "" {
		return ErrUnauthorized
	}
	pod, err := a.selectedPod(ctx, h)
	if err != nil {
		return err
	}
	if pod == nil || !pod.DeletionTimestamp.IsZero() || terminalPhase(pod.Status.Phase) || pod.Spec.NodeName != h.Node.Name ||
		len(pod.Spec.SchedulingGates) != 0 || !slices.Contains(pod.Finalizers, podFinalizer) {
		return ErrUnauthorized
	}
	// Replaying a durable authorization must not publish a missing permit
	// to a Pod whose init gate is no longer known to be running.
	if !gateRunning(pod, job) || podNodeLost(pod) {
		return nil
	}
	var node corev1.Node
	found, err := a.get(ctx, client.ObjectKey{Name: h.Node.Name}, &node)
	if err != nil {
		return err
	}
	if !found || node.UID != h.Node.UID || nodeUnavailable(&node) {
		return ErrUnauthorized
	}
	// Fetch the target before the last authorization check. Stop writes a
	// drain marker to the same ConfigMap, fencing any delayed PUT by UID/RV.
	if _, _, err := a.authorizeStart(ctx, h); err != nil {
		return err
	}
	return a.writePermit(ctx, cm, h.Pod.UID)
}

func isPermitGate(c corev1.Container) bool {
	return c.Name == gateName && c.RestartPolicy == nil &&
		len(c.Args) == 0 && len(c.Command) == 1 && c.Command[0] == "/pod-gate"
}

func hasJobPinnedGate(pod *corev1.Pod, job *batchv1.Job) bool {
	if job == nil {
		return false
	}
	// The exact recorded Job pins the gate image for this attempt. A new
	// controller tenure may configure a different image for future Jobs.
	inits := job.Spec.Template.Spec.InitContainers
	i := slices.IndexFunc(inits, isPermitGate)
	return i >= 0 && slices.ContainsFunc(pod.Spec.InitContainers, func(c corev1.Container) bool {
		return isPermitGate(c) && c.Image == inits[i].Image
	})
}

func gateRunning(pod *corev1.Pod, job *batchv1.Job) bool {
	if !hasJobPinnedGate(pod, job) {
		return false
	}
	return slices.ContainsFunc(pod.Status.InitContainerStatuses, func(s corev1.ContainerStatus) bool {
		runtime, id, hasSeparator := strings.Cut(s.ContainerID, "://")
		return s.Name == gateName && s.State.Running != nil && !s.State.Running.StartedAt.IsZero() &&
			hasSeparator && runtime != "" && id != ""
	})
}

func (a *Attempts) writePermit(ctx context.Context, cm *corev1.ConfigMap, podUID types.UID) error {
	var data map[string]json.RawMessage
	if err := json.Unmarshal([]byte(cm.Data[ControlDataKey]), &data); err != nil {
		return err
	}
	encoded, err := json.Marshal(podUID)
	if err != nil {
		return err
	}
	data["permitPodUid"] = encoded
	updated, err := json.Marshal(data)
	if err != nil {
		return err
	}
	cm.Data[ControlDataKey] = string(updated)
	return a.live.Update(ctx, cm)
}

func readControl(cm *corev1.ConfigMap, key ledger.AttemptKey) (Control, error) {
	return parseControl(cm.Data[ControlDataKey], AttemptID(key))
}

func parseControl(raw, attempt string) (Control, error) {
	var ctl Control
	issues, err := strictjson.UnmarshalStrict([]byte(raw), &ctl, strictjson.DisallowDuplicateFields)
	if err != nil || len(issues) != 0 {
		return ctl, errors.Join(append(issues, err)...)
	}
	if ctl.AttemptID != attempt {
		return ctl, ErrUnauthorized
	}
	return ctl, nil
}

// WaitForPermit polls the live API via the projected credential. A read
// failure, malformed document or permit for any other identity leaves the
// init container blocked until the attempt is drained or the permit arrives.
func WaitForPermit(ctx context.Context, get func(context.Context, string, metav1.GetOptions) (*corev1.ConfigMap, error), name, attempt string, pod types.UID) error {
	if name == "" || attempt == "" || pod == "" {
		return ErrUnauthorized
	}
	return wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		cm, err := get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		control, err := parseControl(cm.Data[ControlDataKey], attempt)
		return err == nil && cm.Annotations[drainMarker] == "" && control.PermitPodUID == pod, nil
	})
}

func (a *Attempts) lookup(ctx context.Context, key ledger.AttemptKey) (ledger.Snapshot, ledger.Hold, error) {
	s, err := a.snapshot(ctx)
	if err != nil {
		return s, ledger.Hold{}, err
	}
	h, found := s.State.Holds[key]
	if !found {
		return s, h, ErrUnauthorized
	}
	return s, h, nil
}

func (a *Attempts) snapshot(ctx context.Context) (ledger.Snapshot, error) {
	s, err := a.store.Load(ctx)
	if err == nil && s.State.Epoch != a.epoch {
		err = ledger.ErrConflict
	}
	return s, err
}

func (a *Attempts) authorizeStart(ctx context.Context, expected ledger.Hold) (ledger.Snapshot, *api.TrainingJob, error) {
	var job api.TrainingJob
	var queue api.TrainingQueue
	found, err := a.get(ctx, a.key(expected.JobName), &job)
	if err != nil {
		return ledger.Snapshot{}, nil, err
	}
	if !found || job.UID != expected.Key.JobUID || !job.DeletionTimestamp.IsZero() || job.Spec.DesiredState != api.DesiredStateRun || job.Spec.QueueName != expected.Queue.Name || job.Spec.Resources != expected.Resources {
		return ledger.Snapshot{}, nil, ErrUnauthorized
	}
	found, err = a.get(ctx, a.key(expected.Queue.Name), &queue)
	if err != nil {
		return ledger.Snapshot{}, nil, err
	}
	if !found || queue.UID != expected.Queue.UID || !queue.DeletionTimestamp.IsZero() {
		return ledger.Snapshot{}, nil, ErrUnauthorized
	}
	s, h, err := a.lookup(ctx, expected.Key)
	if err != nil {
		return s, nil, err
	}
	if h != expected {
		return s, nil, ledger.ErrConflict
	}
	if !h.DrainStartedAt.IsZero() || h.Stop.Kind != "" || job.Status.Phase == api.PhaseCancelled || job.Status.Phase == api.PhaseSucceeded || job.Status.Phase == api.PhaseFailed {
		return s, nil, ErrUnauthorized
	}
	if d := s.State.Decision; d != nil && d.Phase == ledger.DecisionStop {
		for _, victim := range d.Victims {
			if victim.Key == h.Key {
				return s, nil, ErrUnauthorized
			}
		}
	}
	return s, &job, nil
}

func (a *Attempts) save(ctx context.Context, s ledger.Snapshot, hold ledger.Hold) (ledger.Snapshot, error) {
	s.State.Holds[hold.Key] = hold
	return a.store.Update(ctx, s, s.State)
}

func (a *Attempts) key(name string) client.ObjectKey {
	return client.ObjectKey{Namespace: a.namespace, Name: name}
}

func (a *Attempts) get(ctx context.Context, key client.ObjectKey, obj client.Object) (bool, error) {
	err := a.live.Get(ctx, key, obj)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}

func (a *Attempts) nativeJob(ctx context.Context, h ledger.Hold) (*batchv1.Job, error) {
	var job batchv1.Job
	name := AttemptName(h.Key)
	if h.NativeJob.Name != "" && h.NativeJob.Name != name {
		return nil, ErrUnauthorized
	}
	found, err := a.get(ctx, a.key(name), &job)
	if err != nil || !found {
		return nil, err
	}
	if h.NativeJob.UID != "" && job.UID != h.NativeJob.UID {
		return nil, nil // Replacement is not the recorded Job.
	}
	if !ownsJob(&job, h) {
		return nil, fmt.Errorf("%w: unexpected native Job identity at %s", ErrUnauthorized, name)
	}
	return &job, nil
}

func (a *Attempts) selectedPod(ctx context.Context, h ledger.Hold) (*corev1.Pod, error) {
	if h.Pod.UID == "" {
		return nil, nil
	}
	var pod corev1.Pod
	found, err := a.get(ctx, a.key(h.Pod.Name), &pod)
	if err != nil || !found || pod.UID != h.Pod.UID {
		return nil, err
	}
	if !ownsPod(&pod, h) {
		return nil, ErrUnauthorized
	}
	return &pod, nil
}

func (a *Attempts) control(ctx context.Context, h ledger.Hold) (*corev1.ConfigMap, error) {
	var cm corev1.ConfigMap
	found, err := a.get(ctx, a.key(ControlName(h.Key)), &cm)
	if err != nil || !found {
		return nil, err
	}
	if !wireLabelsMatch(&cm, h.Key) || !ownedBy(&cm, h.NativeJob, batchv1.SchemeGroupVersion.String(), "Job") {
		return nil, ErrUnauthorized
	}
	return &cm, nil
}

func identity(obj client.Object) ledger.ObjectIdentity {
	return ledger.ObjectIdentity{Name: obj.GetName(), UID: obj.GetUID()}
}

func ownedBy(obj client.Object, owner ledger.ObjectIdentity, version, kind string) bool {
	ref := metav1.GetControllerOfNoCopy(obj)
	return owner.UID != "" && ref != nil && ref.UID == owner.UID && ref.Name == owner.Name && ref.APIVersion == version && ref.Kind == kind
}

func wireLabelsMatch(obj client.Object, key ledger.AttemptKey) bool {
	labels := obj.GetLabels()
	return labels[JobUIDLabel] == string(key.JobUID) && labels[AttemptLabel] == strconv.FormatInt(key.Number, 10)
}

func ownsJob(job *batchv1.Job, h ledger.Hold) bool {
	return job.Labels[ledger.ManagedLabel] == "true" && wireLabelsMatch(job, h.Key) && ownedBy(job, ledger.ObjectIdentity{Name: h.JobName, UID: h.Key.JobUID}, api.GroupVersion.String(), "TrainingJob")
}

func ownsPod(pod *corev1.Pod, h ledger.Hold) bool {
	return pod.Labels[ledger.ManagedLabel] == "true" && wireLabelsMatch(pod, h.Key) && ownedBy(pod, h.NativeJob, batchv1.SchemeGroupVersion.String(), "Job")
}

func hasSchedulingGate(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Spec.SchedulingGates, func(g corev1.PodSchedulingGate) bool { return g.Name == schedulingGate })
}

func markDraining(obj client.Object) {
	annotations := obj.GetAnnotations()
	if annotations == nil {
		annotations = make(map[string]string, 1)
	}
	annotations[drainMarker] = "true"
	obj.SetAnnotations(annotations)
}

func atLeast(t time.Time) time.Time {
	if now := time.Now().UTC(); now.After(t) {
		return now
	}
	return t
}
