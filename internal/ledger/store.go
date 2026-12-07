package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/accounting"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	stateKey              = "state.json"
	stateDigestAnnotation = "scheduling.kubeml.io/state-sha256"
	// ManagedLabel identifies execution objects, including orphaned Pods whose
	// Job disappeared. Set it to "true" on Jobs and their Pod templates.
	ManagedLabel = "scheduling.kubeml.io/managed"
)

// Snapshot exposes the state for planning while keeping its CAS token immutable.
type Snapshot struct {
	ResourceVersion string
	State           State
	token           token
}

type token struct {
	uid     types.UID
	version string
	epoch   Epoch
}

// acquiring has epoch number zero, which is never persisted.
var acquiring Epoch

// Store exclusively uses direct API requests, never a manager's cached client.
// Construct a fresh Store for each tenure; old callbacks must not share a
// Store that can acquire newer writer authority.
type Store struct {
	client           client.Client
	key              client.ObjectKey
	uid              types.UID
	identityUID      types.UID
	bootstrapVersion string
	writerEpoch      atomic.Pointer[Epoch]
}

// NewStore requires the ConfigMap UID captured at provisioning, not a UID
// discovered when starting a writer. bootstrapResourceVersion can be empty;
// otherwise it must be the pristine ConfigMap's original resourceVersion. The
// first successful BeginEpoch consumes that version via CAS. Retaining the
// original token cannot authorize reinitializing a wiped ledger.
func NewStore(config *rest.Config, namespace, name string, uid types.UID, bootstrapResourceVersion string) (*Store, error) {
	if config == nil || !validName(namespace) || !validName(name) || !validUID(uid) {
		return nil, invalid("missing or invalid ledger configuration")
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := batchv1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := api.AddToScheme(scheme); err != nil {
		return nil, err
	}
	live, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return nil, err
	}
	return &Store{client: live, key: client.ObjectKey{Namespace: namespace, Name: name}, uid: uid, bootstrapVersion: bootstrapResourceVersion}, nil
}

func (s *Store) Load(ctx context.Context) (Snapshot, error) {
	cm, err := s.get(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	state, err := s.readState(cm)
	if err != nil {
		return Snapshot{}, err
	}
	return snapshot(cm, state), nil
}

// BeginEpoch fences previous writers without changing their holds or decisions.
// Only the leader-election integration should call it on acquiring leadership.
func (s *Store) BeginEpoch(ctx context.Context, leader string) (Snapshot, error) {
	if strings.TrimSpace(leader) == "" {
		return Snapshot{}, invalid("empty leader identity")
	}
	if !s.writerEpoch.CompareAndSwap(nil, &acquiring) {
		return Snapshot{}, ErrConflict
	}
	defer s.writerEpoch.CompareAndSwap(&acquiring, nil)
	cm, err := s.get(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	var state State
	if s.bootstrapVersion != "" && cm.ResourceVersion == s.bootstrapVersion && pristine(cm) {
		if err := checkBootstrap(ctx, s.client, s.key.Namespace); err != nil {
			return Snapshot{}, err
		}
		state = State{SchemaVersion: SchemaVersion, Holds: make(map[AttemptKey]Hold)}
	} else {
		state, err = s.readState(cm)
		if err != nil {
			return Snapshot{}, err
		}
	}
	if state.Epoch.Number == math.MaxInt64 {
		return Snapshot{}, invalid("writer epoch exhausted")
	}
	state.Epoch = Epoch{Number: state.Epoch.Number + 1, Leader: leader}
	result, err := s.write(ctx, cm, state)
	if err != nil {
		return Snapshot{}, err
	}
	acquired := result.State.Epoch
	s.writerEpoch.Store(&acquired)
	return result, nil
}

// Update CAS-persists execution facts, decisions, or a verified release. New
// holds must go through Reserve; neither an old epoch nor a missing cached
// object authorizes dropping existing usage.
func (s *Store) Update(ctx context.Context, from Snapshot, next State) (Snapshot, error) {
	cm, current, err := s.current(ctx, from)
	if err != nil {
		return Snapshot{}, err
	}
	if next.Epoch != current.Epoch {
		return Snapshot{}, ErrConflict
	}
	if err := checkTransitions(current, next); err != nil {
		return Snapshot{}, err
	}
	return s.write(ctx, cm, next)
}

// Reserve atomically charges a new hold to the given queue and shared pool
// caps. The caller supplies the caps for this scheduling evaluation; queue
// usage follows the queue UID, and pool usage includes all outstanding holds.
// An ErrConflict means reload and recompute both the decision and its inputs.
func (s *Store) Reserve(ctx context.Context, from Snapshot, h Hold, queueCap, poolCap api.Resources) (Snapshot, error) {
	cm, state, err := s.current(ctx, from)
	if err != nil {
		return Snapshot{}, err
	}
	if h.NativeJob.UID != "" || h.Pod != (ObjectIdentity{}) || h.Node != (ObjectIdentity{}) ||
		!h.BoundAt.IsZero() || !h.PermittedAt.IsZero() || !h.DrainStartedAt.IsZero() || h.Stop != (StopProof{}) || !h.RetiredAt.IsZero() ||
		h.Report != (AcceptedReport{}) || h.Outcome != (DrainOutcome{}) || h.Manual != (ManualCheckpoint{}) ||
		!validAttempt(AttemptIdentity{Key: h.Key, JobName: h.JobName}) || !h.Queue.valid() || !validFacts(h) ||
		h.Resources.CPUMilli <= 0 || h.Resources.MemoryBytes <= 0 || h.Resources.GPUs < 0 {
		return Snapshot{}, invalid("invalid new reservation for %+v", h.Key)
	}
	if d := state.Decision; d != nil && d.Incoming.Key.JobUID == h.Key.JobUID {
		for _, victim := range d.Victims {
			if _, held := state.Holds[victim.Key]; held {
				return Snapshot{}, ErrBudget
			}
		}
		if d.Incoming.Key == h.Key && h.Direct != (DirectAdmission{}) {
			return Snapshot{}, invalid("preempting admission cannot carry a direct decision")
		}
	}
	queue, pool := h.Resources, h.Resources
	for _, previous := range state.Holds {
		if previous.Key.JobUID == h.Key.JobUID {
			return Snapshot{}, invalid("job UID %q already has a hold", h.Key.JobUID)
		}
		if previous.Queue.UID == h.Queue.UID {
			if previous.Queue.Name != h.Queue.Name {
				return Snapshot{}, invalid("queue UID %q has inconsistent names", h.Queue.UID)
			}
			queue, err = accounting.Add(queue, previous.Resources)
			if err != nil {
				return Snapshot{}, fmt.Errorf("%w: queue: %v", ErrBudget, err)
			}
		}
		pool, err = accounting.Add(pool, previous.Resources)
		if err != nil {
			return Snapshot{}, fmt.Errorf("%w: pool: %v", ErrBudget, err)
		}
	}
	if !accounting.Fits(queue, queueCap) || !accounting.Fits(pool, poolCap) {
		return Snapshot{}, ErrBudget
	}
	state.Holds[h.Key] = h
	return s.write(ctx, cm, state)
}

func checkTransitions(current, next State) error {
	if err := checkDecisionTransition(current.Decision, next.Decision, next.Holds); err != nil {
		return err
	}
	for key, h := range next.Holds {
		old, found := current.Holds[key]
		if !found {
			return invalid("attempt %+v must be added with Reserve", key)
		}
		if h.JobName != old.JobName || h.Queue != old.Queue || h.Resources != old.Resources || !h.ReservedAt.Equal(old.ReservedAt) ||
			h.EffectivePriority != old.EffectivePriority || h.Direct != old.Direct ||
			(old.NativeJob.Name != "" && old.NativeJob.Name != h.NativeJob.Name) ||
			(old.NativeJob.UID != "" && old.NativeJob.UID != h.NativeJob.UID) ||
			(old.Pod.UID != "" && old.Pod != h.Pod) || (old.Node.UID != "" && old.Node != h.Node) ||
			!unchangedTime(old.BoundAt, h.BoundAt) || !unchangedTime(old.PermittedAt, h.PermittedAt) ||
			(old.Stop.Kind != "" && (old.Stop.Kind != h.Stop.Kind || !old.Stop.At.Equal(h.Stop.At))) ||
			!unchangedTime(old.DrainStartedAt, h.DrainStartedAt) || !unchangedTime(old.RetiredAt, h.RetiredAt) {
			return invalid("attempt %+v rewrites immutable identity or execution facts", key)
		}
		if old.Outcome != (DrainOutcome{}) && old.Outcome != h.Outcome {
			return invalid("attempt %+v rewrites a durable retirement outcome", key)
		}
		if h.Report != old.Report && !reportAdvances(old.Report, h.Report) {
			return invalid("attempt %+v rewrites accepted telemetry", key)
		}
		if !h.DrainStartedAt.IsZero() && old.PermittedAt.IsZero() && !h.PermittedAt.IsZero() {
			return invalid("attempt %+v cannot be permitted after or with drain intent", key)
		}
		if old.Stop.Kind != "" && (old.NativeJob != h.NativeJob || old.Pod != h.Pod || old.Node != h.Node || !old.PermittedAt.Equal(h.PermittedAt)) {
			return invalid("attempt %+v cannot extend execution after a verified stop", key)
		}
	}
	for key, old := range current.Holds {
		if _, found := next.Holds[key]; !found && old.RetiredAt.IsZero() {
			return invalid("attempt %+v cannot be released before recording verified stop and retirement", key)
		}
	}
	return nil
}

func checkDecisionTransition(old, next *Decision, holds map[AttemptKey]Hold) error {
	switch {
	case old == nil && next == nil:
	case old == nil:
		if next.Phase != DecisionGrace {
			return invalid("new preemption must persist grace before stop")
		}
	case next == nil:
		if old.Phase == DecisionStop {
			for _, victim := range old.Victims {
				if _, held := holds[victim.Key]; held {
					return invalid("cannot abandon authorized drain of %+v", victim.Key)
				}
			}
		}
	default:
		copy := *next
		copy.Phase = old.Phase
		if !reflect.DeepEqual(*old, copy) || (old.Phase == DecisionStop && next.Phase != DecisionStop) {
			return invalid("cannot rewrite a persisted preemption decision")
		}
	}
	return nil
}

func reportAdvances(old, next AcceptedReport) bool {
	oldVersion, version := old.Checkpoint, next.Checkpoint
	return next.Seq > old.Seq && !next.AcceptedAt.Before(old.AcceptedAt) &&
		(old.SourceUID == "" || old.SourceUID == next.SourceUID) &&
		next.Step >= old.Step && next.ActiveMillis >= old.ActiveMillis &&
		((version == oldVersion && next.CheckpointAcceptedAt.Equal(old.CheckpointAcceptedAt)) ||
			(version.Sequence > oldVersion.Sequence && version.Step >= oldVersion.Step &&
				version.ActiveMillis >= oldVersion.ActiveMillis && next.CheckpointAcceptedAt.Equal(next.AcceptedAt)))
}

func pristine(cm *corev1.ConfigMap) bool {
	_, hasDigest := cm.Annotations[stateDigestAnnotation]
	return !hasDigest && len(cm.Data) == 0 && len(cm.BinaryData) == 0
}

func unchangedTime(old, next time.Time) bool { return old.IsZero() || old.Equal(next) }

func (s *Store) get(ctx context.Context) (*corev1.ConfigMap, error) {
	cm := &corev1.ConfigMap{}
	if err := s.client.Get(ctx, s.key, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, invalid("ledger ConfigMap %s is missing", s.key)
		}
		return nil, fmt.Errorf("get ledger ConfigMap %s: %w", s.key, err)
	}
	if cm.UID != s.uid || cm.ResourceVersion == "" || cm.DeletionTimestamp != nil {
		return nil, invalid("ledger ConfigMap %s replaced or being deleted", s.key)
	}
	return cm, nil
}

func (s *Store) current(ctx context.Context, from Snapshot) (*corev1.ConfigMap, State, error) {
	cm, err := s.get(ctx)
	if err != nil {
		return nil, State{}, err
	}
	state, err := s.readState(cm)
	if err != nil {
		return nil, State{}, err
	}
	writer := s.writerEpoch.Load()
	// Loading a snapshot can refresh a CAS token but cannot acquire leadership.
	if writer == nil || *writer != state.Epoch ||
		from.token != (token{uid: cm.UID, version: cm.ResourceVersion, epoch: state.Epoch}) ||
		from.ResourceVersion != cm.ResourceVersion || from.State.Epoch != state.Epoch {
		return nil, State{}, ErrConflict
	}
	return cm, state, nil
}

func (s *Store) write(ctx context.Context, cm *corev1.ConfigMap, state State) (Snapshot, error) {
	if err := validate(state); err != nil {
		return Snapshot{}, err
	}
	data, err := encode(cm.UID, s.identityUID, state)
	if err != nil {
		return Snapshot{}, err
	}
	if cm.Data == nil {
		cm.Data = make(map[string]string, 1)
	}
	cm.Data[stateKey] = string(data)
	if cm.Annotations == nil {
		cm.Annotations = make(map[string]string, 1)
	}
	cm.Annotations[stateDigestAnnotation] = stateDigest(data)
	// cm is the live object, including its UID and exact resourceVersion.
	if err := s.client.Update(ctx, cm); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return Snapshot{}, fmt.Errorf("%w: %v", ErrConflict, err)
		}
		return Snapshot{}, fmt.Errorf("write ledger ConfigMap %s: %w", s.key, err)
	}
	// Return the persisted state, not the caller's mutable map or decision.
	stored, err := s.readState(cm)
	if err != nil {
		return Snapshot{}, err
	}
	return snapshot(cm, stored), nil
}

func (s *Store) readState(cm *corev1.ConfigMap) (State, error) {
	raw := cm.Data[stateKey]
	if len(raw) == 0 || len(raw) > maxStateBytes {
		return State{}, invalid("missing or oversized state.json")
	}
	data := []byte(raw)
	if cm.Annotations[stateDigestAnnotation] != stateDigest(data) {
		return State{}, invalid("state.json does not match the current ledger digest")
	}
	return decode(cm.UID, s.identityUID, data)
}

func stateDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func snapshot(cm *corev1.ConfigMap, state State) Snapshot {
	return Snapshot{ResourceVersion: cm.ResourceVersion, State: state, token: token{
		uid: cm.UID, version: cm.ResourceVersion, epoch: state.Epoch,
	}}
}

func checkBootstrap(ctx context.Context, live client.Client, ns string) error {
	namespace := client.InNamespace(ns)
	var jobs batchv1.JobList
	if err := live.List(ctx, &jobs, namespace); err != nil {
		return fmt.Errorf("list native Jobs for ledger bootstrap: %w", err)
	}
	for i := range jobs.Items {
		if managed(&jobs.Items[i]) || jobs.Items[i].Spec.Template.Labels[ManagedLabel] == "true" {
			return invalid("managed native Job %s exists", jobs.Items[i].Name)
		}
	}
	var pods corev1.PodList
	if err := live.List(ctx, &pods, namespace); err != nil {
		return fmt.Errorf("list Pods for ledger bootstrap: %w", err)
	}
	for i := range pods.Items {
		if managed(&pods.Items[i]) {
			return invalid("managed Pod %s exists", pods.Items[i].Name)
		}
	}
	var training api.TrainingJobList
	if err := live.List(ctx, &training, namespace); err != nil {
		return fmt.Errorf("list TrainingJobs for ledger bootstrap: %w", err)
	}
	for i := range training.Items {
		job := &training.Items[i]
		if job.Status.Attempt != nil {
			return invalid("TrainingJob %s already has managed execution history", job.Name)
		}
		switch job.Status.Phase {
		case api.PhaseAdmitted, api.PhaseRunning, api.PhasePreempting:
			return invalid("TrainingJob %s has active execution status", job.Name)
		}
	}
	return nil
}

func managed(o metav1.Object) bool {
	if o.GetLabels()[ManagedLabel] == "true" {
		return true
	}
	for _, owner := range o.GetOwnerReferences() {
		group, _, _ := strings.Cut(owner.APIVersion, "/")
		if group == api.GroupVersion.Group && owner.Kind == "TrainingJob" {
			return true
		}
	}
	return false
}
