// Package ledger persists the authority for admissions and execution holds.
package ledger

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/accounting"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	strictjson "sigs.k8s.io/json"
)

const (
	SchemaVersion = 1
	// Leave room below the ConfigMap limit and bound read/decode work.
	maxStateBytes = 896 << 10
)

var (
	// ErrConflict requires reloading and recomputing, never applying a stale decision.
	ErrConflict     = errors.New("ledger write conflict")
	ErrInvalidState = errors.New("invalid admission ledger state")
	ErrBudget       = errors.New("admission exceeds budget")
)

type AttemptKey struct {
	JobUID types.UID `json:"jobUID"`
	Number int64     `json:"number"`
}

type AttemptIdentity struct {
	Key     AttemptKey `json:"key"`
	JobName string     `json:"jobName"`
}

type ObjectIdentity struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid,omitempty"`
}

type Epoch struct {
	Number int64  `json:"number"`
	Leader string `json:"leader"`
}

type StopKind string

const (
	StopNeverPermitted StopKind = "NEVER_PERMITTED"
	StopPodTerminal    StopKind = "POD_TERMINAL"
	StopNodeFenced     StopKind = "NODE_FENCED"
)

// StopProof is an attestation from the execution controller about this hold's
// immutable Pod/Node identity. A missing object or an expired lease is not proof.
type StopProof struct {
	Kind StopKind  `json:"kind"`
	At   time.Time `json:"at"`
}

// DrainOutcome is chosen before any independent stop effect. A later writer
// can finish the same retirement even after the source Pod/Job is gone.
type DrainOutcome struct {
	Phase  api.Phase `json:"phase"`
	Reason string    `json:"reason"`
}

// ManualCheckpoint belongs to this held attempt and one Suspend generation.
// A blocked intent remembers its checkpoint high-water mark without leaving
// a request published.
type ManualCheckpoint struct {
	ID         string    `json:"id"`
	Generation int64     `json:"generation"`
	Deadline   time.Time `json:"deadline"`
	Baseline   int64     `json:"baseline"`
	Blocked    bool      `json:"blocked,omitempty"`
}

// DirectAdmission is the policy choice charged atomically with a direct hold.
// Its exact identity is the containing AttemptKey.
type DirectAdmission struct {
	Policy api.Policy `json:"policy"`
	Reason string     `json:"reason"`
}

type Hold struct {
	Key               AttemptKey     `json:"key"`
	JobName           string         `json:"jobName"`
	Queue             ObjectIdentity `json:"queue"`
	Resources         api.Resources  `json:"resources"`
	EffectivePriority int64          `json:"effectivePriority,omitempty"`
	// NativeJob.Name can precede creation; its UID is recorded once observed.
	NativeJob   ObjectIdentity `json:"nativeJob,omitzero"`
	Pod         ObjectIdentity `json:"pod,omitzero"`
	Node        ObjectIdentity `json:"node,omitzero"`
	ReservedAt  time.Time      `json:"reservedAt"`
	BoundAt     time.Time      `json:"boundAt,omitzero"`
	PermittedAt time.Time      `json:"permittedAt,omitzero"`
	// DrainStartedAt is standalone stop intent, not termination proof.
	DrainStartedAt time.Time `json:"drainStartedAt,omitzero"`
	Stop           StopProof `json:"stop,omitzero"`
	// RetiredAt attests that the native Job and all its owned pods are gone.
	RetiredAt      time.Time        `json:"retiredAt,omitzero"`
	RetryNotBefore time.Time        `json:"retryNotBefore,omitzero"`
	CooldownUntil  time.Time        `json:"cooldownUntil,omitzero"`
	Report         AcceptedReport   `json:"report,omitzero"`
	Outcome        DrainOutcome     `json:"outcome,omitzero"`
	Manual         ManualCheckpoint `json:"manual,omitzero"`
	Direct         DirectAdmission  `json:"direct,omitzero"`
}

// CheckpointVersion is the immutable commit described by the worker report.
// Sequence is scoped to the receiving hold's attempt.
type CheckpointVersion struct {
	Attempt      int64 `json:"attempt"`
	Sequence     int64 `json:"sequence"`
	Step         int64 `json:"step"`
	ActiveMillis int64 `json:"activeMillis"`
	WriteMillis  int64 `json:"writeMillis"`
}

// AcceptedReport is scoped to the exact held Pod, which cannot change once
// selected. The original times and high-water mark survive a writer change.
type AcceptedReport struct {
	SourceUID            types.UID         `json:"sourceUID"`
	SourceVersion        string            `json:"sourceVersion"`
	Seq                  int64             `json:"seq"`
	AcceptedAt           time.Time         `json:"acceptedAt"`
	CheckpointCapable    bool              `json:"checkpointCapable"`
	ActiveMillis         int64             `json:"activeMillis"`
	Step                 int64             `json:"step"`
	RestoreMillis        int64             `json:"restoreMillis"`
	Checkpoint           CheckpointVersion `json:"checkpoint,omitzero"`
	CheckpointAcceptedAt time.Time         `json:"checkpointAcceptedAt,omitzero"`
	AckRequestID         string            `json:"ackRequestID,omitempty"`
	AckControlUID        types.UID         `json:"ackControlUID,omitempty"`
	AckControlVersion    string            `json:"ackControlVersion,omitempty"`
}

type DecisionPhase string

const (
	DecisionGrace DecisionPhase = "GRACE"
	DecisionStop  DecisionPhase = "STOP"
)

type Decision struct {
	ID                 string            `json:"id"`
	Incoming           AttemptIdentity   `json:"incoming"`
	Victims            []AttemptIdentity `json:"victims"`
	Phase              DecisionPhase     `json:"phase"`
	Deadline           time.Time         `json:"deadline"`
	Reason             string            `json:"reason"`
	Queue              ObjectIdentity    `json:"queue"`
	IncomingGeneration int64             `json:"incomingGeneration"`
	QueueGeneration    int64             `json:"queueGeneration"`
	// Baselines retain the last accepted checkpoint sequence per victim, in
	// Victims order. An empty expiry denotes immediate mode.
	Baselines       []int64                  `json:"baselines"`
	Expiry          api.GraceExpiry          `json:"expiry,omitempty"`
	CooldownSeconds int32                    `json:"cooldownSeconds,omitempty"`
	Policy          api.Policy               `json:"policy"`
	Cost            api.SchedulingCostStatus `json:"cost"`
	CostFallback    bool                     `json:"costFallback,omitempty"`
	// StartedAt anchors grace metrics across leaders. Older ledgers may omit it.
	StartedAt time.Time `json:"startedAt,omitzero"`
}

type State struct {
	SchemaVersion int
	Epoch         Epoch
	Holds         map[AttemptKey]Hold
	Decision      *Decision
}

// wireState binds the persisted payload to its pre-created ConfigMap. A slice
// keeps structured attempt identities in the JSON, with no string key grammar.
type wireState[H any] struct {
	SchemaVersion int       `json:"schemaVersion"`
	LedgerUID     types.UID `json:"ledgerUID"`
	IdentityUID   types.UID `json:"identityUID,omitempty"`
	Epoch         Epoch     `json:"epoch"`
	Holds         []H       `json:"holds"`
	Decision      *Decision `json:"decision,omitempty"`
}

// Shadow Hold.Resources on decode to distinguish an absent/null component
// from an explicit zero, notably for the GPU count.
type decodedHold struct {
	Hold
	Resources struct {
		CPUMilli    *int64 `json:"cpuMilli"`
		MemoryBytes *int64 `json:"memoryBytes"`
		GPUs        *int64 `json:"gpus"`
	} `json:"resources"`
}

func encode(uid, identityUID types.UID, state State) ([]byte, error) {
	w := wireState[Hold]{SchemaVersion: state.SchemaVersion, LedgerUID: uid, IdentityUID: identityUID, Epoch: state.Epoch,
		Holds: make([]Hold, 0, len(state.Holds)), Decision: state.Decision}
	for _, h := range state.Holds {
		w.Holds = append(w.Holds, h)
	}
	slices.SortFunc(w.Holds, func(a, b Hold) int {
		// A valid state has only one hold per TrainingJob UID.
		return strings.Compare(string(a.Key.JobUID), string(b.Key.JobUID))
	})
	data, err := json.Marshal(w)
	if err != nil {
		return nil, invalid("encode: %v", err)
	}
	if len(data) > maxStateBytes {
		return nil, invalid("state exceeds %d bytes", maxStateBytes)
	}
	return data, nil
}

func decode(uid, identityUID types.UID, data []byte) (State, error) {
	var w wireState[decodedHold]
	issues, err := strictjson.UnmarshalStrict(data, &w)
	if err != nil || len(issues) != 0 {
		return State{}, invalid("decode: %v", errors.Join(append(issues, err)...))
	}
	if w.LedgerUID != uid || w.Holds == nil {
		return State{}, invalid("missing holds or mismatched ConfigMap UID")
	}
	if w.IdentityUID != identityUID {
		return State{}, invalid("persisted ledger points to a different provisioning binding")
	}
	s := State{SchemaVersion: w.SchemaVersion, Epoch: w.Epoch, Holds: make(map[AttemptKey]Hold, len(w.Holds)), Decision: w.Decision}
	for _, entry := range w.Holds {
		h, r := entry.Hold, entry.Resources
		if r.CPUMilli == nil || r.MemoryBytes == nil || r.GPUs == nil {
			return State{}, invalid("missing or null resource component for attempt %+v", h.Key)
		}
		h.Resources = api.Resources{CPUMilli: *r.CPUMilli, MemoryBytes: *r.MemoryBytes, GPUs: *r.GPUs}
		if _, found := s.Holds[h.Key]; found {
			return State{}, invalid("duplicate attempt %+v", h.Key)
		}
		s.Holds[h.Key] = h
	}
	return s, validate(s)
}

func validate(s State) error {
	if s.SchemaVersion != SchemaVersion || s.Epoch.Number < 1 || strings.TrimSpace(s.Epoch.Leader) == "" || s.Holds == nil {
		return invalid("unknown schema or missing epoch/holds")
	}
	jobs := make(map[types.UID]struct{}, len(s.Holds))
	queues := make(map[types.UID]string)
	var pool api.Resources
	for key, h := range s.Holds {
		if key != h.Key || !validAttempt(AttemptIdentity{Key: key, JobName: h.JobName}) || !h.Queue.valid() {
			return invalid("missing or inconsistent job/queue identity for attempt %+v", key)
		}
		if _, found := jobs[key.JobUID]; found {
			return invalid("multiple live attempts for job UID %q", key.JobUID)
		}
		jobs[key.JobUID] = struct{}{}
		if name, found := queues[h.Queue.UID]; found && name != h.Queue.Name {
			return invalid("queue UID %q has inconsistent names", h.Queue.UID)
		}
		queues[h.Queue.UID] = h.Queue.Name
		if h.Resources.CPUMilli <= 0 || h.Resources.MemoryBytes <= 0 || !validFacts(h) {
			return invalid("invalid resources or execution facts for attempt %+v", key)
		}
		var err error
		pool, err = accounting.Add(pool, h.Resources)
		if err != nil {
			return invalid("hold sum: %v", err)
		}
	}
	if d := s.Decision; d != nil {
		if strings.TrimSpace(d.ID) == "" || strings.TrimSpace(d.Reason) == "" || d.Deadline.IsZero() ||
			(!d.StartedAt.IsZero() && d.StartedAt.After(d.Deadline)) ||
			(d.Phase != DecisionGrace && d.Phase != DecisionStop) || !validAttempt(d.Incoming) || !d.Queue.valid() ||
			d.IncomingGeneration <= 0 || d.QueueGeneration <= 0 || d.CooldownSeconds < 0 ||
			(d.Policy != api.PolicyPriorityOnly && d.Policy != api.PolicyCheckpointAware) ||
			(d.Expiry != "" && d.Expiry != api.GraceExpiryAbort && d.Expiry != api.GraceExpiryUseLastCommitted) ||
			len(d.Victims) == 0 || len(d.Baselines) != len(d.Victims) {
			return invalid("invalid decision")
		}
		seen := make(map[types.UID]struct{}, len(d.Victims)+1)
		seen[d.Incoming.Key.JobUID] = struct{}{}
		for i, victim := range d.Victims {
			_, duplicate := seen[victim.Key.JobUID]
			if duplicate || !validAttempt(victim) || d.Baselines[i] < 0 {
				return invalid("invalid or duplicate decision victim %+v", victim)
			}
			seen[victim.Key.JobUID] = struct{}{}
			h, held := s.Holds[victim.Key]
			if (d.Phase == DecisionGrace && !held) ||
				(held && (h.JobName != victim.JobName || h.Queue != d.Queue || d.Baselines[i] > h.Report.Checkpoint.Sequence || h.Outcome != (DrainOutcome{}))) {
				return invalid("decision victim does not match the held attempt %+v", victim.Key)
			}
		}
	}
	return nil
}

func validReport(h Hold) bool {
	r, v := h.Report, h.Report.Checkpoint
	if r == (AcceptedReport{}) {
		return true
	}
	return validUID(r.SourceUID) && r.SourceVersion != "" && h.Pod.UID != "" && !h.PermittedAt.IsZero() && r.Seq > 0 &&
		!r.AcceptedAt.Before(h.PermittedAt) && r.Step >= 0 && r.ActiveMillis >= 0 && r.RestoreMillis >= 0 &&
		((v == (CheckpointVersion{}) && r.CheckpointAcceptedAt.IsZero()) ||
			(v.Attempt == h.Key.Number && v.Sequence > 0 && v.Step >= 0 && v.Step <= r.Step &&
				v.ActiveMillis >= 0 && v.ActiveMillis <= r.ActiveMillis && v.WriteMillis >= 0 &&
				!r.CheckpointAcceptedAt.Before(h.PermittedAt) && !r.CheckpointAcceptedAt.After(r.AcceptedAt))) &&
		((r.AckRequestID == "" && r.AckControlUID == "" && r.AckControlVersion == "") ||
			(r.AckRequestID != "" && validUID(r.AckControlUID) && r.AckControlVersion != "" && v.Sequence > 0))
}

func validFacts(h Hold) bool {
	if h.ReservedAt.IsZero() || !validReport(h) ||
		(h.NativeJob != (ObjectIdentity{}) && (!validName(h.NativeJob.Name) || (h.NativeJob.UID != "" && !validUID(h.NativeJob.UID)))) ||
		(h.Pod != (ObjectIdentity{}) && (!h.Pod.valid() || h.NativeJob.UID == "")) ||
		(h.Node != (ObjectIdentity{}) && (!h.Node.valid() || h.Pod.UID == "" || h.BoundAt.IsZero())) ||
		(!h.BoundAt.IsZero() && (h.Node.UID == "" || h.BoundAt.Before(h.ReservedAt))) ||
		(!h.PermittedAt.IsZero() && (h.BoundAt.IsZero() || h.PermittedAt.Before(h.BoundAt))) ||
		(!h.DrainStartedAt.IsZero() && (h.DrainStartedAt.Before(h.ReservedAt) || h.DrainStartedAt.Before(h.BoundAt) || h.DrainStartedAt.Before(h.PermittedAt))) {
		return false
	}
	if d := h.Direct; d != (DirectAdmission{}) {
		if (d.Policy != api.PolicyFIFO && d.Policy != api.PolicyPriorityOnly && d.Policy != api.PolicyCheckpointAware) ||
			(d.Reason != "Fits" && d.Reason != "Backfill") {
			return false
		}
	}
	if h.Outcome != (DrainOutcome{}) {
		switch h.Outcome.Phase {
		case api.PhaseQueued, api.PhaseSuspended, api.PhaseFailed, api.PhaseSucceeded, api.PhaseCancelled:
		default:
			return false
		}
		if h.DrainStartedAt.IsZero() || strings.TrimSpace(h.Outcome.Reason) == "" {
			return false
		}
	}
	if m := h.Manual; m != (ManualCheckpoint{}) &&
		(h.PermittedAt.IsZero() || !strings.HasPrefix(m.ID, "manual-") || m.ID == "manual-" ||
			m.Generation < 1 || m.Deadline.IsZero() || m.Baseline < 0 || m.Baseline > h.Report.Checkpoint.Sequence) {
		return false
	}
	if h.Stop.Kind == "" {
		return h.Stop.At.IsZero() && h.RetiredAt.IsZero()
	}
	if h.Stop.At.IsZero() || h.Stop.At.Before(h.ReservedAt) || h.Stop.At.Before(h.BoundAt) || h.Stop.At.Before(h.PermittedAt) || h.Stop.At.Before(h.DrainStartedAt) ||
		(!h.RetiredAt.IsZero() && h.RetiredAt.Before(h.Stop.At)) {
		return false
	}
	switch h.Stop.Kind {
	case StopNeverPermitted:
		return h.PermittedAt.IsZero()
	case StopPodTerminal:
		return h.Pod.UID != ""
	case StopNodeFenced:
		return h.Node.UID != ""
	default:
		return false
	}
}

func validName(name string) bool { return len(validation.IsDNS1123Subdomain(name)) == 0 }
func validUID(uid types.UID) bool {
	return uid != "" && !strings.ContainsFunc(string(uid), unicode.IsSpace)
}
func (i ObjectIdentity) valid() bool { return validName(i.Name) && validUID(i.UID) }
func validAttempt(i AttemptIdentity) bool {
	return validUID(i.Key.JobUID) && i.Key.Number > 0 && validName(i.JobName)
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidState, fmt.Sprintf(format, args...))
}
