package controller

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"
	strictjson "sigs.k8s.io/json"
)

// ReportState is the monotonic high-water mark for one attempt. A claimed
// acknowledgement is not authority; only the controller can corroborate it.
type ReportState struct {
	Report ledger.AcceptedReport
}

type wireReport struct {
	AttemptID         string                    `json:"attemptId"`
	Seq               int64                     `json:"seq"`
	CheckpointCapable *bool                     `json:"checkpointCapable"`
	ActiveMillis      *int64                    `json:"activeMillis"`
	Step              *int64                    `json:"step"`
	RestoreMillis     *int64                    `json:"restoreMillis"`
	Commit            json.RawMessage           `json:"checkpoint"`
	Checkpoint        *ledger.CheckpointVersion `json:"-"`
	AckRequestID      string                    `json:"ackRequestId"`
}

func parseReport(raw []byte, key ledger.AttemptKey) (wireReport, bool) {
	var w wireReport
	issues, err := strictjson.UnmarshalStrict(raw, &w)
	if err != nil || len(issues) != 0 || w.AttemptID != execution.AttemptID(key) || w.Seq <= 0 ||
		w.CheckpointCapable == nil || w.ActiveMillis == nil || w.Step == nil || w.RestoreMillis == nil ||
		*w.Step < 0 || !validMillis(*w.ActiveMillis) || !validMillis(*w.RestoreMillis) {
		return w, false
	}
	if len(w.Commit) > 0 && string(w.Commit) != "null" {
		var fields struct {
			Attempt      *int64 `json:"attempt"`
			Sequence     *int64 `json:"sequence"`
			Step         *int64 `json:"step"`
			ActiveMillis *int64 `json:"activeMillis"`
			WriteMillis  *int64 `json:"writeMillis"`
		}
		issues, err := strictjson.UnmarshalStrict(w.Commit, &fields)
		if err != nil || len(issues) != 0 || fields.Attempt == nil || fields.Sequence == nil || fields.Step == nil ||
			fields.ActiveMillis == nil || fields.WriteMillis == nil || *fields.Attempt != key.Number || *fields.Sequence <= 0 ||
			*fields.Step < 0 || *fields.Step > *w.Step || *fields.ActiveMillis < 0 || *fields.ActiveMillis > *w.ActiveMillis || !validMillis(*fields.WriteMillis) {
			return w, false
		}
		w.Checkpoint = &ledger.CheckpointVersion{Attempt: *fields.Attempt, Sequence: *fields.Sequence, Step: *fields.Step,
			ActiveMillis: *fields.ActiveMillis, WriteMillis: *fields.WriteMillis}
	}
	return w, true
}

func validMillis(ms int64) bool { return ms >= 0 && ms <= math.MaxInt64/int64(time.Millisecond) }

// AcceptReport never advances the clock for the same sequence, nor forgets a
// previously reported durable version if a later report omits the checkpoint.
func AcceptReport(current ReportState, raw []byte, attempt ledger.AttemptKey, receivedAt time.Time) (ReportState, bool) {
	w, ok := parseReport(raw, attempt)
	if !ok {
		return current, false
	}
	return acceptParsed(current, w, receivedAt)
}

func acceptParsed(current ReportState, w wireReport, receivedAt time.Time) (ReportState, bool) {
	r := current.Report
	if w.Seq <= r.Seq || *w.Step < r.Step || *w.ActiveMillis < r.ActiveMillis || receivedAt.IsZero() || receivedAt.Before(r.AcceptedAt) {
		return current, false
	}
	if v := w.Checkpoint; v != nil {
		old := r.Checkpoint
		if v.Sequence < old.Sequence || v.Sequence == old.Sequence && *v != old || v.Step < old.Step || v.ActiveMillis < old.ActiveMillis {
			return current, false
		}
		if v.Sequence > old.Sequence {
			r.Checkpoint, r.CheckpointAcceptedAt = *v, receivedAt.UTC()
		}
	}
	r.Seq, r.AcceptedAt = w.Seq, receivedAt.UTC()
	r.Step, r.ActiveMillis, r.RestoreMillis, r.CheckpointCapable = *w.Step, *w.ActiveMillis, *w.RestoreMillis, *w.CheckpointCapable
	r.AckRequestID, r.AckControlUID = "", ""
	return ReportState{Report: r}, true
}

// ingestTelemetry batches independent high-water marks into one ledger CAS.
// A restart sees the original sequence and first acceptance time, not a
// freshly timestamped copy of whatever the old worker last wrote.
func (s *Scheduler) ingestTelemetry(ctx context.Context, snap ledger.Snapshot) (ledger.Snapshot, error) {
	changed := false
	for key, hold := range snap.State.Holds {
		if hold.PermittedAt.IsZero() || !hold.DrainStartedAt.IsZero() || isStopVictim(snap.State.Decision, key) {
			continue
		}
		sample, err := s.attempts.ReadReport(ctx, key)
		if errors.Is(err, execution.ErrUnauthorized) {
			continue
		}
		if err != nil {
			return snap, err
		}
		if sample.Request != nil && snap.State.Decision == nil {
			// An abort may have been committed just before a leader lost
			// authority. Retract its obsolete request on the new tenure too.
			if err := s.attempts.SyncCheckpointRequest(ctx, key, s.now()); err != nil && !errors.Is(err, execution.ErrUnauthorized) {
				return snap, err
			}
		}
		if sample.ReportUID == "" || hold.Report.SourceUID != "" && hold.Report.SourceUID != sample.ReportUID {
			continue
		}
		w, ok := parseReport([]byte(sample.Raw), key)
		if !ok {
			continue
		}
		received := s.now().UTC()
		if received.Before(hold.PermittedAt) {
			continue
		}
		accepted, ok := acceptParsed(ReportState{Report: hold.Report}, w, received)
		if !ok {
			continue
		}
		next := accepted.Report
		next.SourceUID = sample.ReportUID
		if d := snap.State.Decision; d != nil && d.Phase == ledger.DecisionGrace && ackMatches(d, sample, w, received) {
			for i, victim := range d.Victims {
				if victim.Key == key && w.Checkpoint.Sequence > d.Baselines[i] &&
					(w.Checkpoint.Sequence > hold.Report.Checkpoint.Sequence ||
						hold.Report.AckRequestID == d.ID && hold.Report.AckControlUID == sample.ControlUID) {
					next.AckRequestID, next.AckControlUID = d.ID, sample.ControlUID
					break
				}
			}
		}
		hold.Report = next
		snap.State.Holds[key] = hold
		changed = true
	}
	if changed {
		return s.store.Update(ctx, snap, snap.State)
	}
	return snap, nil
}

func ackMatches(d *ledger.Decision, sample execution.ReportSample, w wireReport, now time.Time) bool {
	return d.Expiry != "" && now.Before(d.Deadline) && sample.ControlUID != "" && sample.Request != nil &&
		sample.Request.ID == d.ID && sample.Request.Deadline.Location() == time.UTC && sample.Request.Deadline.Equal(d.Deadline) &&
		w.AckRequestID == d.ID && w.Checkpoint != nil
}

// currentAck revalidates both objects on consumption. A newer, removed or
// rewritten report can't inherit the previously accepted acknowledgement.
func (s *Scheduler) currentAck(ctx context.Context, d *ledger.Decision, hold ledger.Hold, baseline int64) (bool, error) {
	r := hold.Report
	if r.AckRequestID != d.ID || r.Checkpoint.Sequence <= baseline || !r.AcceptedAt.Before(d.Deadline) {
		return false, nil
	}
	sample, err := s.attempts.ReadReportForAck(ctx, hold.Key)
	if errors.Is(err, execution.ErrUnauthorized) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	w, ok := parseReport([]byte(sample.Raw), hold.Key)
	return ok && ackMatches(d, sample, w, s.now()) && sample.ControlUID == r.AckControlUID && sample.ReportUID == r.SourceUID &&
		w.Seq == r.Seq && *w.Checkpoint == r.Checkpoint && *w.Step == r.Step && *w.ActiveMillis == r.ActiveMillis &&
		*w.RestoreMillis == r.RestoreMillis && *w.CheckpointCapable == r.CheckpointCapable, nil
}
