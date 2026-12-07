package controller

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"
	"kubeml.dev/scheduler/internal/observability"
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
	r.AckRequestID, r.AckControlUID, r.AckControlVersion = "", "", ""
	return ReportState{Report: r}, true
}

// ingestTelemetry batches independent high-water marks into one ledger CAS.
// A restart sees the original sequence and first acceptance time, not a
// freshly timestamped copy of whatever the old worker last wrote.
func (s *Scheduler) ingestTelemetry(ctx context.Context, snap ledger.Snapshot) (ledger.Snapshot, error) {
	changed := false
	type observation struct {
		queue                      observability.QueueKey
		checkpoint, restore        bool
		writeMillis, restoreMillis int64
	}
	var observations []observation
	o := s.lifecycle.observer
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
		next.SourceUID, next.SourceVersion = sample.ReportUID, sample.ReportVersion
		if m := hold.Manual; m.ID != "" && !m.Blocked && ackMatches(m.ID, m.Deadline, sample, w, received) {
			captureAck(&next, hold.Report, sample, m.ID, m.Baseline)
		} else if d := snap.State.Decision; d != nil && d.Phase == ledger.DecisionGrace && d.Expiry != "" && ackMatches(d.ID, d.Deadline, sample, w, received) {
			for i, victim := range d.Victims {
				if victim.Key == key {
					captureAck(&next, hold.Report, sample, d.ID, d.Baselines[i])
					break
				}
			}
		}
		if o != nil {
			checkpoint := next.Checkpoint.Sequence > hold.Report.Checkpoint.Sequence
			// Sequence zero is the controller bootstrap, not a worker report.
			// A verified restore-required control also identifies sub-ms restores.
			restore := hold.Report.Seq == 0 && (next.RestoreMillis > 0 || sample.MustRestore)
			if checkpoint || restore {
				observations = append(observations, observation{observability.QueueKey(hold.Queue), checkpoint, restore, next.Checkpoint.WriteMillis, next.RestoreMillis})
			}
		}
		hold.Report = next
		snap.State.Holds[key] = hold
		changed = true
	}
	if changed {
		next, err := s.store.Update(ctx, snap, snap.State)
		if err == nil {
			for _, x := range observations {
				if x.checkpoint {
					o.metrics.Checkpoint(x.queue, x.writeMillis)
				}
				if x.restore {
					o.metrics.Recovery(x.queue, x.restoreMillis)
				}
			}
		}
		return next, err
	}
	return snap, nil
}

func ackMatches(id string, deadline time.Time, sample execution.ReportSample, w wireReport, now time.Time) bool {
	return now.Before(deadline) && requestMatches(sample, id, deadline) && w.AckRequestID == id && w.Checkpoint != nil
}

func requestMatches(sample execution.ReportSample, id string, deadline time.Time) bool {
	return sample.ControlUID != "" && sample.Request != nil && sample.Request.ID == id &&
		sample.Request.Deadline.Location() == time.UTC && sample.Request.Deadline.Equal(deadline)
}

func captureAck(next *ledger.AcceptedReport, old ledger.AcceptedReport, sample execution.ReportSample, id string, baseline int64) {
	if next.Checkpoint.Sequence > baseline && (next.Checkpoint.Sequence > old.Checkpoint.Sequence ||
		old.AckRequestID == id && old.AckControlUID == sample.ControlUID && old.AckControlVersion == sample.ControlVersion) {
		next.AckRequestID, next.AckControlUID, next.AckControlVersion = id, sample.ControlUID, sample.ControlVersion
	}
}

func corroboratesAck(sample execution.ReportSample, r ledger.AcceptedReport, id string, deadline time.Time) bool {
	return sample.ReportUID == r.SourceUID && sample.ReportVersion == r.SourceVersion &&
		sample.ControlUID == r.AckControlUID && sample.ControlVersion == r.AckControlVersion && requestMatches(sample, id, deadline)
}

func acceptedAck(d *ledger.Decision, hold ledger.Hold, baseline int64) bool {
	r := hold.Report
	return r.AckRequestID == d.ID && r.Checkpoint.Sequence > baseline && r.AcceptedAt.Before(d.Deadline)
}

// currentAcks corroborates the whole set at one observation boundary, not at
// separate points in time per victim. Receipt revisions bind the exact bytes
// that passed telemetry acceptance even if a later write repeats those bytes.
func (s *Scheduler) currentAcks(ctx context.Context, d *ledger.Decision, holds map[ledger.AttemptKey]ledger.Hold) (bool, error) {
	samples, err := s.attempts.ReadAcknowledgementReports(ctx, d, holds)
	if err != nil {
		return false, err
	}
	for _, victim := range d.Victims {
		sample, r := samples[victim.Key], holds[victim.Key].Report
		if !corroboratesAck(sample, r, d.ID, d.Deadline) {
			return false, nil
		}
	}
	return true, nil
}
