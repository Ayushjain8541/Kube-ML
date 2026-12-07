package controller_test

import (
	"testing"
	"time"

	"kubeml.dev/scheduler/internal/controller"
	"kubeml.dev/scheduler/internal/ledger"
)

func TestReportSequenceProgressAndCheckpointAreMonotonic(t *testing.T) {
	key := ledger.AttemptKey{JobUID: "training", Number: 2}
	at := time.Date(2026, 12, 7, 1, 2, 3, 456, time.UTC)
	first := []byte(`{"attemptId":"training/2","seq":4,"checkpointCapable":true,"activeMillis":2000,"step":6,"restoreMillis":1,"checkpoint":{"attempt":2,"sequence":3,"step":5,"activeMillis":1800,"writeMillis":10}}`)
	state, accepted := controller.AcceptReport(controller.ReportState{}, first, key, at)
	if !accepted || state.Report.Step != 6 || !state.Report.AcceptedAt.Equal(at) || !state.Report.CheckpointAcceptedAt.Equal(at) {
		t.Fatalf("valid report did not establish progress and commit evidence: %+v, %v", state, accepted)
	}
	for _, tc := range []struct{ name, raw string }{
		{"sequence replay", `{"attemptId":"training/2","seq":4,"checkpointCapable":true,"activeMillis":3100,"step":7,"restoreMillis":1}`},
		{"step regression", `{"attemptId":"training/2","seq":5,"checkpointCapable":true,"activeMillis":3100,"step":4,"restoreMillis":1}`},
		{"active regression", `{"attemptId":"training/2","seq":5,"checkpointCapable":true,"activeMillis":1000,"step":7,"restoreMillis":1}`},
		{"rewritten immutable checkpoint", `{"attemptId":"training/2","seq":5,"checkpointCapable":true,"activeMillis":2500,"step":7,"restoreMillis":1,"checkpoint":{"attempt":2,"sequence":3,"step":6,"activeMillis":1900,"writeMillis":10}}`},
		{"foreign version", `{"attemptId":"training/2","seq":5,"checkpointCapable":true,"activeMillis":2500,"step":7,"restoreMillis":1,"checkpoint":{"attempt":1,"sequence":4,"step":6,"activeMillis":1900,"writeMillis":10}}`},
		{"missing progress", `{"attemptId":"training/2","seq":5,"checkpointCapable":true,"activeMillis":2500,"restoreMillis":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next, ok := controller.AcceptReport(state, []byte(tc.raw), key, at.Add(time.Hour))
			if ok || next != state {
				t.Fatalf("invalid report altered accepted state: %+v", next)
			}
		})
	}
	next, ok := controller.AcceptReport(state, []byte(`{"attemptId":"training/2","seq":5,"checkpointCapable":true,"activeMillis":3100,"step":7,"restoreMillis":1}`), key, at.Add(time.Minute))
	if !ok || next.Report.Step != 7 || next.Report.Checkpoint.Sequence != 3 || !next.Report.CheckpointAcceptedAt.Equal(at) {
		t.Fatalf("progress-only report erased the durable checkpoint: %+v", next)
	}
}
