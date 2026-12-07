//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"testing"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"
)

func TestKindRestartAndForcedExit(t *testing.T) {
	h := install(t, 1000, 2)
	h.queue(1000, api.PolicyCheckpointAware, 5, 8)
	// Attempt 1 waits after reporting a durable step 5. The fixture converts
	// the real container TERM into SIGKILL of the trainer, not a clean save.
	low := h.torch("interrupted", 0, 1000, 15, "1:5", true)
	h.submit(low)
	first := h.atCheckpoint(low.Name, 1, 5)
	unpin := h.pinJob(first)
	high := h.torch("incoming", 100, 1000, 2, "", false)
	h.submit(high)
	grace := h.decision(ledger.DecisionGrace)
	h.checkDecision(grace, first, high.Name)
	h.noAdmission(high.Name)
	stop := h.decision(ledger.DecisionStop)
	if stop.ID != grace.ID {
		t.Fatalf("decision changed from %s to %s before drain", grace.ID, stop.ID)
	}
	h.exitCode(first, 137)
	old := h.leader()
	h.saveLogs(old, "leader-before-replacement.log")
	epoch := h.state().Epoch.Number
	h.replaceLeader(old, epoch)
	recovered := h.decision(ledger.DecisionStop)
	if recovered.ID != stop.ID || recovered.Incoming != stop.Incoming {
		t.Fatalf("replacement lost the in-flight STOP: before=%+v after=%+v", stop, recovered)
	}
	h.noAdmission(high.Name)
	h.waitPodGone(first)
	unpin()
	h.phase(high.Name, api.PhaseSucceeded)
	finished := h.phase(low.Name, api.PhaseSucceeded)
	h.assertAttempts(low.Name, 2)
	h.assertAttempts(high.Name, 1)
	h.noOverlap(first, high.Name, 1)
	h.noOverlap(first, low.Name, 2)
	trace := h.trace(finished)
	h.exactRestore(trace, 2, 5)
	h.assertUpdates(trace, 1, 1, 5)
	h.assertUpdates(trace, 2, 6, 15)
	incoming := h.job(high.Name)
	h.verifyRestartHistory(h.emptyLedger(),
		ledger.AttemptKey{JobUID: first.trainingUID, Number: 1},
		ledger.AttemptKey{JobUID: incoming.UID, Number: 1},
		ledger.AttemptKey{JobUID: finished.UID, Number: 2})
}

func TestKindCorruptCheckpoint(t *testing.T) {
	h := install(t, 1000, 1)
	h.queue(1000, api.PolicyFIFO, 0, 8)
	for _, allow := range []bool{false, true} {
		name := "strict"
		if allow {
			name = "fallback"
		}
		t.Run(name, func(t *testing.T) {
			h := h.forTest(t)
			job := h.torch(name, 0, 1000, 15, "1:10", false)
			job.Spec.MaxCrashRetries = 1
			job.Spec.Checkpoint.AllowOlderFallback = allow && os.Getenv("NEGATIVE_CONTROL") != "disable-fallback"
			h.submit(job)
			first := h.atCheckpoint(name, 1, 10)
			// Corrupt only the published payload of version 1/2; version 1/1
			// must remain intact. The barrier makes the corrupt bytes the last
			// write before SIGKILL, so no clean checkpoint can mask the fault.
			h.exec(first.pod, "python", "-c", `from pathlib import Path
import json, os
root = Path('/checkpoints') / os.environ['KUBEML_JOB_UID']
assert [json.loads((root / v / 'manifest.json').read_text())['step'] for v in ('1-1', '1-2')] == [5, 10]
with (root / '1-2' / 'training.pt').open('wb') as f:
    f.write(b'corrupt checkpoint\n')
    f.flush()
    os.fsync(f.fileno())`)
			h.killTrainer(first)
			h.exitCode(first, 137)
			final := h.waitJob("terminal restore result for "+name, name, func(j *api.TrainingJob) bool {
				return j.Status.Phase == api.PhaseSucceeded || j.Status.Phase == api.PhaseFailed
			})
			second := h.observedAttempt(final, 2)
			trace := h.trace(final)
			if allow {
				// Keep this expectation enabled in the negative control. A
				// setup crash is not evidence that the test catches the mutant.
				if final.Status.Phase != api.PhaseSucceeded || !hasEvent(trace, 2, "restore", 5) {
					t.Fatalf("fallback restore assertion: expected previous checkpoint step 5 and Succeeded; got %s, exit=%s, trace:\n%s", final.Status.Phase, h.exitSummary(second), trace)
				}
				h.exactRestore(trace, 2, 5)
				h.assertUpdates(trace, 2, 6, 15)
			} else {
				h.exitCode(second, 42)
				if final.Status.Phase != api.PhaseFailed || final.Status.Attempt.OutcomeReason != "RestoreFailed" || len(events(trace, 2, "update")) != 0 {
					t.Fatalf("strict corruption must fail before any optimizer update: %+v\n%s", final.Status, trace)
				}
			}
			h.assertAttempts(name, 2)
			h.retired(first)
			h.retired(second)
			t.Log(fmt.Sprintf("%s: %s, %s", name, final.Status.Phase, h.exitSummary(second)))
		})
	}
}
