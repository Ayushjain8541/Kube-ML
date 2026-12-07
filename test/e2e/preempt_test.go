//go:build e2e

package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"
)

func TestKindPreemptResume(t *testing.T) {
	h := install(t, 1000, 1)
	h.queue(1000, api.PolicyCheckpointAware, 15, 8)
	low := h.torch("low", 0, 1000, 25, "1:5,1:6", false)
	h.submit(low)
	first := h.atCheckpoint(low.Name, 1, 5)
	unpin := h.pinJob(first)
	high := h.torch("high", 100, 1000, 3, "", false)
	h.submit(high)
	grace := h.decision(ledger.DecisionGrace)
	h.checkDecision(grace, first, high.Name)
	h.waitRequest(first, "auto-")
	h.cliDecision(high.Name, grace, "CheckpointGrace")
	h.noAdmission(high.Name)
	h.release(first, 5)
	stop := h.decision(ledger.DecisionStop)
	if stop.ID != grace.ID {
		t.Fatalf("STOP replaced decision %s with %s", grace.ID, stop.ID)
	}
	h.cliDecision(high.Name, stop, "WaitingForDrain")
	h.waitPodGone(first)
	h.noAdmission(high.Name) // This is stronger than waiting only for the worker exit.
	unpin()
	h.phase(high.Name, api.PhaseSucceeded)
	finished := h.phase(low.Name, api.PhaseSucceeded)
	h.retired(first)
	h.assertAttempts(low.Name, 2)
	h.noOverlap(first, high.Name, 1)
	h.noOverlap(first, low.Name, 2)
	trace := h.trace(finished)
	if len(events(trace, 2, "restore")) != 1 || len(events(trace, 1, "commit")) < 2 {
		t.Fatalf("preemption did not acknowledge and resume a durable commit:\n%s", trace)
	}
	restored := events(trace, 2, "restore")[0]
	if !hasEvent(trace, 1, "commit", restored) || restored <= 5 {
		t.Fatalf("restored step %d is not a fresh attempt-1 commit:\n%s", restored, trace)
	}
	h.assertUpdates(trace, 2, restored+1, 25)

	baseline := h.torch("uninterrupted", 0, 1000, 25, "", false)
	h.submit(baseline)
	want := finalDigest(t, h.trace(h.phase(baseline.Name, api.PhaseSucceeded)), 1, 25)
	if got := finalDigest(t, trace, 2, 25); got != want {
		t.Fatalf("resumed and uninterrupted training state differ: %s vs %s", got, want)
	}
}

func finalDigest(t *testing.T, trace string, attempt, step int) string {
	t.Helper()
	prefix := fmt.Sprintf("%d final %d ", attempt, step)
	for line := range strings.SplitSeq(trace, "\n") {
		if digest, ok := strings.CutPrefix(line, prefix); ok && len(digest) == 64 {
			return digest
		}
	}
	t.Fatalf("no final optimizer state for attempt %d step %d:\n%s", attempt, step, trace)
	return ""
}

func TestKindManualLifecycle(t *testing.T) {
	h := install(t, 1000, 2)
	h.queue(1000, api.PolicyFIFO, 15, 8)
	job := h.torch("manual", 0, 1000, 30, "1:5,1:6,2:15", false)
	h.submit(job)
	first := h.atCheckpoint(job.Name, 1, 5)
	h.cliStatus(job.Name, api.DesiredStateRun, api.PhaseRunning, 1)

	request := h.cli("suspend", job.Name)
	if !strings.Contains(request, "desiredState=Suspend") {
		t.Fatalf("CLI did not distinguish suspend intent: %s", request)
	}
	h.waitRequest(first, "manual-")
	h.waitJob("suspend intent observed, checkpoint pending", job.Name, func(j *api.TrainingJob) bool {
		return j.Spec.DesiredState == api.DesiredStateSuspend && j.Status.ObservedGeneration == j.Generation &&
			j.Status.Phase == api.PhaseRunning && j.Status.QueueReason == "CheckpointRequested"
	})
	h.cliStatus(job.Name, api.DesiredStateSuspend, api.PhaseRunning, 1)
	h.release(first, 5)
	suspended := h.phase(job.Name, api.PhaseSuspended)
	h.retired(first)
	h.noHold(suspended.UID)
	h.cliStatus(job.Name, api.DesiredStateSuspend, api.PhaseSuspended, 1)
	if suspended.Status.Attempt.DrainedAt == nil || suspended.Status.LatestCheckpoint.Step <= 5 {
		t.Fatalf("suspend must drain after a fresh checkpoint: %+v", suspended.Status)
	}

	h.cli("resume", job.Name)
	second := h.atCheckpoint(job.Name, 2, 15)
	h.cliStatus(job.Name, api.DesiredStateRun, api.PhaseRunning, 2)
	h.noOverlap(first, job.Name, 2)
	h.cli("cancel", job.Name)
	finished := h.phase(job.Name, api.PhaseCancelled)
	h.retired(second)
	h.noHold(finished.UID)
	h.cliStatus(job.Name, api.DesiredStateCancel, api.PhaseCancelled, 2)
	trace := h.trace(finished)
	h.exactRestore(trace, 2, int(suspended.Status.LatestCheckpoint.Step))
	h.assertAttempts(job.Name, 2)
	h.emptyLedger()
	h.checkLeaderMetrics()

	// A real two-step CPU run of the shipped LoRA example against the same
	// chart, Worker API and POSIX PVC; it uses only synthetic local data.
	lora := h.fixture("lora-cpu", "kubeml-lora:e2e", 0, 1000, []string{"python", "-u", "-c"},
		[]string{`import json, os, runpy
from pathlib import Path
runpy.run_path('/app/train.py', run_name='__main__')
manifest = json.loads((Path('/checkpoints') / os.environ['KUBEML_JOB_UID'] / '1-2' / 'manifest.json').read_text())
assert manifest['step'] == 2 and manifest['files']
Path('/checkpoints/trace').write_text('1 lora 2\n')
`, "--steps", "2", "--checkpoint-every", "1", "--step-delay-ms", "0"})
	h.submit(lora)
	trained := h.phase(lora.Name, api.PhaseSucceeded)
	h.exitCode(h.observedAttempt(trained, 1), 0)
	if text := h.trace(trained); !hasEvent(text, 1, "lora", 2) {
		t.Fatalf("LoRA did not publish a final CPU checkpoint: %s", text)
	}
	h.emptyLedger()
}

func (h *harness) cliStatus(name string, desired api.DesiredState, phase api.Phase, attempt int64) {
	h.t.Helper()
	out := h.cli("status", name, "-o", "json")
	var status struct {
		api.TrainingJobStatus
		DesiredState api.DesiredState
		Generation   int64
	}
	ok(h.t, json.Unmarshal([]byte(out), &status))
	current := h.job(name)
	if status.DesiredState != desired || status.Phase != phase || status.Attempt == nil || status.Attempt.Number != attempt ||
		status.Generation != current.Generation || status.ObservedGeneration != current.Status.ObservedGeneration ||
		status.DesiredState != current.Spec.DesiredState || status.Phase != current.Status.Phase {
		h.t.Fatalf("CLI status did not agree with live intent and observed phase: %s", out)
	}
	h.save(fmt.Sprintf("%s-%s-%s.json", name, desired, phase), []byte(out))
}

func (h *harness) cliDecision(name string, decision *ledger.Decision, reason string) {
	h.t.Helper()
	h.waitJob("decision projection "+reason, name, func(j *api.TrainingJob) bool {
		return j.Status.LastDecision != nil && j.Status.LastDecision.ID == decision.ID && j.Status.QueueReason == reason
	})
	status := h.cli("status", name, "-o", "json")
	var view struct {
		DesiredState api.DesiredState
		QueueReason  string
	}
	ok(h.t, json.Unmarshal([]byte(status), &view))
	out := h.cli("decisions", name, "-o", "json")
	var got api.SchedulingDecisionStatus
	ok(h.t, json.Unmarshal([]byte(out), &got))
	if view.DesiredState != api.DesiredStateRun || view.QueueReason != reason ||
		got.ID != decision.ID || got.Policy != decision.Policy || got.Reason != decision.Reason {
		h.t.Fatalf("CLI status and decision did not reflect durable %s: %s %s", decision.Phase, status, out)
	}
	h.save(name+"-"+string(decision.Phase)+".json", []byte(status))
}

func (h *harness) checkLeaderMetrics() {
	h.t.Helper()
	pod := h.leader()
	if !strings.HasPrefix(h.state().Epoch.Leader, pod+"/") {
		h.t.Fatal("metrics target is not the current ledger writer")
	}
	ctx, cancel := context.WithTimeout(h.ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "kubectl", h.kubectlArgs("port-forward", "--address", "127.0.0.1", "pod/"+pod, ":8080")...)
	out, err := cmd.StdoutPipe()
	ok(h.t, err)
	ok(h.t, cmd.Start())
	ready := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(out)
		for scanner.Scan() {
			if line, ok := strings.CutPrefix(scanner.Text(), "Forwarding from 127.0.0.1:"); ok {
				port, _, _ := strings.Cut(line, " ->")
				ready <- port
			}
		}
		done <- cmd.Wait()
	}()
	var port string
	select {
	case port = <-ready:
	case err := <-done:
		h.t.Fatalf("port-forward to selected leader %s: %v", pod, err)
	case <-ctx.Done():
		h.t.Fatalf("port-forward to selected leader %s did not become ready", pod)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port+"/metrics", nil)
	ok(h.t, err)
	resp, err := (&http.Client{Transport: &http.Transport{Proxy: nil}}).Do(req)
	ok(h.t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	ok(h.t, err)
	h.save("leader-metrics.txt", body)
	if resp.StatusCode != http.StatusOK || h.leader() != pod {
		h.t.Fatalf("leader metrics scrape failed or leadership changed: %s", resp.Status)
	}
	for _, metric := range []string{"kubeml_checkpoint_duration_seconds_count", "kubeml_recovery_duration_seconds_count"} {
		if !strings.Contains(string(body), metric+`{queue="acceptance"} `) ||
			strings.Contains(string(body), metric+`{queue="acceptance"} 0`+"\n") {
			h.t.Fatalf("leader metrics did not observe worker lifecycle: missing nonzero %s", metric)
		}
	}
}
