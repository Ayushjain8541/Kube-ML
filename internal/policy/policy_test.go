package policy_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"
	"kubeml.dev/scheduler/internal/policy"
)

var now = time.Unix(1000, 0).UTC()

const mib = 1 << 20

func resources(cpu, memoryMiB, gpu int64) api.Resources {
	return api.Resources{CPUMilli: cpu, MemoryBytes: memoryMiB * mib, GPUs: gpu}
}

func queue(uid types.UID, mode api.Policy, free api.Resources) policy.QueueView {
	return policy.QueueView{UID: uid, Free: free, Spec: api.TrainingQueueSpec{
		Policy: mode, Budget: resources(100000, 65536, 100), TelemetryMaxAgeSeconds: 15, RecoveryAllowanceSeconds: 5,
		CPUWeight: 1, GPUWeight: 1,
	}}
}

func job(uid, q types.UID, priority int32, need api.Resources) policy.PendingJob {
	return policy.PendingJob{UID: uid, QueueUID: q, BasePriority: priority, SubmittedAt: now.Add(-time.Minute), Resources: need}
}

func attempt(uid, q types.UID, priority int64, req api.Resources, loss time.Duration) policy.RunningAttempt {
	key := ledger.AttemptKey{JobUID: uid, Number: 2}
	return policy.RunningAttempt{
		Key: key, QueueUID: q, EffectivePriority: priority, Resources: req,
		StartedAt: now.Add(-20 * time.Second), HoldingResources: true, HasCheckpoint: true,
		Report: &policy.AttemptReport{Key: key, AcceptedAt: now, ActiveTime: 10*time.Second + loss, CheckpointActiveTime: 10 * time.Second},
	}
}

func expect(t *testing.T, in policy.Snapshot, incoming types.UID, reason string, victims ...ledger.AttemptKey) policy.Decision {
	t.Helper()
	got := policy.Evaluate(in, now)
	if got.IncomingUID != incoming || got.Reason != reason || !slices.Equal(got.Victims, victims) {
		t.Fatalf("decision = %+v; want incoming %q, reason %q, victims %v", got, incoming, reason, victims)
	}
	return got
}

func TestPoliciesChooseDifferentVictims(t *testing.T) {
	need := resources(1000, 512, 1)
	a := attempt("first", "q", 1, need, 8*time.Second)
	b := attempt("second", "q", 1, need, 2*time.Second)
	in := policy.Snapshot{
		Queues:  []policy.QueueView{queue("q", api.PolicyPriorityOnly, api.Resources{})},
		Pending: []policy.PendingJob{job("incoming", "q", 2, need)}, Running: []policy.RunningAttempt{b, a},
	}
	expect(t, in, "incoming", "PreemptionRequired", a.Key)
	in.Queues[0].Spec.Policy = api.PolicyCheckpointAware
	expect(t, in, "incoming", "PreemptionRequired", b.Key)
	in.Queues[0].Spec.Policy = api.PolicyFIFO
	expect(t, in, "", "QueueBudget")
}

func TestHeterogeneousSetAndQueueBoundary(t *testing.T) {
	need := resources(2000, 1024, 1)
	a := attempt("cpu", "q", 1, resources(900, 512, 0), 8*time.Second)
	b := attempt("gpu", "q", 1, resources(100, 512, 1), 2*time.Second)
	c := attempt("outsider", "other", 0, need, 0)
	in := policy.Snapshot{
		PoolFree: resources(2000, 0, 0), Queues: []policy.QueueView{queue("q", api.PolicyCheckpointAware, resources(1000, 2048, 1))},
		Pending: []policy.PendingJob{job("incoming", "q", 2, need)}, Running: []policy.RunningAttempt{c, b, a},
	}
	expect(t, in, "incoming", "PreemptionRequired", a.Key, b.Key)
}

func TestMissingTelemetryUsesUpperBound(t *testing.T) {
	need := resources(2000, 512, 1)
	in := policy.Snapshot{Queues: []policy.QueueView{queue("q", api.PolicyCheckpointAware, api.Resources{})},
		Pending: []policy.PendingJob{job("incoming", "q", 2, need)}}
	for _, tc := range []string{"missing", "stale", "prior-attempt"} {
		t.Run(tc, func(t *testing.T) {
			a := attempt("victim", "q", 1, need, time.Second)
			switch tc {
			case "missing":
				a.Report = nil
			case "stale":
				a.Report.AcceptedAt = now.Add(-16 * time.Second)
			case "prior-attempt":
				a.Report.Key.Number--
			}
			in.Running = []policy.RunningAttempt{a}
			got := expect(t, in, "incoming", "PreemptionRequired", a.Key)
			if want := (policy.Cost{CPUCoreSeconds: 50, GPUSeconds: 25, UsedFallback: true}); got.Loss != want {
				t.Fatalf("loss = %+v; want %+v", got.Loss, want)
			}
		})
	}
}

func TestFreshLossUsesActiveTimeAndRecovery(t *testing.T) {
	need := resources(1500, 512, 2)
	a := attempt("victim", "q", 1, need, 2500*time.Millisecond)
	a.Report.AcceptedAt = now.Add(-10 * time.Second)
	a.Report.CheckpointActiveTime = time.Second
	a.Report.ActiveTime = 3500 * time.Millisecond
	a.Report.RestoreTime = 750 * time.Millisecond
	a.StartedAt = now.Add(-2 * time.Minute)
	in := policy.Snapshot{Queues: []policy.QueueView{queue("q", api.PolicyCheckpointAware, api.Resources{})},
		Pending: []policy.PendingJob{job("incoming", "q", 2, need)}, Running: []policy.RunningAttempt{a}}
	got := expect(t, in, "incoming", "PreemptionRequired", a.Key)
	if want := (policy.Cost{CPUCoreSeconds: 4.875, GPUSeconds: 6.5}); got.Loss != want {
		t.Fatalf("loss = %+v; want %+v", got.Loss, want)
	}
}

func TestBackfillPreservesHeadSlack(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		pool, free, backfill api.Resources
		incoming             types.UID
		reason               string
	}{
		{"surplus", resources(2000, 2048, 0), resources(2000, 2048, 0), resources(500, 512, 0), "small", "Backfill"},
		{"pool CPU", resources(2000, 2048, 0), resources(3000, 2048, 1), resources(750, 512, 0), "", "PoolContention"},
		{"queue CPU", resources(3000, 2048, 1), resources(2000, 2048, 0), resources(750, 512, 0), "", "QueueBudget"},
		{"queue memory", resources(2000, 2048, 0), resources(2000, 1280, 1), resources(500, 512, 0), "", "PoolContention"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := queue("q", api.PolicyFIFO, tc.free)
			q.Spec.Backfill = true
			in := policy.Snapshot{PoolFree: tc.pool, Queues: []policy.QueueView{q}, Pending: []policy.PendingJob{
				job("head", "q", 2, resources(1500, 1024, 1)), job("small", "q", 1, tc.backfill),
			}}
			expect(t, in, tc.incoming, tc.reason)
		})
	}
}

func TestBlockedQueueDoesNotPreventAnotherQueueFromFitting(t *testing.T) {
	free := resources(1000, 512, 0)
	in := policy.Snapshot{
		PoolFree: free, Queues: []policy.QueueView{queue("other", api.PolicyFIFO, free), queue("q", api.PolicyCheckpointAware, free)},
		Pending: []policy.PendingJob{job("head", "q", 10, resources(1000, 512, 1)), job("other-head", "other", 0, free)},
	}
	expect(t, in, "other-head", "Fits")
}

func TestPositiveAgingAppliesOnlyQueuedTimeAndCapsBoost(t *testing.T) {
	free := resources(1000, 512, 0)
	q := queue("q", api.PolicyFIFO, free)
	q.Spec.AgingIntervalSeconds, q.Spec.AgingMaxBoost = 5, 3
	a := job("waiting", "q", 1, free)
	a.SubmittedAt = now.Add(-time.Hour)
	a.QueuedDuration = 100 * time.Second
	b := job("new", "q", 3, free)
	in := policy.Snapshot{PoolFree: free, Queues: []policy.QueueView{q}, Pending: []policy.PendingJob{b, a}}
	expect(t, in, "waiting", "Fits")
	in.Pending[0].BasePriority = 5
	expect(t, in, "new", "Fits")
	in.Pending[0].BasePriority = 3
	in.Pending[1].QueuedDuration = 9 * time.Second
	expect(t, in, "new", "Fits")
}

func TestFIFOTiesUseSubmitTimeThenUID(t *testing.T) {
	free := resources(1000, 512, 0)
	a, b, c := job("a", "q", 1, free), job("b", "other", 1, free), job("c", "q", 1, free)
	c.SubmittedAt = c.SubmittedAt.Add(-time.Second)
	in := policy.Snapshot{PoolFree: free, Queues: []policy.QueueView{queue("q", api.PolicyFIFO, free), queue("other", api.PolicyCheckpointAware, free)},
		Pending: []policy.PendingJob{b, a, c}}
	expect(t, in, "c", "Fits")
	in.Pending[2].SubmittedAt = a.SubmittedAt
	expect(t, in, "a", "Fits")
}

func TestNoSafeSetUntilRuntimeAndCooldownAllowIt(t *testing.T) {
	need := resources(1000, 512, 0)
	q := queue("q", api.PolicyPriorityOnly, api.Resources{})
	q.Spec.MinRunSeconds = 10
	a := attempt("victim", "q", 1, need, 0)
	a.StartedAt = now.Add(-9 * time.Second)
	a.CooldownUntil = now.Add(time.Second)
	in := policy.Snapshot{Queues: []policy.QueueView{q}, Pending: []policy.PendingJob{job("incoming", "q", 2, need)}, Running: []policy.RunningAttempt{a}}
	expect(t, in, "", "NoSafeVictims")
	in.Running[0].StartedAt = now.Add(-10 * time.Second)
	expect(t, in, "", "NoSafeVictims")
	in.Running[0].CooldownUntil = now
	expect(t, in, "incoming", "PreemptionRequired", a.Key)
	in.Running[0].HoldingResources = false
	expect(t, in, "", "NoSafeVictims")
	in.Running[0].HoldingResources = true
	in.Running[0].StartedAt = time.Time{}
	expect(t, in, "", "NoSafeVictims")
	in.Running[0].StartedAt = a.StartedAt.Add(-time.Second)
	in.Running[0].EffectivePriority = 2
	expect(t, in, "", "NoSafeVictims")
}

func TestGraceRequiresCurrentAcceptedCapabilityForFirstCheckpoint(t *testing.T) {
	need := resources(1000, 512, 0)
	a := attempt("victim", "q", 1, need, 2*time.Second)
	a.HasCheckpoint = false
	a.Report.CheckpointActiveTime = 0
	for _, mode := range []api.Policy{api.PolicyPriorityOnly, api.PolicyCheckpointAware} {
		t.Run(string(mode), func(t *testing.T) {
			q := queue("q", mode, api.Resources{})
			in := policy.Snapshot{Queues: []policy.QueueView{q}, Pending: []policy.PendingJob{job("incoming", "q", 2, need)}, Running: []policy.RunningAttempt{a}}
			in.Queues[0].Spec.GraceSeconds = 10
			expect(t, in, "", "NoSafeVictims")
			prior := *a.Report
			prior.Key.Number--
			prior.CheckpointCapable = true
			in.Running[0].Report = &prior
			expect(t, in, "", "NoSafeVictims")
			current := *a.Report
			current.CheckpointCapable = true
			in.Running[0].Report = &current
			expect(t, in, "incoming", "PreemptionRequired", a.Key)
			in.Queues[0].Spec.GraceSeconds = 0
			expect(t, in, "", "NoSafeVictims")
		})
	}
}

func TestLowerMaximumVictimPriorityWinsBeforeLossOrCount(t *testing.T) {
	need := resources(1000, 512, 1)
	a := attempt("a", "q", 2, resources(500, 256, 0), 8*time.Second)
	b := attempt("b", "q", 2, resources(500, 256, 1), 8*time.Second)
	c := attempt("cheap", "q", 3, need, 0)
	in := policy.Snapshot{Queues: []policy.QueueView{queue("q", api.PolicyCheckpointAware, api.Resources{})},
		Pending: []policy.PendingJob{job("incoming", "q", 4, need)}, Running: []policy.RunningAttempt{c, b, a}}
	expect(t, in, "incoming", "PreemptionRequired", a.Key, b.Key)
}

func TestExactSearchImprovesFeasibleGreedySeed(t *testing.T) {
	need := resources(1000, 512, 1)
	// Greedy reaches feasibility with a+b (0.5+0.6); c alone costs 1.
	a := attempt("a", "q", 1, resources(500, 256, 0), time.Second)
	b := attempt("b", "q", 1, resources(500, 256, 1), 400*time.Millisecond)
	c := attempt("c", "q", 1, need, 500*time.Millisecond)
	in := policy.Snapshot{Queues: []policy.QueueView{queue("q", api.PolicyCheckpointAware, api.Resources{})},
		Pending: []policy.PendingJob{job("incoming", "q", 2, need)}, Running: []policy.RunningAttempt{c, b, a}}
	expect(t, in, "incoming", "PreemptionRequired", c.Key)
}

func TestWeightedLossRanksFeasibleSets(t *testing.T) {
	need := resources(1000, 512, 1)
	a := attempt("a", "q", 1, resources(1000, 512, 4), 100*time.Millisecond)
	b := attempt("b", "q", 1, need, 300*time.Millisecond)
	in := policy.Snapshot{Queues: []policy.QueueView{queue("q", api.PolicyCheckpointAware, api.Resources{})},
		Pending: []policy.PendingJob{job("incoming", "q", 2, need)}, Running: []policy.RunningAttempt{a, b}}
	expect(t, in, "incoming", "PreemptionRequired", a.Key)
	in.Queues[0].Spec.GPUWeight = 4
	expect(t, in, "incoming", "PreemptionRequired", b.Key)
}

func TestFeasibleSeedFindsVictimOutsideSearchWindowAndDoesNotMutateInput(t *testing.T) {
	in := policy.Snapshot{Queues: []policy.QueueView{queue("q", api.PolicyPriorityOnly, api.Resources{}), queue("other", api.PolicyFIFO, api.Resources{})},
		Pending: []policy.PendingJob{job("incoming", "q", 2, resources(1000, 512, 1)), job("other", "q", 1, resources(1000, 512, 0))}}
	for i := 11; i >= 0; i-- {
		in.Running = append(in.Running, attempt(types.UID(fmt.Sprintf("cpu-%02d", i)), "q", 1, resources(1000, 512, 0), 0))
	}
	gpu := attempt("z-gpu", "q", 1, resources(100, 512, 1), 0)
	in.Running = append(in.Running, gpu)
	first := in.Running[11].Key
	for range 2 {
		pending, queues, running := slices.Clone(in.Pending), slices.Clone(in.Queues), slices.Clone(in.Running)
		expect(t, in, "incoming", "PreemptionRequired", first, gpu.Key)
		if !slices.Equal(in.Pending, pending) || !slices.Equal(in.Queues, queues) || !slices.Equal(in.Running, running) {
			t.Fatal("Evaluate mutated its snapshot")
		}
		slices.Reverse(in.Pending)
		slices.Reverse(in.Queues)
		slices.Reverse(in.Running)
	}
}
