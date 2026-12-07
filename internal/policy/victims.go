package policy

import (
	"cmp"
	"math"
	"slices"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/accounting"
	"kubeml.dev/scheduler/internal/ledger"
)

const exactSearchLimit = 12

type victim struct {
	attempt *RunningAttempt
	units   amounts
	loss    Cost
	score   float64
}

func selectVictims(in Snapshot, q QueueView, incoming rankedJob, now time.Time) ([]ledger.AttemptKey, Cost) {
	need := exactDeficit(incoming.job.Resources, q.Free, in.PoolFree)
	minRun := time.Duration(q.Spec.MinRunSeconds) * time.Second
	var candidates []victim
	for i := range in.Running {
		a := &in.Running[i]
		if a.QueueUID != q.UID || !a.HoldingResources || a.EffectivePriority >= incoming.priority ||
			a.StartedAt.IsZero() || a.StartedAt.After(now) || now.Sub(a.StartedAt) < minRun || now.Before(a.CooldownUntil) {
			continue
		}
		if !a.HasCheckpoint {
			r := a.acceptedReport(now)
			if q.Spec.GraceSeconds == 0 || r == nil || !r.CheckpointCapable {
				continue
			}
		}
		units := volume(a.Resources)
		if (amounts{}).add(units, need) != (amounts{}) {
			candidates = append(candidates, victim{attempt: a, units: units})
		}
	}

	// Cumulative feasibility determines the lowest possible maximum priority.
	// Keep all candidates tied at that threshold for the secondary comparator.
	slices.SortFunc(candidates, func(a, b victim) int {
		return cmp.Compare(a.attempt.EffectivePriority, b.attempt.EffectivePriority)
	})
	var covered amounts
	for i, v := range candidates {
		covered = covered.add(v.units, need)
		if covered == need {
			end := i + 1
			for end < len(candidates) && candidates[end].attempt.EffectivePriority == v.attempt.EffectivePriority {
				end++
			}
			candidates = candidates[:end]
			break
		}
	}
	if covered != need {
		return nil, Cost{}
	}

	aware := q.Spec.Policy == api.PolicyCheckpointAware
	if aware {
		for i := range candidates {
			v := &candidates[i]
			v.loss = estimateLoss(v.attempt, q.Spec, now)
			v.score = v.loss.weighted(q.Spec)
		}
	}
	slices.SortFunc(candidates, func(a, b victim) int {
		if c := cmp.Compare(a.score, b.score); c != 0 {
			return c
		}
		return compareKey(a.attempt.Key, b.attempt.Key)
	})

	compareIndex := func(a, b int) int { return compareKey(candidates[a].attempt.Key, candidates[b].attempt.Key) }
	best := greedy(candidates, need)
	slices.SortFunc(best, compareIndex)
	var loss Cost
	for _, i := range best {
		loss = loss.plus(candidates[i].loss)
	}
	bestScore := loss.weighted(q.Spec)

	// Enumerate the bounded window in key order so summation and tie-breaking
	// use the same order as the seed, regardless of the original snapshot order.
	var indices, chosen [exactSearchLimit]int
	window := indices[:min(exactSearchLimit, len(candidates))]
	for i := range window {
		window[i] = i
	}
	slices.SortFunc(window, compareIndex)
	var search func(int, int, amounts, Cost)
	search = func(start, count int, covered amounts, cost Cost) {
		if covered == need {
			score := cost.weighted(q.Spec)
			if score < bestScore || score == bestScore && (count < len(best) ||
				count == len(best) && slices.CompareFunc(chosen[:count], best, compareIndex) < 0) {
				best = append(best[:0], chosen[:count]...)
				bestScore, loss = score, cost
			}
			return // nonnegative loss and fewer victims both favor the subset
		}
		for j := start; j < len(window); j++ {
			i := window[j]
			v := &candidates[i]
			if next := covered.add(v.units, need); next != covered {
				chosen[count] = i
				search(j+1, count+1, next, cost.plus(v.loss))
			}
		}
	}
	search(0, 0, amounts{}, Cost{})

	keys := make([]ledger.AttemptKey, len(best))
	for j, i := range best {
		keys[j] = candidates[i].attempt.Key
		if !aware { // PriorityOnly ignores loss when ranking, not when reporting.
			loss = loss.plus(estimateLoss(candidates[i].attempt, q.Spec, now))
		}
	}
	return keys, loss
}

func compareKey(a, b ledger.AttemptKey) int {
	if c := cmp.Compare(a.JobUID, b.JobUID); c != 0 {
		return c
	}
	return cmp.Compare(a.Number, b.Number)
}

func greedy(candidates []victim, need amounts) []int {
	type member struct {
		index  int
		prefix amounts
	}
	var seed []member
	var covered amounts
	for i, v := range candidates {
		if next := covered.add(v.units, need); next != covered {
			seed = append(seed, member{i, covered})
			covered = next
			if covered == need {
				break
			}
		}
	}

	// Test removal against the untouched prefix plus the retained suffix.
	// Clipped prefix sums cannot overflow and need not be subtracted from.
	best := make([]int, 0, len(seed))
	var suffix amounts
	for i := len(seed) - 1; i >= 0; i-- {
		m := seed[i]
		if m.prefix.add(suffix, need) != need {
			best = append(best, m.index)
			suffix = suffix.add(candidates[m.index].units, need)
		}
	}
	return best
}

// amounts are widened to cover request minus even the smallest signed free
// balance. All accumulation clips at the deficit rather than overflowing.
type amounts [3]uint64

func volume(r Resources) amounts {
	return amounts{uint64(r.CPUMilli), uint64(r.MemoryBytes), uint64(r.GPUs)}
}

func (a amounts) add(b, limit amounts) amounts {
	for i := range a {
		a[i] += min(b[i], limit[i]-a[i])
	}
	return a
}

func exactDeficit(need, queue, pool Resources) amounts {
	d := volume(accounting.Deficit(need, queue, pool))
	// Deficit saturates to int64; the exact unsigned difference still fits.
	if d[0] == math.MaxInt64 {
		d[0] = uint64(need.CPUMilli) - uint64(min(queue.CPUMilli, pool.CPUMilli))
	}
	if d[1] == math.MaxInt64 {
		d[1] = uint64(need.MemoryBytes) - uint64(min(queue.MemoryBytes, pool.MemoryBytes))
	}
	if d[2] == math.MaxInt64 {
		d[2] = uint64(need.GPUs) - uint64(min(queue.GPUs, pool.GPUs))
	}
	return d
}
