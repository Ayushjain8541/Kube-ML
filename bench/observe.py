"""Derive scores only from complete, mutually corroborated replay observations."""

from collections import defaultdict
from datetime import datetime
from statistics import median

from bench.metrics import Attempt, Segment, percentile, step_cost


def seconds(timestamp):
    return datetime.fromisoformat(timestamp).timestamp()


def elapsed(a, b):
    result = seconds(b) - seconds(a)
    if result < 0:
        raise ValueError(f"clock moved backwards between {a} and {b}")
    return result


def spans(events, attempts, pods, steps):
    by_number = defaultdict(list)
    for event in events:
        by_number[event["attempt"]].append(event)
    if set(by_number) - attempts.keys():
        raise ValueError("PVC events do not match durable attempts")
    observed, bundles, partial, checkpoint_ns, recovery_ns, recoveries = [], {}, [], 0, 0, 0
    for number, hold in sorted(attempts.items()):
        perm = hold.get("permittedAt")
        records = by_number[number]
        if not perm:
            if records:
                raise ValueError(f"attempt {number} produced data without a permit")
            continue
        pod_uid = hold["pod"]["uid"]
        pod = pods[pod_uid]
        if not records or records[0]["event"] not in {"start", "resume"}:
            raise ValueError(f"attempt {number} missing initial optimizer state or actual restore")
        first = records[0]
        previous_mono = first["monoNs"]
        start_step = cursor = first["step"]
        final_checkpoint = False
        if first["event"] == "resume":
            bundle = tuple(first["bundle"])
            if bundles.get(bundle) != cursor or bundle[0] >= number:
                raise ValueError(f"attempt {number} restore has no matching earlier durable checkpoint")
            final_checkpoint = cursor == steps
            recoveries += 1
            recovery_ns += first["durationNs"]
        elif start_step != 0 or observed:
            raise ValueError(f"attempt {number} started without restoring executed predecessor")
        pending = None
        completed = []
        ended = False
        sequence = 0
        for item in records[1:]:
            kind, step = item["event"], item["step"]
            if ended or item["podUid"] != pod_uid or item["monoNs"] < previous_mono:
                raise ValueError(f"attempt {number} event provenance or order is invalid")
            previous_mono = item["monoNs"]
            if kind == "begin" and pending is None and step == cursor + 1:
                pending = item
            elif kind == "step" and pending is not None and step == pending["step"]:
                completed.append(Segment(step, item["durationNs"]))
                cursor, pending = step, None
            elif kind == "checkpoint" and pending is None and step == cursor:
                sequence += 1
                bundle = tuple(item["bundle"])
                if bundle[:2] != (number, sequence) or bundle in bundles:
                    raise ValueError(f"attempt {number} has an inconsistent checkpoint version")
                bundles[bundle] = step
                final_checkpoint = step == steps
                checkpoint_ns += item["durationNs"]
            elif kind == "muted" and pending is None and step == cursor:
                if not 10_000_000_000 <= item["activeNs"] < 35_000_000_000:
                    raise ValueError(f"attempt {number} muted outside the trace window")
            elif kind == "end" and pending is None and step == cursor:
                ended = True
            else:
                raise ValueError(f"attempt {number} has missing or out-of-order events near {kind}/{step}")
        if first["podUid"] != pod_uid or cursor > steps:
            raise ValueError(f"attempt {number} initial state is inconsistent")
        if pending:
            partial.append({"attempt": number, "step": pending["step"], "wallStartNs": pending["wallNs"],
                            "stopProofAt": hold["stop"]["at"]})
        if pod["exitCode"] == 0 and (not ended or cursor != steps or not final_checkpoint):
            raise ValueError(f"attempt {number} exited successfully without its final evidence")
        observed.append(Attempt(start_step, completed))
    if not observed or not attempts[max(attempts)].get("permittedAt"):
        raise ValueError("final execution has no observed permit")
    return observed, partial, checkpoint_ns / 1e9, recovery_ns / 1e9, recoveries


def derive(run, trace, raw):
    submissions = raw["submissions"]
    jobs = {obj["uid"]: obj for obj in raw["finalJobs"].values()}
    by_attempt = defaultdict(dict)
    seen_holds, previous_holds, decisions = set(), set(), {}
    duplicates = violations = 0
    violations_open = False
    pool = trace["pool"]
    for record in raw["ledger"]:
        ledger = record["data"]
        current = set()
        used = dict.fromkeys(pool, 0)
        for hold in ledger.get("holds") or []:
            uid, number = hold["key"]["jobUID"], hold["key"]["number"]
            key = (uid, number)
            if key in current or (key in seen_holds and key not in previous_holds):
                duplicates += 1
            current.add(key)
            by_attempt[uid][number] = hold
            for resource in pool:
                used[resource] += hold["resources"][resource]
        over = any(used[k] > pool[k] for k in pool)
        violations += over and not violations_open
        violations_open = over
        previous_holds = current
        seen_holds.update(current)
        if decision := ledger.get("decision"):
            phases = decisions.setdefault(decision["id"], {})
            phases.setdefault(decision["phase"], {"snapshot": decision, "seenWallNs": record["seenWallNs"]})

    pods, deleted, started_per_attempt = {}, set(), defaultdict(set)
    for record in raw["pods"]:
        pod = record["data"]
        pods[pod["uid"]] = pod
        if pod["nativeGraceSeconds"] != trace["termination"]["nativePodGraceSeconds"]:
            raise ValueError("observed pod termination grace differs from frozen trace")
        if pod["startedAt"]:
            started_per_attempt[(pod["jobUid"], pod["attempt"])].add(pod["uid"])
        if record["type"] == "DELETED":
            deleted.add(pod["uid"])
    duplicates += sum(len(identities) - 1 for identities in started_per_attempt.values())
    duplicates += sum(pod["containerRestarts"] or 0 for pod in pods.values())
    if set(by_attempt) != jobs.keys() or any(uid not in jobs for uid, _ in started_per_attempt):
        raise ValueError("jobs and admissions do not match")
    raw["decisions"] = decisions
    raw["derivedJobs"] = per_job = {}
    costs = defaultdict(float)
    priorities = defaultdict(list)
    waits = {}
    final = raw["startWallNs"] / 1e9
    for row in trace["jobs"]:
        name = row["name"]
        job = raw["finalJobs"][name]
        uid, plan = job["uid"], row["resources"]
        if job.get("phase") != "Succeeded" or not job["attempt"].get("drainedAt"):
            raise ValueError(f"{name} did not succeed with a retired final attempt ({job.get('phase')})")
        holds = by_attempt[uid]
        numbers = sorted(holds)
        if numbers != list(range(1, job["attempt"]["number"] + 1)):
            raise ValueError(f"{name} admission history has missing or unexpected attempt numbers")
        runtime, preemptions = 0.0, 0
        status_by_attempt = {}
        for record in raw["jobs"]:
            observed = record["data"]
            if observed["uid"] == uid and (status := observed.get("attempt")) and status.get("drainedAt"):
                status_by_attempt[status["number"]] = status
        for number in numbers:
            hold = holds[number]
            status = status_by_attempt[number]
            if not hold.get("stop") or not hold.get("retiredAt") or not status.get("outcomeReason"):
                raise ValueError(f"{name}/{number} has no durable stop and retirement outcome")
            if hold["resources"] != plan:
                raise ValueError(f"{name}/{number} reservation differs from planned request")
            preemptions += status["outcomeReason"] == "Preempted"
            if hold.get("permittedAt"):
                pod_uid = hold["pod"]["uid"]
                pod = pods[pod_uid]
                if (pod_uid not in deleted or pod["ownerUid"] != hold["nativeJob"]["uid"] or
                        not pod["startedAt"] or not pod["finishedAt"] or pod["exitCode"] is None):
                    raise ValueError(f"{name}/{number} has no matching native termination and deletion")
                runtime += elapsed(pod["startedAt"], pod["finishedAt"])
                if pod["exitCode"] != 0 and number == numbers[-1]:
                    raise ValueError(f"{name}/{number} has a nonzero final worker exit")
        observed, partial, checkpoint, recovery, recovered = spans(raw["trainer"][name], holds, pods, row["steps"])
        result = step_cost(observed, plan["cpuMilli"], plan["gpus"], row["steps"])
        finish = seconds(holds[numbers[-1]]["retiredAt"])
        submitted = submissions[name]["wallNs"] / 1e9
        wait = seconds(holds[numbers[0]]["reservedAt"]) - submitted
        turnover = finish - submitted
        if wait < 0 or turnover < wait:
            raise ValueError(f"{name} wall clock order is inconsistent")
        final = max(final, finish)
        slowdown = turnover / runtime if runtime > 0 else None
        priorities[row["priority"]].append((wait, slowdown))
        if row["priority"] == 100:
            waits[name] = wait
        retry = job.get("retry", {})
        per_job[name] = {"wait_s": wait, "worker_running_s": runtime, "turnaround_s": turnover,
                         "slowdown": slowdown, "preemptions": preemptions, "recoveries": recovered,
                         "checkpoint_s": checkpoint, "recovery_s": recovery, "unmeasured_partial": partial,
                         "cpu_core_s": result.useful_cpu_core_s, "waste_cpu_core_s": result.waste_cpu_core_s,
                         "recomputed_steps": result.recomputed_steps, "holds": holds,
                         "retirement_outcomes": status_by_attempt}
        for key in ("useful_cpu_core_s", "waste_cpu_core_s", "recomputed_steps"):
            costs[key] += getattr(result, key)
        for key, value in (("preemptions", preemptions), ("recoveries", recovered), ("checkpoint_s", checkpoint),
                           ("recovery_s", recovery), ("partial_steps", len(partial)), ("worker_running_s", runtime),
                           ("crash_retries", retry.get("crashRetries", 0)), ("placement_retries", retry.get("placementRetries", 0))):
            costs[key] += value
    makespan = final - raw["startWallNs"] / 1e9
    costs.update(makespan_s=makespan, productive_cpu_utilization=costs["useful_cpu_core_s"] / (pool["cpuMilli"] / 1000 * makespan),
                 urgent_p50_s=percentile(list(waits.values()), .50), urgent_p95_s=percentile(list(waits.values()), .95),
                 waste_gpu_s=None, productive_gpu_utilization=None, duplicate_admissions=duplicates,
                 budget_violation_transitions=violations, fallback_decisions=sum(
                     next(iter(phases.values()))["snapshot"].get("costFallback", False) for phases in decisions.values()),
                 stop_authorizations=sum("STOP" in phases for phases in decisions.values()),
                 successful_jobs=len(jobs))
    for priority, results in priorities.items():
        costs[f"p{priority}_wait_p50_s"] = median(wait for wait, _ in results)
        costs[f"p{priority}_wait_p95_s"] = percentile([wait for wait, _ in results], .95)
        slowdowns = [slowdown for _, slowdown in results if slowdown is not None]
        costs[f"p{priority}_slowdown_p50"] = median(slowdowns) if slowdowns else None
    run.metrics, run.urgent_wait_s = dict(costs), waits
    if duplicates or violations:
        raise ValueError(f"observed {duplicates} duplicate admissions and {violations} budget-violation transitions")
