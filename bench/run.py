#!/usr/bin/env python3
"""Replay a PyTorch trace, serially, on an explicitly owned CPU kind cluster."""

import argparse
import csv
from contextlib import ExitStack
from datetime import UTC, datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import sys
import tempfile
import time

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bench.cluster import (CLAIMS, CM, ERRORS, GROUP, IMAGE_TAGS, JOBS, JOB_UID, NATIVE_JOBS, PODS, QUEUES,
                           Cluster, Watch, checkpoint_claim, command, job_projection, ledger_projection,
                           pod_projection, read_event_logs, until)
from bench.metrics import Run, summarize
from bench.observe import derive

POLICIES = ("FIFO", "PriorityOnly", "CheckpointAware")
TERMINAL = {"Succeeded", "Failed", "Cancelled"}
MANAGED = GROUP + "/managed=true"
ROOT = Path(__file__).resolve().parents[1]
ARRIVAL_JITTER_BOUND_NS = 1_000_000_000


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def source_provenance(root: Path) -> dict:
    def files_sha256(patterns):
        files = {path for pattern in patterns for path in root.glob(pattern) if path.is_file()}
        return digest({path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                       for path in files})

    return {
        "source_sha256": files_sha256((
            "Dockerfile", "go.mod", "go.sum", "api/**/*.go", "cmd/controller/**/*.go",
            "cmd/pod-gate/**/*.go", "internal/**/*.go", "config/crd/**/*.yaml",
            "python/pyproject.toml", "python/kubeml/**/*.py", "examples/*/Dockerfile", "examples/*/*.py",
            "hack/e2e.sh", "hack/kind.sh", "bench/run.py", "bench/cluster.py", "bench/observe.py", "bench/metrics.py",
        )),
        "chart_sha256": files_sha256((
            "charts/kubeml/Chart.yaml", "charts/kubeml/Chart.lock", "charts/kubeml/values.yaml",
            "charts/kubeml/values.schema.json", "charts/kubeml/.helmignore",
            "charts/kubeml/templates/**/*", "charts/kubeml/crds/**/*", "charts/kubeml/charts/**/*",
        )),
    }


def resource(kind, name, spec):
    return {"apiVersion": GROUP + "/v1alpha1", "kind": kind, "metadata": {"name": name}, "spec": spec}


def manifest(row, seed, trace):
    args = ["--steps", str(row["steps"]), "--step-delay-ms", str(row["stepDelayMs"]),
            "--checkpoint-every", str(row["checkpointEvery"]), "--seed", str(seed),
            "--event-log", "/checkpoints/bench-events.jsonl"]
    if row["stale"]:
        args += ["--mute-telemetry-active-seconds", "10:35"]
    return resource("TrainingJob", row["name"], {
        "queueName": "bench", "image": IMAGE_TAGS["pytorch"], "command": ["python", "/app/train.py"], "args": args,
        "priority": row["priority"], "resources": row["resources"], "checkpoint": trace["checkpoint"],
        "desiredState": "Run", "maxCrashRetries": trace["maxCrashRetries"], "maxPlacementRetries": trace["maxPlacementRetries"],
    })


def append_error(run, error):
    run.error = (run.error + "; " if run.error else "") + str(error)


def other_pods(cluster, controller):
    return [pod for pod in cluster.request(PODS)["items"] if pod["metadata"]["uid"] != controller["pod_uid"]]


def preflight(cluster, raw):
    if (any(cluster.request(path)["items"] for path in (JOBS, QUEUES, CLAIMS, NATIVE_JOBS))
            or other_pods(cluster, raw["controllerImage"]) or not empty_ledger(cluster.ledger())):
        raise ValueError("namespace not empty before replay; refusing to adopt work")


def empty_ledger(state):
    return not state.get("holds") and not state.get("decision")


def clear(cluster, raw):
    jobs = cluster.request(JOBS)["items"]
    queues = cluster.request(QUEUES)["items"]
    expected = raw["submissions"]
    for job in jobs:
        meta = job["metadata"]
        if expected.get(meta["name"], {}).get("uid") != meta["uid"]:
            raise ValueError("refusing to delete a TrainingJob not owned by this run")
    for queue in queues:
        meta = queue["metadata"]
        if meta["name"] != "bench" or meta["uid"] != raw.get("queueUid"):
            raise ValueError("refusing to delete a TrainingQueue not owned by this run")
    known_uids = {submission["uid"] for submission in expected.values() if "uid" in submission}
    for path in (CLAIMS, NATIVE_JOBS):
        if any(item["metadata"].get("labels", {}).get(JOB_UID) not in known_uids
               for item in cluster.request(path)["items"]):
            raise ValueError("refusing cleanup with foreign native Jobs or PVCs")
    if any(item["metadata"].get("labels", {}).get(JOB_UID) not in known_uids
           for item in other_pods(cluster, raw["controllerImage"])):
        raise ValueError("refusing cleanup with an unverified Pod")
    for job in jobs:
        meta = job["metadata"]
        cluster.delete(f"{JOBS}/{meta['name']}", meta["uid"])
    until(lambda: not any(cluster.request(path)["items"] for path in (JOBS, CLAIMS, NATIVE_JOBS))
          and not other_pods(cluster, raw["controllerImage"]) and empty_ledger(cluster.ledger()), 75,
          "training job, native workload and claim cleanup")
    if queues:
        cluster.delete(QUEUES + "/bench", raw["queueUid"])
        until(lambda: not cluster.request(QUEUES)["items"], 20, "training queue cleanup")


def live_stops(cluster, raw):
    """Prove each diagnostic target terminal with no remaining writer, even on a failed trial."""
    submitted = {name: item["uid"] for name, item in raw["submissions"].items() if "uid" in item}
    final = {}
    jobs = cluster.request(JOBS)["items"]
    for job in jobs:
        meta = job["metadata"]
        if submitted.get(meta["name"]) == meta["uid"]:
            final[meta["name"]] = job_projection(job)
    raw["finalJobs"] = final
    ledger = cluster.ledger()
    busy = {hold["key"]["jobUID"] for hold in ledger.get("holds") or ()}
    if decision := ledger.get("decision"):
        busy.update(item["key"]["jobUID"] for item in (decision["incoming"], *decision["victims"]))
    native = cluster.request(NATIVE_JOBS)["items"]
    pods = other_pods(cluster, raw["controllerImage"])
    for obj in (*native, *pods):
        meta = obj["metadata"]
        busy.add(meta.get("labels", {}).get(JOB_UID))
        busy.update(owner["uid"] for owner in meta.get("ownerReferences", ()) if owner["kind"] == "TrainingJob")
    mounted = {volume.get("persistentVolumeClaim", {}).get("claimName")
               for pod in pods for volume in pod["spec"].get("volumes", ())}
    stopped = {name: job for name, job in final.items() if job.get("phase") in TERMINAL
               and (not job.get("attempt") or job["attempt"].get("drainedAt"))
               and job["uid"] not in busy and checkpoint_claim(job["uid"]) not in mounted}
    clean = len(jobs) == len(final) == len(submitted) == len(stopped) and not native and not pods and empty_ledger(ledger)
    return stopped, clean


def submit(cluster, trace, plans, raw):
    zero = time.monotonic_ns()
    raw["startWallNs"] = time.time_ns()
    for row, plan in zip(trace["jobs"], plans, strict=True):
        target = int(row["at"] * 1e9)
        remaining = target - (time.monotonic_ns() - zero)
        if remaining > 0:
            time.sleep(remaining / 1e9)
        wall = time.time_ns()
        offset = time.monotonic_ns() - zero
        entry = {"plannedOffsetS": row["at"], "sendOffsetNs": offset, "wallNs": wall, "jitterNs": offset - target}
        raw["submissions"][row["name"]] = entry
        try:
            created = cluster.request(JOBS, "POST", plan)
            entry.update(uid=created["metadata"]["uid"], ackOffsetNs=time.monotonic_ns() - zero,
                         createdAt=created["metadata"]["creationTimestamp"])
        except ERRORS as error:
            entry["error"] = str(error)
    return zero / 1e9 + trace["jobs"][-1]["at"] + trace["termination"]["deadlineSecondsAfterLastArrival"]


def replay(cluster, trace, run, queue, plans):
    """Return whether cleanup proved it safe to execute the next planned trial."""
    raw = run.observations
    raw.update(queueSpec=queue, manifests=plans, submissions={}, trainer={}, trainerErrors={},
               arrivalJitterBoundNs=ARRIVAL_JITTER_BOUND_NS)
    try:
        raw["controllerImage"] = cluster.controller_image()
        preflight(cluster, raw)
    except ERRORS as error:
        append_error(run, f"preflight failed: {error}")
        return False

    watches = {}
    safe = True
    terminal = False
    try:
        obj = cluster.request(QUEUES, "POST", resource("TrainingQueue", "bench", queue))
        raw["queueUid"] = obj["metadata"]["uid"]
        raw["appliedQueueSpec"] = obj["spec"]
        if any(obj["spec"].get(key) != value for key, value in queue.items()):
            raise ValueError("server changed frozen queue settings")
        with ExitStack() as stack:
            try:
                for key, path, projection, selector in (
                    ("jobs", JOBS, job_projection, {}),
                    ("pods", PODS, pod_projection, {"labelSelector": MANAGED}),
                    ("ledger", CM, ledger_projection, {"fieldSelector": "metadata.name=kubeml-ledger"}),
                ):
                    watches[key] = stack.enter_context(Watch(cluster, path, projection, **selector))
                    raw[key] = watches[key].history
                ledger_initial = watches["ledger"].current.copy()
                if (watches["jobs"].current or watches["pods"].current or len(ledger_initial) != 1
                        or not empty_ledger(next(iter(ledger_initial.values())))):
                    safe = False
                    raise ValueError("work appeared after preflight; refusing to adopt it")
                cutoff = submit(cluster, trace, plans, raw)
                submitted = {name: obj["uid"] for name, obj in raw["submissions"].items() if "uid" in obj}
                if len(submitted) != len(plans):
                    append_error(run, "one or more frozen arrival submissions failed")
                for name, entry in raw["submissions"].items():
                    if not 0 <= entry["jitterNs"] <= ARRIVAL_JITTER_BOUND_NS:
                        append_error(run, f"{name} send jitter {entry['jitterNs']} ns exceeded "
                                     f"the [0, {ARRIVAL_JITTER_BOUND_NS}] ns planned-arrival bound")

                def drained():
                    for watch in watches.values():
                        if watch.failure:
                            raise ValueError(f"watch {watch.path} failed: {watch.failure}")
                    finals = watches["jobs"].current.copy().values()
                    states = {item["name"]: item for item in finals}
                    raw["finalJobs"] = states
                    if any(submitted.get(item["name"]) != item["uid"] for item in states.values()):
                        raise ValueError("observed a TrainingJob not owned by this run")
                    states_ready = len(states) == len(submitted) and all(
                        job.get("phase") in TERMINAL for job in states.values())
                    ledger = next(iter(watches["ledger"].current.copy().values()), None)
                    return (states_ready and ledger is not None and empty_ledger(ledger) and not watches["pods"].current
                            and not cluster.request(NATIVE_JOBS)["items"])

                terminal = until(drained, max(0, cutoff - time.monotonic()), "terminal jobs, stopped Pods, and empty ledger")
            finally:
                for watch in watches.values():
                    watch.finish()
    except ERRORS as error:
        append_error(run, f"{type(error).__name__}: {error}")
    # Join first: an event or stream failure may still arrive after the watched
    # terminal predicate became true. Never reduce a listener-owned history.
    for key, watch in watches.items():
        if not watch.joined:
            raw[key] = watch.history.copy()
            safe = False
        if watch.failure:
            failure = f"watch {watch.path} failed: {watch.failure}"
            if failure not in (run.error or ""):
                append_error(run, failure)
    if any(raw["submissions"].get(item["data"]["name"], {}).get("uid") != item["data"]["uid"]
           for item in raw.get("jobs", ())):
        append_error(run, "TrainingJob watch recorded work not owned by this run")
        safe = False

    try:
        try:
            if raw["submissions"]:
                stopped, live_terminal = live_stops(cluster, raw)
                raw["diagnosticStops"] = list(stopped)
                if terminal and not live_terminal:
                    append_error(run, "direct API state did not confirm the observed terminal boundary")
                if stopped:
                    read_event_logs(cluster, stopped, raw)
                if raw["trainerErrors"]:
                    append_error(run, "trainer PVC collection failed: " + ", ".join(sorted(raw["trainerErrors"])))
        except ERRORS as error:
            append_error(run, f"stop verification or PVC evidence failed: {error}")
        try:
            raw["runtimeImages"] = []
            cluster.verify_attempt_images(raw.get("pods", ()),
                                          {obj["uid"] for obj in raw["submissions"].values() if "uid" in obj},
                                          raw["runtimeImages"])
            raw["finalControllerImage"] = cluster.controller_image()
            if raw["finalControllerImage"] != raw["controllerImage"]:
                raise ValueError("controller Pod or image changed during the trial")
        except ERRORS as error:
            append_error(run, f"runtime image verification failed: {error}")
            safe = False
        if not run.error:
            derive(run, trace, raw)
    except ERRORS as error:
        append_error(run, f"{type(error).__name__}: {error}")
    finally:
        try:
            clear(cluster, raw)
        except ERRORS as error:
            append_error(run, f"cleanup failed: {error}")
            safe = False
    return safe


def write_summary(output, runs):
    summary = summarize(runs)
    policy_stats, comparisons = summary.policies, summary.comparisons
    (output / "summary.json").write_text(json.dumps({"gpu": summary.gpu, "policies": policy_stats,
                                                    "comparisons": comparisons}, indent=2) + "\n")
    with (output / "summary.csv").open("w", newline="") as file:
        keys = sorted({key for run in runs for key in run.metrics})
        table = csv.DictWriter(file, ["policy", "seed", "mode", "trace_hash", "arrivals_hash", "termination_hash", "error", *keys])
        table.writeheader()
        for run in runs:
            table.writerow({"policy": run.policy, "seed": run.seed, "mode": run.mode, "trace_hash": run.trace_hash,
                            "arrivals_hash": run.arrivals_hash, "termination_hash": run.termination_hash,
                            "error": run.error, **run.metrics})
    lines = ["# Replay report", "", f"GPU: **{summary.gpu}**. No GPU seconds are inferred from CPU evidence.", "",
             f"Mode: `{runs[0].mode}`. Frozen trace SHA-256: `{runs[0].trace_hash}`.", "",
             f"Planned-arrival validity: send lateness must be in `[0, {ARRIVAL_JITTER_BOUND_NS}]` ns (1 s, inclusive).", "",
             "## Run outcomes", "", "| Policy | Seed | Outcome |", "| --- | ---: | --- |"]
    for run in runs:
        text = (run.error or "Measured").replace("|", "\\|").replace("\n", " ")
        lines.append(f"| {run.policy} | {run.seed} | {text} |")
    for policy, values in policy_stats.items():
        lines += ["", f"## {policy}: {values['passed']} measured; failed seeds: {values['failed_seeds']}", "",
                  "| Per-seed metric | Median | Min | Max |", "| --- | ---: | ---: | ---: |"]
        for key, stats in values["per_seed"].items():
            lines.append(f"| {key} | {stats['median']:.6g} | {stats['min']:.6g} | {stats['max']:.6g} |")
    for comparison, values in comparisons.items():
        lines += ["", f"## {comparison}", ""] + [f"- `{key}`: {value}" for key, value in values.items()]
    lines += ["", "Completed optimizer intervals only; an open step contributes no estimated time. "
              "See per-job `unmeasured_partial`, durable and native evidence in raw JSON, and benchmark README for clocks and scope."]
    (output / "report.md").write_text("\n".join(lines) + "\n")


def validate(trace, seeds):
    rows = trace["jobs"]
    if (trace["schema"] != 1 or not rows or [r["at"] for r in rows] != sorted(r["at"] for r in rows)
            or len({r["name"] for r in rows}) != len(rows) or len(set(seeds)) != len(seeds)
            or any(seed not in trace["seeds"] for seed in seeds)):
        raise ValueError("invalid trace schema, arrival order, job identity, or seed selection")
    if trace["pool"]["gpus"] != 0:
        raise ValueError("the PyTorch replay fixture measures CPU only")
    for row in rows:
        if (row["fixture"] != "pytorch" or row["model"] != "tiny-mlp" or row["at"] < 0
                or not re.fullmatch(r"[a-z][a-z0-9-]*", row["name"])
                or row["steps"] < 1 or row["checkpointEvery"] < 1 or row["stepDelayMs"] < 0
                or row["resources"]["gpus"] != 0 or any(row["resources"][k] > trace["pool"][k] for k in trace["pool"])):
            raise ValueError(f"invalid or non-CPU row: {row['name']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", type=Path, required=True)
    parser.add_argument("--seeds", required=True)
    parser.add_argument("--policies", required=True)
    parser.add_argument("--mode", choices=("immediate", "cooperative"), required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--kubeconfig", type=Path, default=os.environ.get("KUBECONFIG"))
    parser.add_argument("--context", default=os.environ.get("KUBEML_BENCH_CONTEXT"))
    args = parser.parse_args()
    policies, seeds = args.policies.split(","), [int(seed) for seed in args.seeds.split(",")]
    if (not args.kubeconfig or not args.context or any(policy not in POLICIES for policy in policies)
            or len(set(policies)) != len(policies) or args.mode == "cooperative" and "FIFO" in policies):
        parser.error("select supported policies (no cooperative FIFO), an owned kubeconfig and a matching context")
    content = args.trace.read_bytes()
    trace = json.loads(content)
    validate(trace, seeds)
    trace_hash = hashlib.sha256(content).hexdigest()
    term = trace["termination"]
    grace = term[args.mode + "GraceSeconds"]
    config_hash = digest({**term, "mode": args.mode, "actualGraceSeconds": grace})
    args.output.mkdir(parents=True)
    (args.output / "trace.json").write_bytes(content)
    environment = {
        "started_utc": datetime.now(UTC).isoformat(), "guest": {"system": platform.system(), "machine": platform.machine(),
        "release": platform.release(), "python": platform.python_version(), "cpus": os.cpu_count()},
        "seeds": seeds, "policies": policies, "mode": args.mode, "trace_sha256": trace_hash,
        "termination_sha256": config_hash, "arrival_jitter_bound_ns": ARRIVAL_JITTER_BOUND_NS,
    }
    runs = []
    for seed in seeds:
        plans = [manifest(row, seed, trace) for row in trace["jobs"]]
        arrivals = digest({"seed": seed, "arrivals": [(r["at"], p) for r, p in zip(trace["jobs"], plans, strict=True)]})
        for policy in policies:
            run = Run(policy, seed, trace_hash, args.mode, arrivals, config_hash)
            queue = {**trace["queue"], "policy": policy, "budget": trace["pool"],
                     "graceSeconds": grace, "graceExpiry": term["graceExpiry"]}
            run.observations.update(queueSpec=queue, manifests=plans, submissions={}, trainer={}, trainerErrors={},
                                    arrivalJitterBoundNs=ARRIVAL_JITTER_BOUND_NS)
            runs.append(run)
    blocked = None
    with ExitStack() as stack:
        try:
            environment.update(source_provenance(ROOT))
            scratch = stack.enter_context(tempfile.TemporaryDirectory(prefix="kubeml-bench-"))
            cluster = Cluster(Path(scratch), args.kubeconfig, args.context)
            nodes = json.loads(command(*cluster.cli, "get", "nodes", "-o", "json"))["items"]
            environment.update(helm=command("helm", "version", "--short").strip(), images={}, loaded_images={},
                               host_image_descriptors={})
            cluster.capture_images(nodes, environment["images"], environment["loaded_images"],
                                   environment["host_image_descriptors"])
            environment["nodes"] = [{"name": node["metadata"]["name"],
                                     "info": {k: node["status"]["nodeInfo"][k] for k in (
                                         "architecture", "containerRuntimeVersion", "kernelVersion", "kubeletVersion", "osImage")},
                                     "allocatable": node["status"]["allocatable"]} for node in nodes]
            cluster.install(args.kubeconfig, args.context, ROOT / "charts/kubeml", trace["pool"])
            environment["controller_image"] = cluster.controller_image()
        except ERRORS as error:
            blocked = environment["error"] = f"initialization failed: {error}"
        (args.output / "environment.json").write_text(json.dumps(environment, indent=2) + "\n")
        for run in runs:
            print(f"START {run.mode} {run.policy} seed {run.seed}", flush=True)
            if blocked:
                run.error = f"not run: {blocked}"
            elif not replay(cluster, trace, run, run.observations["queueSpec"], run.observations["manifests"]):
                blocked = f"unsafe to continue after {run.policy} seed {run.seed}: {run.error}"
            with gzip.open(args.output / f"raw-{run.policy}-{run.seed}.json.gz", "xt", encoding="utf-8") as file:
                json.dump(vars(run), file, separators=(",", ":"))
                file.write("\n")
            run.observations.clear()  # The summary uses metrics and the comparison identity, not the raw histories.
            print(f"END {run.mode} {run.policy} seed {run.seed}: {run.error or 'measured'}", flush=True)
    write_summary(args.output, runs)
    return any(run.error for run in runs)


if __name__ == "__main__":
    raise SystemExit(main())
