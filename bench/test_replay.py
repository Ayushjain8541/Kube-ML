import contextlib
import gzip
import json
from hashlib import sha256
from pathlib import Path
from threading import Event
from unittest.mock import patch

import pytest

from bench import cluster, run


TRACE = Path(__file__).parent / "traces" / "uncontended.json"


def invoke(output):
    argv = ["run.py", "--trace", str(TRACE), "--seeds", "11,19", "--policies", "FIFO,PriorityOnly",
            "--mode", "immediate", "--output", str(output), "--kubeconfig", "/fake/kubeconfig",
            "--context", "kind-kubeml-test"]
    with patch.object(run.sys, "argv", argv):
        try:
            assert run.main()
        except OSError:
            pytest.fail("initialization or preflight escaped before writing failed trials")
    return {p.name: json.loads(gzip.decompress(p.read_bytes())) for p in output.glob("raw-*.json.gz")}


def test_initialization_failure_persists_every_planned_trial(tmp_path):
    output = tmp_path / "result"
    with patch.object(run, "Cluster", side_effect=OSError("node unavailable")):
        records = invoke(output)
    assert set(records) == {f"raw-{policy}-{seed}.json.gz" for policy in ("FIFO", "PriorityOnly") for seed in (11, 19)}
    assert all("node unavailable" in raw["error"] and raw["observations"]["manifests"] for raw in records.values())
    assert "node unavailable" in json.loads((output / "environment.json").read_text())["error"]
    assert (output / "summary.csv").read_text().count("node unavailable") == 4


def test_failed_preflight_does_not_submit_or_retry_other_trials(tmp_path):
    class Unavailable:
        def __init__(self, *args):
            self.cli = ("kubectl",)
            self.probes = []

        def install(self, *args):
            pass

        def controller_image(self):
            return {"pod_uid": "controller"}

        def capture_images(self, *_):
            pass

        def request(self, path, method="GET", body=None):
            self.probes.append((path, method))
            raise OSError("preflight LIST unavailable")

    client = Unavailable()
    with (patch.object(run, "Cluster", return_value=client),
          patch.object(run, "command", side_effect=lambda *args: '{"items": []}' if args[0] == "kubectl" else "helm")):
        records = invoke(tmp_path / "result")
    assert len(records) == 4 and all("preflight LIST unavailable" in raw["error"] for raw in records.values())
    assert client.probes == [(cluster.JOBS, "GET")]



def test_foreign_replacement_blocks_cleanup_and_later_trials(tmp_path):
    fixture, _ = trial()
    client = ReplayClient(fixture["jobs"])
    client.cli = ("kubectl",)
    original = client.request

    def foreign_job(path, method="GET", body=None):
        if path == cluster.JOBS and method == "GET" and client.jobs:
            name = next(iter(client.jobs))
            return {"items": [{"metadata": {"name": name, "uid": "replacement"}}]}
        assert method != "DELETE", "unsafe cleanup must not mutate the namespace"
        return original(path, method, body)

    with (patch.object(run, "Cluster", return_value=client),
          patch.object(client, "capture_images", create=True), patch.object(client, "install", create=True),
          patch.object(client, "request", side_effect=foreign_job), patch.object(run, "Watch", ReplayWatch),
          patch.object(run, "command", side_effect=lambda *args: '{"items": []}' if args[0] == "kubectl" else "helm"),
          patch.object(run, "derive"), patch.object(run, "read_event_logs") as logs):
        records = invoke(tmp_path / "result")
    assert len(records) == 4
    assert "cleanup failed" in records["raw-FIFO-11.json.gz"]["error"]
    assert all("not run: unsafe" in outcome["error"] for name, outcome in records.items() if name != "raw-FIFO-11.json.gz")
    assert client.posts == [fixture["jobs"][0]["name"]]
    logs.assert_not_called()


def trial():
    trace = json.loads(TRACE.read_bytes())
    return trace, run.Run("FIFO", 11, "trace", "immediate", "arrivals", "termination")


class ReplayClient:
    def __init__(self, rows):
        self.rows = {row["name"]: row for row in rows}
        self.jobs = {}
        self.queue = None
        self.posts = []

    def controller_image(self):
        return {"pod_uid": "controller"}

    def request(self, path, method="GET", body=None):
        if method == "POST":
            if path == cluster.QUEUES:
                self.queue = {"metadata": {"name": "bench", "uid": "queue"}, "spec": body["spec"]}
                return self.queue
            assert path == cluster.JOBS
            name = body["metadata"]["name"]
            self.posts.append(name)
            obj = {"metadata": {"name": name, "uid": "owned-" + name, "creationTimestamp": "2026-01-01T00:00:00Z"},
                   "status": {"phase": "Succeeded"}}
            self.jobs[name] = obj
            return obj
        if method == "DELETE":
            if path == cluster.QUEUES + "/bench":
                self.queue = None
            else:
                self.jobs.pop(path.rsplit("/", 1)[1])
            return {}
        return {"items": {cluster.JOBS: list(self.jobs.values()), cluster.QUEUES: [self.queue] if self.queue else [],
                          cluster.PODS: [{"metadata": {"uid": "controller"}}], cluster.NATIVE_JOBS: [],
                          cluster.CLAIMS: []}[path.split("?")[0]] if path != cluster.PODS + "?labelSelector=" + run.MANAGED else []}

    def delete(self, path, *_):
        self.request(path, "DELETE")

    def ledger(self):
        return {"holds": []}

    def verify_attempt_images(self, *_):
        pass


class ReplayWatch:
    late_failure = False
    joined = True

    def __init__(self, client, path, *_args, **_kwargs):
        self.client, self.path = client, path
        self.history = []
        self.failure = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if self.path == cluster.JOBS and self.late_failure:
            self.failure = "terminal watch stream broke"

    def finish(self):
        pass

    @property
    def current(self):
        if self.path == cluster.JOBS:
            return {obj["metadata"]["uid"]: cluster.job_projection(obj) for obj in self.client.jobs.values()}
        return {"ledger": self.client.ledger()} if self.path == cluster.CM else {}


def exercise_replay(trace, trial, client):
    plans = [run.manifest(row, 11, trace) for row in trace["jobs"]]
    return run.replay(client, trace, trial, trace["queue"], plans)


def test_prior_ack_delaying_next_arrival_beyond_bound_fails_trial():
    trace, result = trial()
    second = {**trace["jobs"][0], "name": "second", "at": 1}
    trace["jobs"].append(second)
    client = ReplayClient(trace["jobs"])
    original = client.request
    now = [0]

    def slow_api(path, method="GET", body=None):
        response = original(path, method, body)
        if path == cluster.JOBS and method == "POST":
            now[0] += 2_000_000_001
        return response

    with (patch.object(client, "request", side_effect=slow_api), patch.object(run, "Watch", ReplayWatch),
          patch.object(run.time, "monotonic_ns", side_effect=lambda: now[0]),
          patch.object(run.time, "monotonic", side_effect=lambda: now[0] / 1e9),
          patch.object(run, "read_event_logs"), patch.object(run, "derive")):
        exercise_replay(trace, result, client)
    assert "jitter" in (result.error or "").lower()
    assert result.observations["submissions"]["second"]["sendOffsetNs"] == 2_000_000_001


def test_late_watch_failure_prevents_reduction_but_keeps_verified_diagnostics():
    trace, result = trial()
    client = ReplayClient(trace["jobs"])
    with (patch.object(run, "Watch", ReplayWatch), patch.object(ReplayWatch, "late_failure", True),
          patch.object(run, "read_event_logs") as read_logs, patch.object(run, "derive") as derive):
        exercise_replay(trace, result, client)
    assert "terminal watch stream broke" in (result.error or "")
    assert read_logs.call_args.args[1].keys() == client.rows.keys()
    derive.assert_not_called()




def test_watch_joins_and_retains_an_error_after_finish_requested():
    reading = Event()
    complete = Event()

    class Stream:
        def request(self, path):
            return {"metadata": {"resourceVersion": "1"}, "items": []}

        @contextlib.contextmanager
        def response(self, path, **kwargs):
            def events():
                reading.set()
                assert complete.wait(1)
                yield b'{"type":"ERROR","object":{"code":410}}\n'
            yield events()

    with cluster.Watch(Stream(), cluster.JOBS, cluster.job_projection) as watch:
        assert reading.wait(1)
        watch.finish()
        complete.set()
    assert not watch.thread.is_alive()
    assert "refusing evidence with a gap" in (watch.failure or "")


def test_timed_out_replay_collects_only_already_stopped_writers():
    trace, result = trial()
    trace["jobs"].append({**trace["jobs"][0], "name": "still-running"})
    client = ReplayClient(trace["jobs"])
    original = client.request

    def running_job(path, method="GET", body=None):
        response = original(path, method, body)
        if path == cluster.JOBS and method == "POST" and response["metadata"]["name"] == "still-running":
            response["status"]["phase"] = "Running"
        return response

    def no_wait(probe, _, description):
        if not (value := probe()):
            raise RuntimeError("timed out: " + description)
        return value

    with (patch.object(client, "request", side_effect=running_job), patch.object(run, "Watch", ReplayWatch),
          patch.object(run, "until", side_effect=no_wait), patch.object(run, "read_event_logs") as read_logs,
          patch.object(run, "derive") as derive):
        exercise_replay(trace, result, client)
    assert "timed out" in (result.error or "")
    assert set(read_logs.call_args.args[1]) == {trace["jobs"][0]["name"]}
    derive.assert_not_called()


def test_pvc_reads_preserve_valid_prefixes_and_continue_after_delete_failure():
    class Readers:
        def request(self, path, method="GET", body=None):
            if path == cluster.CLAIMS:
                return {"items": [{"metadata": {"name": f"km-{uid}-checkpoints", "labels": {cluster.GROUP + "/job-uid": uid}}}
                                  for uid in ("one", "two", "three")]}
            if method == "POST":
                claim = body["spec"]["volumes"][0]["persistentVolumeClaim"]
                assert claim["readOnly"] and not body["spec"]["automountServiceAccountToken"]
                name = "reader-" + claim["claimName"].split("-")[1]
                return {"metadata": {"name": name, "uid": name}}
            name = path.rsplit("/", 1)[1]
            return {"metadata": {"name": name, "uid": name}, "status": {"phase": "Succeeded"}}

        def delete(self, path, *_):
            if path.endswith("reader-one"):
                raise OSError("delete unavailable")

        @contextlib.contextmanager
        def response(self, path):
            name = path.split("/")[-2]
            yield [b'{"event":"step"}\n', b'{bad partial json\n'] if name == "reader-two" else [b'{"event":"end"}\n']

    raw = {"trainer": {}, "trainerErrors": {}}
    try:
        cluster.read_event_logs(Readers(), {uid: {"uid": uid} for uid in ("one", "two", "three")}, raw)
    except (OSError, TypeError, ValueError):
        pytest.fail("reading or deleting one PVC reader must not erase other logs")
    assert raw["trainer"] == {"one": [{"event": "end"}], "two": [{"event": "step"}], "three": [{"event": "end"}]}
    assert "delete unavailable" in " ".join(raw["trainerErrors"]["one"])
    assert "two" in raw["trainerErrors"] and "three" not in raw["trainerErrors"]


def test_stops_exclude_terminal_jobs_with_live_mount_or_no_retirement():
    class Snapshot:
        def request(self, path):
            if path == cluster.JOBS:
                return {"items": [{**job, "metadata": {"name": name, "uid": name, "creationTimestamp": "now"}}
                                  for name, job in (
                                      ("safe", {"status": {"phase": "Succeeded", "attempt": {"drainedAt": "now"}}}),
                                      ("mount", {"status": {"phase": "Failed", "attempt": {"drainedAt": "now"}}}),
                                      ("fencing", {"status": {"phase": "Failed", "attempt": {"number": 1}}}),
                                  )]}
            if path == cluster.PODS:
                return {"items": [{"metadata": {"uid": "other"}, "spec": {
                    "volumes": [{"persistentVolumeClaim": {"claimName": "km-mount-checkpoints"}}],
                }}]}
            assert path == cluster.NATIVE_JOBS
            return {"items": []}

        def ledger(self):
            return {}

    raw = {"submissions": {name: {"uid": name} for name in ("safe", "mount", "fencing")},
           "controllerImage": {"pod_uid": "controller"}}
    stopped, drained = run.live_stops(Snapshot(), raw)
    assert list(stopped) == ["safe"]
    assert not drained and set(raw["finalJobs"]) == {"safe", "mount", "fencing"}


def test_runtime_image_comparison_uses_config_not_mutable_name():
    client = object.__new__(cluster.Cluster)
    expected, stale = "sha256:" + "1" * 64, "sha256:" + "2" * 64
    client.images = {"controller": expected, "pytorch": expected}
    client.runtime_configs = {}
    calls = []

    def inspect(node, immutable):
        calls.append((node, immutable))
        return stale if immutable.endswith("3" * 64) else expected

    with patch.object(client, "cri_image_config", side_effect=inspect, create=True):
        history = [{"data": {"name": "worker-0", "uid": "pod-a", "jobUid": "owned-job", "node": "node-worker",
                             "gateImageID": "docker-pullable://kubeml-controller@sha256:" + "1" * 64,
                             "gateStartedAt": "time", "imageID": "docker-pullable://kubeml-pytorch@sha256:" + "3" * 64,
                             "startedAt": "time"}}]
        records = []
        verify = getattr(client, "verify_attempt_images", None)
        assert verify is not None, "must check actual Pod images in node CRI"
        with pytest.raises(ValueError, match="config"):
            verify(history, {"owned-job"}, records)
    assert calls == [("node-worker", "kubeml-controller@sha256:" + "1" * 64),
                     ("node-worker", "kubeml-pytorch@sha256:" + "3" * 64)]
    assert records[0]["config_id"] == expected and records[1]["config_id"] == stale


@pytest.mark.parametrize("containerd_store,tamper,stale_cache", [
    (True, False, False), (True, True, False), (True, False, True), (False, False, False),
])
def test_preloaded_images_match_the_selected_docker_config(containerd_store, tamper, stale_cache):
    config_id = "sha256:" + "a" * 64
    index_id = "sha256:" + "b" * 64
    media_type = "application/vnd.oci.image.manifest.v1+json"
    blob = b'{ "config": {"digest": "' + config_id.encode() + b'"}, "schemaVersion": 2 }\r\n'
    manifest_id = "sha256:" + sha256(blob).hexdigest()
    client = object.__new__(cluster.Cluster)
    client.docker = ("docker",)
    client.node_ids = {"kind-control-plane": "docker-node-id"}
    nodes = [{"metadata": {"name": "kind-control-plane"}, "status": {"nodeInfo": {
        "operatingSystem": "linux", "architecture": "arm64", "containerRuntimeVersion": "containerd://2.1",
    }}}]

    def docker(*args, **kwargs):
        if args[:3] == ("docker", "image", "inspect"):
            response = {"Id": config_id, "Os": "linux", "Architecture": "arm64"}
            if not containerd_store:
                assert "--platform=linux/arm64" not in args
            elif "--platform=linux/arm64" in args:
                assert args[-1] == index_id  # Platform selection is pinned to the captured index, not the mutable tag.
                response.update(Id=manifest_id, Descriptor={"digest": manifest_id, "mediaType": media_type})
            else:
                assert args[-1] in cluster.IMAGE_TAGS.values()
                response.update(Id=index_id, Descriptor={"digest": index_id, "mediaType": "application/vnd.oci.image.index.v1+json"})
            return json.dumps([response])
        if args[:4] == ("docker", "exec", "docker-node-id", "ctr"):
            assert args[-1] == manifest_id and kwargs.get("binary")
            return blob + b" " if tamper else blob
        assert args[:5] == ("docker", "exec", "docker-node-id", "crictl", "inspecti")
        return json.dumps({"status": {"id": ("sha256:" + "c" * 64) if stale_cache else config_id}})

    images, loaded, host = {}, {}, {}
    with patch.object(cluster, "command", side_effect=docker):
        if tamper or stale_cache:
            with pytest.raises(ValueError, match="content digest mismatch" if tamper else "differs from local Docker"):
                client.capture_images(nodes, images, loaded, host)
        else:
            client.capture_images(nodes, images, loaded, host)
            assert images == dict.fromkeys(("controller", "pytorch", "lora"), config_id)
            assert loaded == {"kind-control-plane": images}
            assert host["controller"]["target_digest"] == (index_id if containerd_store else config_id)
            assert host["controller"]["platform_manifest_digest"] == (manifest_id if containerd_store else None)
            assert host["controller"]["config_id"] == config_id


def test_source_provenance_changes_with_measurement_source_not_results(tmp_path):
    for path in ("bench/run.py", "bench/results/summary.csv", "bench/test_replay.py", "charts/kubeml/Chart.yaml"):
        file = tmp_path / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("original")
    provenance = getattr(run, "source_provenance", None)
    assert provenance is not None, "raw output needs reproducible content hashes"
    before = provenance(tmp_path)
    for path in ("bench/results/summary.csv", "bench/test_replay.py"):
        (tmp_path / path).write_text("changed")
    assert provenance(tmp_path) == before
    (tmp_path / "bench/run.py").write_text("changed")
    after = provenance(tmp_path)
    assert after["source_sha256"] != before["source_sha256"] and after["chart_sha256"] == before["chart_sha256"]
    (tmp_path / "charts/kubeml/Chart.yaml").write_text("changed")
    assert provenance(tmp_path)["chart_sha256"] != before["chart_sha256"]
