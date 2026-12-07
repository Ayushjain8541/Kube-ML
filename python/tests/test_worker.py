import json
import signal
import ssl
from urllib.error import HTTPError

import pytest

from kubeml.checkpoint import CheckpointWriteError, Version
from kubeml.protocol import Progress
from kubeml.worker import Worker

UID = "12345678-1234-1234-1234-123456789012"
ATTEMPT = f"{UID}/2"
BASE = "km-12345678123412341234123456789012-2"
CTL = f"/api/v1/namespaces/training/configmaps/{BASE}-ctl"
REPORT = f"/api/v1/namespaces/training/configmaps/{BASE}-report"


class ConfigMaps:
    def __init__(self):
        self.control = {"attemptId": ATTEMPT, "permitPodUid": "pod-uid", "mustRestore": True,
                        "allowOlderFallback": True, "retainVersions": 2}
        self.reports = []
        self.version = "3"
        self.current = {"attemptId": ATTEMPT, "seq": 4, "checkpointCapable": True,
                        "activeMillis": 0, "step": 0, "restoreMillis": 0}
        self.conflict_seq = None

    def request(self, request_id):
        self.control["checkpointRequest"] = {"id": request_id, "deadline": "2030-02-03T04:05:06.123456789Z"}

    def __call__(self, method, path, body=None):
        if (method, path) == ("GET", CTL):
            return {"data": {"control.json": json.dumps(self.control)}}
        if (method, path) == ("GET", REPORT):
            return {"metadata": {"resourceVersion": self.version},
                    "data": {"report.json": json.dumps(self.current)}}
        assert (method, path) == ("PATCH", REPORT)
        assert body["metadata"]["resourceVersion"] == self.version
        data = json.loads(body["data"]["report.json"])
        self.reports.append(data)
        self.version = str(int(self.version) + 1)
        if self.conflict_seq is not None:
            self.current["seq"] = self.conflict_seq
            self.conflict_seq = None
            raise HTTPError(path, 409, "conflict", {}, None)
        assert data["seq"] > self.current["seq"]
        self.current = data
        return {}


@pytest.fixture
def env(monkeypatch):
    for key, value in {
        "KUBEML_JOB_UID": UID, "KUBEML_ATTEMPT_ID": ATTEMPT,
        "KUBEML_CONTROL_NAME": f"{BASE}-ctl", "KUBEML_REPORT_NAME": f"{BASE}-report",
        "KUBEML_NAMESPACE": "training", "KUBEML_POD_UID": "pod-uid",
        "KUBERNETES_SERVICE_HOST": "10.0.0.1", "KUBERNETES_SERVICE_PORT_HTTPS": "443",
    }.items():
        monkeypatch.setenv(key, value)


@pytest.fixture
def worker(env, tmp_path, monkeypatch):
    cluster = ConfigMaps()
    monkeypatch.setattr(signal, "signal", lambda *_: None)
    return Worker.from_env(transport=cluster, checkpoint_root=tmp_path.resolve()), cluster


def test_checkpoint_ack_only_after_commit(worker):
    worker, cluster = worker
    write = lambda path: (path / "state").write_bytes(b"snapshot")
    worker.checkpoint(Version(2, 1), 7, 60, write)
    cluster.request("freeze")
    control = worker.poll()
    assert control.permit_pod_uid == "pod-uid"
    assert control.must_restore and control.allow_older_fallback and control.retain_versions == 2
    assert control.checkpoint_request.deadline == "2030-02-03T04:05:06.123456789Z"

    def fail(path):
        write(path)
        raise OSError("no space")

    with pytest.raises(CheckpointWriteError):
        worker.checkpoint(Version(2, 2), 8, 80, fail)
    worker.report(Progress(checkpoint_capable=True, step=8, active_ms=80))
    assert all("ackRequestId" not in report for report in cluster.reports)
    assert cluster.current["checkpoint"]["sequence"] == 1

    worker.checkpoint(Version(2, 2), 8, 80, write)
    worker.poll()  # Seeing the same request again must not invalidate the completed save.
    worker.report(Progress(checkpoint_capable=True, step=8, active_ms=80, restore_ms=14))
    report = cluster.current
    assert report["attemptId"] == ATTEMPT
    assert report["ackRequestId"] == "freeze"
    assert report["activeMillis"] == 80 and report["step"] == 8
    assert report["checkpointCapable"] is True and report["restoreMillis"] == 14
    checkpoint = report["checkpoint"]
    assert type(checkpoint.pop("writeMillis")) is int
    assert checkpoint == {"attempt": 2, "sequence": 2, "step": 8, "activeMillis": 80}

    cluster.request("new-freeze")
    worker.poll()
    worker.report(Progress(checkpoint_capable=True, step=9, active_ms=90))
    assert "ackRequestId" not in cluster.current
    assert cluster.current["checkpoint"]["sequence"] == 2


def test_worker_commit_is_not_report_evidence_until_reported(worker):
    worker, cluster = worker
    cluster.request("freeze")
    worker.poll()
    before = cluster.current.copy()

    worker.checkpoint(Version(2, 1), 8, 80, lambda path: (path / "state").write_bytes(b"snapshot"))

    restored = worker.store.restore_latest(allow_older=False, required=True)
    assert (restored / "state").read_bytes() == b"snapshot"
    assert cluster.current == before and "checkpoint" not in cluster.current and "ackRequestId" not in cluster.current


def test_report_conflict_rereads_resource_version_and_uses_newer_sequence(worker):
    worker, cluster = worker
    cluster.conflict_seq = 12
    worker.report(Progress(checkpoint_capable=False, step=5, active_ms=100))
    worker.report(Progress(checkpoint_capable=False, step=6, active_ms=120))
    assert [report["seq"] for report in cluster.reports] == [5, 13, 14]
    assert cluster.current["step"] == 6
    assert "checkpoint" not in cluster.current


def test_request_from_unpermitted_pod_is_not_acknowledged(worker):
    worker, cluster = worker
    cluster.request("freeze")
    cluster.control["permitPodUid"] = "another-pod"
    worker.poll()
    worker.checkpoint(Version(2, 1), 8, 80, lambda path: (path / "state").write_bytes(b"snapshot"))
    cluster.control["permitPodUid"] = "pod-uid"
    worker.poll()
    worker.report(Progress(checkpoint_capable=True, step=8, active_ms=80))
    assert "ackRequestId" not in cluster.current


def test_foreign_attempt_control_is_rejected(worker):
    worker, cluster = worker
    cluster.control["attemptId"] = "different-job/2"
    with pytest.raises(ValueError, match="attempt"):
        worker.poll()


def test_sigterm_handler_only_marks_termination(env, tmp_path, monkeypatch):
    handlers = {}
    monkeypatch.setattr(signal, "signal", handlers.__setitem__)

    def unexpected_call(*_):
        pytest.fail("signal handler contacted Kubernetes")

    worker = Worker.from_env(transport=unexpected_call, checkpoint_root=tmp_path.resolve())
    assert not worker.termination_requested
    handlers[signal.SIGTERM](signal.SIGTERM, None)
    assert worker.termination_requested
    assert not list(tmp_path.iterdir())


def test_default_rest_get_uses_projected_identity_and_verified_tls(env, monkeypatch):
    import kubeml.worker as worker_module

    cluster = ConfigMaps()
    monkeypatch.setattr(signal, "signal", lambda *_: None)
    verified_context = ssl.create_default_context()

    def context(*, cafile):
        assert str(cafile) == "/var/run/kubeml/token/ca.crt"
        return verified_context

    def token(path, *, encoding):
        assert str(path) == "/var/run/kubeml/token/token"
        assert encoding == "utf-8"
        return "projected-token\n"

    class Opener:
        def open(self, request, *, timeout):
            assert request.full_url == f"https://10.0.0.1:443{CTL}"
            assert request.get_method() == "GET"
            assert request.get_header("Authorization") == "Bearer projected-token"
            assert timeout > 0
            from io import BytesIO
            return BytesIO(json.dumps(cluster("GET", CTL)).encode())

    def build_opener(*handlers):
        https = next(handler for handler in handlers if hasattr(handler, "_context"))
        assert https._context is verified_context
        assert https._context.check_hostname and https._context.verify_mode == ssl.CERT_REQUIRED
        return Opener()

    monkeypatch.setattr(worker_module.ssl, "create_default_context", context)
    monkeypatch.setattr(worker_module.Path, "read_text", token)
    monkeypatch.setattr(worker_module, "build_opener", build_opener)
    assert Worker.from_env().poll().attempt_id == ATTEMPT
