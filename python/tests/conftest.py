import json
import runpy
import signal
import sys
from pathlib import Path

import pytest

from kubeml.worker import Worker


@pytest.fixture
def attempt(tmp_path, monkeypatch):
    """Use the real SDK and filesystem; replace only the ConfigMap transport."""
    monkeypatch.setattr(signal, "signal", lambda *_: None)

    def create(run, number=1, *, request=None, on_control=None, on_report=None):
        root = tmp_path.resolve() / run
        root.mkdir(exist_ok=True)
        control = {
            "attemptId": f"local/{number}", "permitPodUid": "pod", "mustRestore": number > 1,
            "allowOlderFallback": False, "retainVersions": 2,
        }
        if request is not None:
            control["checkpointRequest"] = {"id": request, "deadline": "2030-01-01T00:00:00Z"}
        reports = []

        def transport(method, path, body=None):
            if (method, path) == ("GET", f"/configmaps/km-local-{number}-ctl"):
                if on_control is not None:
                    on_control(control)
                return {"data": {"control.json": json.dumps(control)}}
            assert path == f"/configmaps/km-local-{number}-report"
            if method == "GET":
                if on_report is not None:
                    on_report(method, None)
                return {"metadata": {"resourceVersion": str(len(reports) + 1)},
                        "data": {"report.json": json.dumps(reports[-1])} if reports else {}}
            assert method == "PATCH"
            assert body["metadata"]["resourceVersion"] == str(len(reports) + 1)
            report = json.loads(body["data"]["report.json"])
            if on_report is not None:
                on_report(method, report)
            reports.append(report)
            return {}

        for name, value in {
            "JOB_UID": "local", "ATTEMPT_ID": f"local/{number}", "NAMESPACE": "test", "POD_UID": "pod",
            "CONTROL_NAME": f"km-local-{number}-ctl", "REPORT_NAME": f"km-local-{number}-report",
        }.items():
            monkeypatch.setenv(f"KUBEML_{name}", value)

        def api(method, path, body=None):
            return transport(method, path.removeprefix("/api/v1/namespaces/test"), body)

        return Worker.from_env(transport=api, checkpoint_root=root), reports

    return create


@pytest.fixture
def run_example(attempt, tmp_path, monkeypatch):
    def run(name):
        worker, reports = attempt(name)
        recovery, resumed_reports = attempt(name, 2)
        monkeypatch.setattr(Worker, "from_env", lambda: worker)
        monkeypatch.setenv("HF_HUB_OFFLINE", "1")
        monkeypatch.setenv("TRANSFORMERS_OFFLINE", "1")
        monkeypatch.chdir(tmp_path)
        script = Path(__file__).resolve().parents[2] / "examples" / name / "train.py"
        monkeypatch.setattr(sys, "argv", [str(script), "--steps", "2", "--seed", "19",
                                           "--checkpoint-every", "1", "--step-delay-ms", "0"])
        runpy.run_path(str(script), run_name="__main__")
        path = worker.store.restore_latest(required=True, allow_older=False)
        assert json.loads((path / "manifest.json").read_text())["step"] == 2
        assert [report["checkpoint"]["step"] for report in reports if "checkpoint" in report] == [1, 2]
        monkeypatch.setattr(Worker, "from_env", lambda: recovery)
        runpy.run_path(str(script), run_name="__main__")
        assert [(report["step"], report.get("checkpoint")) for report in resumed_reports] == [(2, None)]
        return path

    return run
