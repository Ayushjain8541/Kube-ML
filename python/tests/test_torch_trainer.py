import random
from datetime import UTC, datetime, timedelta
from threading import Event, Thread
from urllib.error import HTTPError

import pytest

np = pytest.importorskip("numpy")
torch = pytest.importorskip("torch")

from kubeml import worker as worker_module
from kubeml.checkpoint import InvalidCheckpoint, Version
from kubeml.torch_trainer import SeekableSampler, TorchCheckpointAdapter


def make_trainer():
    random.seed(19)
    np.random.seed(19)
    torch.manual_seed(19)
    model = torch.nn.Sequential(torch.nn.Linear(2, 8), torch.nn.Tanh(), torch.nn.Dropout(0.3),
                                torch.nn.Linear(8, 1))
    optimizer = torch.optim.AdamW(model.parameters(), lr=0.01)
    scheduler = torch.optim.lr_scheduler.StepLR(optimizer, step_size=2, gamma=0.8)
    trainer = TorchCheckpointAdapter(model, optimizer, scheduler, SeekableSampler(5, seed=19))
    seen = []

    def loss(index):
        seen.append(index)
        x = torch.tensor([float(index), random.random() + np.random.random()])
        return (model(x) - index / 4).square().mean()

    return trainer, loss, seen


def test_torch_resume_matches_reference(attempt):
    reference, loss, reference_ids = make_trainer()
    for _ in range(8):
        reference.step(loss)

    first, loss, first_ids = make_trainer()
    worker, _ = attempt("split")
    for _ in range(3):
        first.step(loss)
    worker.checkpoint(Version(1, 1), 3, 0, first.save)
    fresh, loss, resumed_ids = make_trainer()
    recovery, _ = attempt("split", 2)
    path = recovery.store.restore_latest(required=True, allow_older=False)
    assert fresh.restore(path) == 3
    while fresh.global_step < 8:
        fresh.step(loss)

    assert len(set(reference_ids[:5])) == 5
    assert first_ids == reference_ids[:3]
    assert resumed_ids == reference_ids[3:] and resumed_ids[0] != reference_ids[0]
    assert fresh.global_step == reference.global_step == 8
    assert fresh.scheduler.get_last_lr() == reference.scheduler.get_last_lr()
    assert fresh.loss_sum == pytest.approx(reference.loss_sum, abs=1e-6)
    torch.testing.assert_close(fresh.model.state_dict(), reference.model.state_dict(), rtol=1e-5, atol=1e-6)
    torch.testing.assert_close(fresh.optimizer.state_dict(), reference.optimizer.state_dict(), rtol=1e-5, atol=1e-6)


@pytest.mark.parametrize("interval, expected_steps", [(1, [1, 2, 3]), (100, [1, 3])])
def test_torch_request_acknowledged_once(attempt, interval, expected_steps):
    worker, reports = attempt("request", request="freeze")
    trainer, loss, seen = make_trainer()
    trainer.train(loss, max_steps=3, worker=worker, checkpoint_every=interval)
    assert len(seen) == 3
    assert reports[0]["ackRequestId"] == "freeze"
    assert [r["checkpoint"]["step"] for r in reports] == expected_steps
    assert [r["checkpoint"]["sequence"] for r in reports] == list(range(1, len(expected_steps) + 1))


def test_benchmark_mute_preserves_durable_checkpoint_and_restart_provenance(attempt):
    first, loss, _ = make_trainer()
    writer, reports = attempt("measured")
    events = []

    def observe(event, step, data):
        events.append((event, step, data))

    first.train(loss, max_steps=2, worker=writer, checkpoint_every=1,
                observe=observe, mute_telemetry_active_ns=(0, 10**18))
    assert not reports
    assert [step for event, step, _ in events if event == "step"] == [1, 2]
    assert all(data["durationNs"] > 0 for event, _, data in events if event == "step")
    commit = next(data for event, step, data in events if (event, step) == ("checkpoint", 2))

    resumed, loss, _ = make_trainer()
    reader, _ = attempt("measured", 2)
    events.clear()
    resumed.train(loss, max_steps=3, worker=reader, checkpoint_every=1, observe=observe)
    assert events[0][:2] == ("resume", 2)
    assert events[0][2]["bundle"] == commit["bundle"]
    assert [step for event, step, _ in events if event == "step"] == [3]


@pytest.mark.parametrize("phase", ["restore", "first-step", "before-update"])
def test_torch_revoked_permit_prevents_first_resumed_update(attempt, monkeypatch, phase):
    first, loss, _ = make_trainer()
    writer, _ = attempt("revoked")
    first.step(loss)
    writer.checkpoint(Version(1, 1), 1, 0, first.save)

    in_phase, revoked = Event(), Event()

    def on_control(control):
        if in_phase.is_set():
            control["permitPodUid"] = "another-pod"
            revoked.set()

    worker, reports = attempt("revoked", 2, on_control=on_control)
    fresh, loss, _ = make_trainer()
    restore = fresh.restore

    def revoke_during_restore(path):
        in_phase.set()
        assert revoked.wait(3), "no control read while checkpoint restore was blocked"
        return restore(path)

    def revoke_during_step(index):
        in_phase.set()
        if phase == "first-step":
            assert revoked.wait(3), "no control read while the first optimizer step was blocked"
        return loss(index)

    if phase == "restore":
        monkeypatch.setattr(fresh, "restore", revoke_during_restore)
    with pytest.raises(RuntimeError, match="permission"):
        fresh.train(loss if phase == "restore" else revoke_during_step, max_steps=3, worker=worker,
                    checkpoint_every=1)
    assert revoked.is_set() and fresh.global_step == 1 and reports == []
    torch.testing.assert_close(fresh.model.state_dict(), first.model.state_dict())


@pytest.mark.parametrize("change", ["optimizer", "scheduler"])
def test_torch_rejects_incompatible_optimizer_or_scheduler(tmp_path, change):
    first, loss, _ = make_trainer()
    first.step(loss)
    first.save(tmp_path)
    fresh, _, _ = make_trainer()
    if change == "optimizer":
        fresh.optimizer = torch.optim.SGD(fresh.model.parameters(), lr=0.01)
        fresh.scheduler = torch.optim.lr_scheduler.StepLR(fresh.optimizer, step_size=2, gamma=0.8)
    else:
        fresh.scheduler = torch.optim.lr_scheduler.ExponentialLR(fresh.optimizer, gamma=0.8)
    original = {name: tensor.clone() for name, tensor in fresh.model.state_dict().items()}

    with pytest.raises(InvalidCheckpoint, match=change):
        fresh.restore(tmp_path)
    assert fresh.global_step == 0 and fresh.optimizer.state == {}
    torch.testing.assert_close(fresh.model.state_dict(), original)


@pytest.mark.parametrize("change", ["replace", "expire", "revoke", "timeout"])
def test_torch_revalidates_ack_after_durable_publish(attempt, monkeypatch, change):
    deadline = datetime(2030, 1, 1, tzinfo=UTC)
    now = deadline - timedelta(seconds=1)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            assert tz is UTC
            return now

    monkeypatch.setattr(worker_module, "datetime", Clock, raising=False)
    publishing, changed = Event(), Event()

    def on_control(control):
        if changed.is_set():
            if change == "replace":
                control["checkpointRequest"]["id"] = "next"
            elif change == "revoke":
                control["permitPodUid"] = ""
            elif change == "timeout":
                raise TimeoutError("control refresh timed out")

    worker, reports = attempt("ack", request="original", on_control=on_control)
    trainer, loss, _ = make_trainer()
    save = trainer.save

    def blocked_save(path):
        save(path)
        if trainer.global_step == 1:
            publishing.set()
            assert changed.wait(3), "controller did not change state during publication"

    def controller():
        nonlocal now
        if publishing.wait(3):
            if change == "expire":
                now = deadline
            changed.set()

    monkeypatch.setattr(trainer, "save", blocked_save)
    thread = Thread(target=controller)
    thread.start()
    try:
        if change in ("revoke", "timeout"):
            expected_error = RuntimeError if change == "revoke" else TimeoutError
            with pytest.raises(expected_error, match="permission|timed out"):
                trainer.train(loss, max_steps=2, worker=worker, checkpoint_every=1)
        else:
            trainer.train(loss, max_steps=2, worker=worker, checkpoint_every=1)
    finally:
        thread.join()

    assert reports[0]["checkpoint"]["step"] == reports[0]["checkpoint"]["sequence"] == 1
    assert "ackRequestId" not in reports[0]
    if change == "replace":
        assert (reports[1]["checkpoint"]["sequence"], reports[1]["ackRequestId"]) == (2, "next")
    elif change == "expire":
        assert all("ackRequestId" not in report for report in reports)
    path = worker.store.restore_latest(required=True, allow_older=False)
    assert path.name == ("1-1" if change in ("revoke", "timeout") else "1-2")


@pytest.mark.parametrize("change", ["replace", "revoke", "expire", "timeout"])
def test_torch_revalidates_ack_for_each_report_patch(attempt, monkeypatch, change):
    deadline = datetime(2030, 1, 1, tzinfo=UTC)
    now = deadline - timedelta(seconds=1)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now

    monkeypatch.setattr(worker_module, "datetime", Clock)
    changed = Event()
    patches = []

    def on_control(control):
        if changed.is_set():
            if change == "replace":
                control["checkpointRequest"].update(id="next", deadline="2030-01-02T00:00:00Z")
            elif change == "revoke":
                control["permitPodUid"] = ""
            elif change == "timeout":
                raise TimeoutError("control refresh timed out")

    def on_report(method, report):
        nonlocal now
        if method == "GET":
            if change == "replace":
                changed.set()
            return
        patches.append(report)
        if len(patches) == 1 and change != "replace":
            if change == "expire":
                now = deadline
            changed.set()
            raise HTTPError("report", 409, "conflict", {}, None)

    worker, reports = attempt("ack-at-patch", request="original", on_control=on_control, on_report=on_report)
    trainer, loss, _ = make_trainer()
    if change in ("revoke", "timeout"):
        expected_error = RuntimeError if change == "revoke" else TimeoutError
        with pytest.raises(expected_error, match="permission|timed out"):
            trainer.train(loss, max_steps=1, worker=worker, checkpoint_every=100)
    else:
        trainer.train(loss, max_steps=3 if change == "replace" else 1, worker=worker, checkpoint_every=100)

    assert reports[0]["checkpoint"]["step"] == reports[0]["checkpoint"]["sequence"] == 1
    assert "ackRequestId" not in reports[0]
    if change == "replace":
        assert (reports[1]["checkpoint"]["sequence"], reports[1]["checkpoint"]["step"],
                reports[1].get("ackRequestId")) == (2, 2, "next")
    else:
        assert [patch.get("ackRequestId") for patch in patches] == ["original", None]
        assert worker.store.restore_latest(required=True, allow_older=False).name == "1-1"


def test_torch_entrypoint_smoke(run_example):
    payload = run_example("pytorch")
    state = torch.load(payload / "training.pt", map_location="cpu", weights_only=False)
    assert state["optimizer"]["state"][0]["step"].item() == 2
