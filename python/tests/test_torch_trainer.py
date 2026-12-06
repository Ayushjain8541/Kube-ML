import random
from threading import Event

import pytest

np = pytest.importorskip("numpy")
torch = pytest.importorskip("torch")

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


def test_torch_entrypoint_smoke(run_example):
    payload = run_example("pytorch")
    state = torch.load(payload / "training.pt", map_location="cpu", weights_only=False)
    assert state["optimizer"]["state"][0]["step"].item() == 2
