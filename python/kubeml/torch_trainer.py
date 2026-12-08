"""Optimizer-boundary checkpoints for deterministic single-process PyTorch.

Only restore trusted payloads from your own job. The trainer does not promise
identical results across devices, framework versions or distributed layouts.
"""

import json
import random
import time
from collections.abc import Callable
from contextlib import contextmanager
from pathlib import Path

import numpy as np
import torch

from .checkpoint import InvalidCheckpoint, Version
from .protocol import Control, Progress
from .worker import Worker


def _rng_state() -> dict:
    return {
        "python": random.getstate(), "numpy": np.random.get_state(), "cpu": torch.random.get_rng_state(),
        "cuda": torch.cuda.get_rng_state_all() if torch.cuda.is_available() else None,
    }


def _restore_rng(state: dict) -> None:
    random.setstate(state["python"])
    np.random.set_state(state["numpy"])
    torch.random.set_rng_state(state["cpu"])
    if state["cuda"] is not None:
        torch.cuda.set_rng_state_all(state["cuda"])


def _order(size: int, seed: int, epoch: int) -> torch.Tensor:
    generator = torch.Generator().manual_seed(seed + epoch)
    return torch.randperm(size, generator=generator)


def _check_bundle_step(path: Path, step: int) -> None:
    manifest = path / "manifest.json"
    if manifest.exists() and json.loads(manifest.read_text(encoding="utf-8"))["step"] != step:
        raise InvalidCheckpoint("trainer progress does not match checkpoint manifest")


def _implementation(obj) -> str:
    cls = type(obj)
    return f"{cls.__module__}.{cls.__qualname__}"

_Observer = Callable[[str, int, dict], None]



class _Attempt:
    """Consume control and publish checkpoint/report state on the trainer thread."""

    def __init__(self, worker: Worker, checkpoint_every: int, *, observe: _Observer | None = None,
                 mute_telemetry_active_ns: tuple[int, int] | None = None):
        if checkpoint_every < 1:
            raise ValueError("checkpoint_every must be positive")
        self.worker = worker
        self.checkpoint_every = checkpoint_every
        self.restore_ms = 0
        self._active_ns = 0
        self._start_ns = None
        self._first_update = True
        self._next_report_ns = 0
        self._sequence = 0
        self._last_step = None
        self.observe = observe
        self._mute = mute_telemetry_active_ns

    @contextmanager
    def watch_control(self):
        with self.worker.observe_control() as consume:
            self._consume_control = consume
            yield self.check_control()

    def check_control(self, *, refresh: bool = False) -> Control:
        return self._consume_control(refresh=refresh)

    def before_update(self) -> None:
        if self._first_update:
            self.end_work()
            self.check_control(refresh=True)
            self.start_work()
            self._first_update = False
        else:
            self.check_control()

    def start_work(self) -> None:
        self._start_ns = time.monotonic_ns()

    def end_work(self) -> None:
        if self._start_ns is not None:
            self._active_ns += time.monotonic_ns() - self._start_ns
            self._start_ns = None

    def should_save(self, step: int, *, final: bool = False) -> bool:
        self.check_control()
        return (self.worker._checkpoint_pending
                or (self._last_step != step and
                    (final or step % self.checkpoint_every == 0 or self.worker.termination_requested)))

    def save(self, step: int, write_payload: Callable[[Path], None]) -> None:
        if self._last_step == step and not self.worker._checkpoint_pending:
            return
        version = Version(self.worker.attempt, self._sequence + 1)
        if self.observe is None:
            self.worker.checkpoint(version, step, self._active_ns // 1_000_000, write_payload)
        else:
            start = time.monotonic_ns()
            manifest = self.worker.checkpoint(version, step, self._active_ns // 1_000_000, write_payload)
            self.observe("checkpoint", step, {
                "durationNs": time.monotonic_ns() - start,
                "bundle": [version.attempt, version.sequence,
                           next(f.sha256 for f in manifest.files if f.path == "training.pt")],
            })
        self._sequence = version.sequence
        self._last_step = step
        self.report(step, force=True)
        self.worker.store.prune(self.check_control().retain_versions)

    def report(self, step: int, *, force: bool = False) -> None:
        if force or time.monotonic_ns() >= self._next_report_ns:
            if self._mute is not None and self._mute[0] <= self._active_ns < self._mute[1]:
                if self.observe is not None:
                    self.observe("muted", step, {"activeNs": self._active_ns})
                self._next_report_ns = time.monotonic_ns() + 1_000_000_000
                return
            self.worker.report(Progress(True, step, self._active_ns // 1_000_000, self.restore_ms))
            self._next_report_ns = time.monotonic_ns() + 1_000_000_000


class SeekableSampler:
    """An infinite stream of per-epoch permutations with a sample cursor."""

    def __init__(self, size: int, *, seed: int):
        if size < 1:
            raise ValueError("sampler requires a nonempty dataset")
        self.size = size
        self.seed = seed
        self.cursor = 0
        self._epoch = -1
        self._indices = None

    def seek(self, cursor: int) -> None:
        self.cursor = cursor

    def __next__(self) -> int:
        epoch, offset = divmod(self.cursor, self.size)
        if epoch != self._epoch:
            self._indices = _order(self.size, self.seed, epoch)
            self._epoch = epoch
        self.cursor += 1
        return self._indices[offset].item()


class TorchCheckpointAdapter:
    """One sample and one optimizer update per step; ``loss(index)`` computes a scalar."""

    def __init__(self, model, optimizer, scheduler, sampler: SeekableSampler):
        self.model = model
        self.optimizer = optimizer
        self.scheduler = scheduler
        self.sampler = sampler
        self.global_step = 0
        self.loss_sum = 0.0

    def step(self, loss: Callable[[int], torch.Tensor]) -> None:
        self._step(loss)

    def _step(self, loss: Callable[[int], torch.Tensor], before_update: Callable[[], None] | None = None) -> None:
        self.model.train()
        self.optimizer.zero_grad(set_to_none=True)
        value = loss(next(self.sampler))
        value.backward()
        if before_update is not None:
            before_update()
        self.optimizer.step()
        self.scheduler.step()
        self.global_step += 1
        self.loss_sum += value.item()

    def save(self, path: Path) -> None:
        torch.save({
            "format": 2, "model": self.model.state_dict(), "optimizer": self.optimizer.state_dict(),
            "optimizer_type": _implementation(self.optimizer), "scheduler_type": _implementation(self.scheduler),
            "scheduler": self.scheduler.state_dict(), "rng": _rng_state(), "step": self.global_step,
            "sampler": (self.sampler.size, self.sampler.seed, self.sampler.cursor), "loss_sum": self.loss_sum,
        }, path / "training.pt")

    def restore(self, path: Path) -> int:
        try:
            # Includes Python and NumPy RNG state; only load this job's trusted bundles.
            state = torch.load(path / "training.pt", map_location="cpu", weights_only=False)
            size, seed, cursor = state["sampler"]
            step = state["step"]
            if (state["format"] != 2 or (size, seed) != (self.sampler.size, self.sampler.seed)
                    or type(step) is not int or step < 0 or cursor != step):
                raise InvalidCheckpoint("incompatible PyTorch state or sampler progress")
            for component in ("optimizer", "scheduler"):
                if state[f"{component}_type"] != _implementation(getattr(self, component)):
                    raise InvalidCheckpoint(f"checkpoint uses a different PyTorch {component} implementation")
            _check_bundle_step(path, step)
            self.model.load_state_dict(state["model"])
            self.optimizer.load_state_dict(state["optimizer"])
            self.scheduler.load_state_dict(state["scheduler"])
            self.sampler.seek(cursor)
            self.global_step = step
            self.loss_sum = state["loss_sum"]
            _restore_rng(state["rng"])
        except (OSError, RuntimeError, ValueError, TypeError, KeyError, EOFError) as error:
            raise InvalidCheckpoint(f"cannot restore PyTorch state from {path.name}") from error
        return step

    def train(self, loss: Callable[[int], torch.Tensor], *, max_steps: int, worker: Worker,
              checkpoint_every: int, observe: _Observer | None = None,
              mute_telemetry_active_ns: tuple[int, int] | None = None) -> int:
        """Train; opt-in observation and active-time muting are for benchmark fixtures."""
        attempt = _Attempt(worker, checkpoint_every, observe=observe,
                           mute_telemetry_active_ns=mute_telemetry_active_ns)
        with attempt.watch_control() as control:
            return self._train(loss, max_steps, attempt, control)

    def _train(self, loss, max_steps: int, attempt: _Attempt, control: Control) -> int:
        worker = attempt.worker
        start = time.monotonic_ns()
        path = worker.store.restore_latest(required=control.must_restore, allow_older=control.allow_older_fallback)
        if path is not None:
            self.restore(path)
            if self.global_step > max_steps:
                raise InvalidCheckpoint("PyTorch checkpoint exceeds the requested step budget")
            restore_ns = time.monotonic_ns() - start
            attempt.restore_ms = restore_ns // 1_000_000
            if attempt.observe is not None:
                manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
                version = manifest["version"]
                attempt.observe("resume", self.global_step, {
                    "durationNs": restore_ns,
                    "bundle": [version["attempt"], version["sequence"],
                               next(f["sha256"] for f in manifest["files"] if f["path"] == "training.pt")],
                })
            attempt.check_control()
        elif attempt.observe is not None:
            attempt.observe("start", 0, {})
        if self.global_step == max_steps:
            attempt.report(self.global_step)
        while self.global_step < max_steps and not worker.termination_requested:
            if attempt.observe is not None:
                attempt.observe("begin", self.global_step + 1, {})
                step_start = time.monotonic_ns()
            attempt.start_work()
            self._step(loss, attempt.before_update)
            attempt.end_work()
            if attempt.observe is not None:
                attempt.observe("step", self.global_step, {"durationNs": time.monotonic_ns() - step_start})
            if attempt.should_save(self.global_step, final=self.global_step == max_steps):
                attempt.save(self.global_step, self.save)
            else:
                attempt.report(self.global_step)
        # A signal can arrive during telemetry, after the last boundary check.
        if worker.termination_requested and self.global_step > 0 and attempt.should_save(self.global_step):
            attempt.save(self.global_step, self.save)
        if attempt.observe is not None:
            attempt.observe("end", self.global_step, {"signal": worker.termination_requested})
        return self.global_step
