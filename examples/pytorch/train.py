"""Run from the trainer image or use the local SDK fixture in pytest."""

import argparse
import json
import os
import random
import time
from contextlib import contextmanager
from pathlib import Path

import numpy as np
import torch

from kubeml.checkpoint import CheckpointWriteError, InvalidCheckpoint
from kubeml.torch_trainer import SeekableSampler, TorchCheckpointAdapter
from kubeml.worker import Worker


def mute_window(value: str) -> tuple[int, int]:
    try:
        start, end = (int(part) for part in value.split(":"))
        if 0 <= start < end:
            return start * 1_000_000_000, end * 1_000_000_000
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected nonnegative START:END attempt-active seconds with START < END")


@contextmanager
def event_log(path: Path | None, worker: Worker):
    if path is None:
        yield None
        return
    with path.open("a", encoding="utf-8") as log:
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

        def emit(event: str, step: int, data: dict) -> None:
            record = {"event": event, "step": step, "attempt": worker.attempt, "podUid": worker.pod_uid,
                      "monoNs": time.monotonic_ns(), "wallNs": time.time_ns(), **data}
            log.write(json.dumps(record, separators=(",", ":")) + "\n")
            log.flush()
            os.fsync(log.fileno())

        yield emit


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=int, default=300)
    parser.add_argument("--seed", type=int, default=19)
    parser.add_argument("--checkpoint-every", type=int, default=10)
    parser.add_argument("--step-delay-ms", type=int, default=100)
    parser.add_argument("--mute-telemetry-active-seconds", type=mute_window, metavar="START:END",
                        help="benchmark only: suppress reports, not control or durable writes")
    parser.add_argument("--event-log", type=Path, help="benchmark only: append fsynced JSONL to the job PVC")
    args = parser.parse_args()
    if min(args.steps, args.checkpoint_every) < 1 or args.step_delay_ms < 0:
        parser.error("steps and checkpoint interval must be positive; delay must be nonnegative")

    worker = Worker.from_env()
    torch.set_num_threads(1)
    random.seed(args.seed)
    np.random.seed(args.seed)
    torch.manual_seed(args.seed)
    features = torch.randn(31, 8)
    labels = features.sum(dim=1, keepdim=True)
    model = torch.nn.Sequential(torch.nn.Linear(8, 16), torch.nn.ReLU(), torch.nn.Dropout(0.2),
                                torch.nn.Linear(16, 1))
    optimizer = torch.optim.AdamW(model.parameters(), lr=0.01)
    scheduler = torch.optim.lr_scheduler.StepLR(optimizer, step_size=10, gamma=0.95)
    trainer = TorchCheckpointAdapter(model, optimizer, scheduler, SeekableSampler(len(features), seed=args.seed))

    def loss(index: int) -> torch.Tensor:
        if args.step_delay_ms:
            time.sleep(args.step_delay_ms / 1000)
        return torch.nn.functional.mse_loss(model(features[index]), labels[index])

    try:
        with event_log(args.event_log, worker) as observe:
            step = trainer.train(loss, max_steps=args.steps, worker=worker, checkpoint_every=args.checkpoint_every,
                                 observe=observe, mute_telemetry_active_ns=args.mute_telemetry_active_seconds)
    except (InvalidCheckpoint, CheckpointWriteError) as error:
        parser.exit(error.exit_code, f"{error}\n")
    print(f"Completed optimizer steps: {step}", flush=True)
    if worker.termination_requested:
        raise SystemExit(143)


if __name__ == "__main__":
    main()
