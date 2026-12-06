"""Run from the trainer image or use the local SDK fixture in pytest."""

import argparse
import random
import time

import numpy as np
import torch

from kubeml.checkpoint import CheckpointWriteError, InvalidCheckpoint
from kubeml.torch_trainer import SeekableSampler, TorchCheckpointAdapter
from kubeml.worker import Worker


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=int, default=300)
    parser.add_argument("--seed", type=int, default=19)
    parser.add_argument("--checkpoint-every", type=int, default=10)
    parser.add_argument("--step-delay-ms", type=int, default=100)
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
        step = trainer.train(loss, max_steps=args.steps, worker=worker, checkpoint_every=args.checkpoint_every)
    except (InvalidCheckpoint, CheckpointWriteError) as error:
        parser.exit(error.exit_code, f"{error}\n")
    print(f"Completed optimizer steps: {step}", flush=True)
    if worker.termination_requested:
        raise SystemExit(143)


if __name__ == "__main__":
    main()
