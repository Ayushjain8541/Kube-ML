"""Train a synthetic BERT from a local config; no Hub model or data is needed."""

import argparse
import time
from tempfile import TemporaryDirectory

import torch
from peft import LoraConfig, TaskType, get_peft_model
from transformers import BertConfig, BertForSequenceClassification, TrainerCallback, TrainingArguments, set_seed

from kubeml.checkpoint import CheckpointWriteError, InvalidCheckpoint
from kubeml.peft_trainer import CheckpointingTrainer
from kubeml.worker import Worker


class StepDelay(TrainerCallback):
    def __init__(self, delay_ms: int):
        self.delay = delay_ms / 1000

    def on_step_end(self, args, state, control, **kwargs):
        time.sleep(self.delay)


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
    set_seed(args.seed)
    config = BertConfig(vocab_size=64, hidden_size=16, num_hidden_layers=1, num_attention_heads=2,
                        intermediate_size=32, max_position_embeddings=16, num_labels=2)
    model = get_peft_model(BertForSequenceClassification(config), LoraConfig(
        task_type=TaskType.SEQ_CLS, target_modules=["query", "value"], r=2, lora_dropout=0.2,
    ))
    dataset = [{"input_ids": [i + 1, 2 * i + 1, 3], "labels": i % 2} for i in range(31)]
    with TemporaryDirectory() as output:
        trainer = CheckpointingTrainer(
            model=model, train_dataset=dataset, worker=worker, checkpoint_every=args.checkpoint_every,
            base_model_id=f"synthetic-bert-v1:seed={args.seed}",
            args=TrainingArguments(output_dir=output, use_cpu=True, seed=args.seed, max_steps=args.steps,
                                   per_device_train_batch_size=1, save_strategy="no", report_to=[], disable_tqdm=True),
            callbacks=[StepDelay(args.step_delay_ms)] if args.step_delay_ms else [],
        )
        try:
            result = trainer.train_from_store(required=False, allow_older=True)
        except (InvalidCheckpoint, CheckpointWriteError) as error:
            parser.exit(error.exit_code, f"{error}\n")
    print(f"Completed optimizer steps: {result.global_step}", flush=True)
    if worker.termination_requested:
        raise SystemExit(143)


if __name__ == "__main__":
    main()
