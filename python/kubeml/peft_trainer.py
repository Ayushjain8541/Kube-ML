"""Single-process LoRA checkpointing for Transformers 4.55.4 and PEFT 0.17.1."""

import hashlib
import json
import pickle
import time
from contextlib import contextmanager
from pathlib import Path

import torch
from peft import PeftModel, PeftType
from safetensors import SafetensorError
from torch.utils.data import DataLoader, Sampler
from transformers import Trainer, TrainerState
from transformers.trainer import OPTIMIZER_NAME, SCALER_NAME, SCHEDULER_NAME, TRAINER_STATE_NAME
from transformers.trainer_callback import ExportableState, TrainerCallback
from transformers.trainer_utils import TrainOutput

from .checkpoint import InvalidCheckpoint
from .torch_trainer import _Attempt, _check_bundle_step, _order, _restore_rng, _rng_state
from .worker import Worker


@contextmanager
def _restore_payload(checkpoint, component: str):
    if checkpoint is None:
        yield
        return
    try:
        yield
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, IndexError, AttributeError, EOFError,
            pickle.UnpicklingError, SafetensorError) as error:
        raise InvalidCheckpoint(f"cannot restore LoRA {component} from {Path(checkpoint).name}") from error


class _CheckPermit(TrainerCallback):
    def __init__(self, attempt: _Attempt):
        self.attempt = attempt

    def on_pre_optimizer_step(self, args, state, control, **kwargs):
        self.attempt.before_update()


class _EpochSampler(Sampler):
    def __init__(self, size: int, seed: int):
        self.size = size
        self.seed = seed
        self.epoch = 0

    def __iter__(self):
        return iter(_order(self.size, self.seed, self.epoch).tolist())

    def __len__(self):
        return self.size


class _EpochLoader(DataLoader):
    def set_epoch(self, epoch: int) -> None:
        self.sampler.epoch = epoch


class CheckpointingTrainer(Trainer):
    """Restore the same frozen base weights and trainable LoRA adapter.

    Pass a pinned revision or deterministic initialization ID as ``base_model_id``,
    including any vocabulary or embedding changes to the frozen base. Use a
    deterministic map-style dataset and collator, stable batch geometry, and
    a single process/device; this is not a distributed Trainer checkpoint.
    """

    def __init__(self, *args, worker: Worker, base_model_id: str, checkpoint_every: int = 100, **kwargs):
        super().__init__(*args, **kwargs)
        if (not isinstance(self.model, PeftModel) or set(self.model.peft_config) != {"default"}
                or self.model.active_adapters != ["default"]
                or self.model.peft_config["default"].peft_type != PeftType.LORA or not base_model_id):
            raise ValueError("a pinned base model and one default LoRA adapter are required")
        args = self.args
        if (args.world_size != 1 or args.n_gpu > 1 or args.dataloader_num_workers != 0
                or args.ignore_data_skip or args.max_steps < 1 or self.is_deepspeed_enabled or self.is_fsdp_enabled):
            raise ValueError("resume requires one process/device, synchronous data loading and positive max_steps")
        if (args.save_only_model or args.push_to_hub or args.load_best_model_at_end
                or args.group_by_length or args.eval_on_start or args.save_strategy == "best"):
            raise ValueError("incompatible Trainer options for immutable LoRA checkpoints")
        self._attempt = _Attempt(worker, checkpoint_every)
        self._seed = args.seed if args.data_seed is None else args.data_seed
        self._size = len(self.train_dataset)
        batch_size, remainder = divmod(self._size, args.train_batch_size)
        batches = batch_size + int(bool(remainder) and not args.dataloader_drop_last)
        if batches == 0 or batches % args.gradient_accumulation_steps:
            raise ValueError("each epoch must contain a whole number of optimizer steps")
        config = self.model.get_base_model().config.to_json_string(use_diff=False).encode()
        adapter = self.model.peft_config["default"].to_dict()
        adapter_config = json.dumps(adapter, sort_keys=True, default=sorted).encode()
        self._contract = {
            "format": 1, "base_model_id": base_model_id, "base_config_sha256": hashlib.sha256(config).hexdigest(),
            "adapter_config_sha256": hashlib.sha256(adapter_config).hexdigest(),
            "data_size": self._size, "data_seed": self._seed, "batch_size": args.train_batch_size,
            "drop_last": args.dataloader_drop_last, "accumulation": args.gradient_accumulation_steps,
            "max_steps": args.max_steps, "scheduler": args.lr_scheduler_type.value,
            "scheduler_kwargs": args.lr_scheduler_kwargs, "optimizer": args.optim.value,
            "warmup_steps": args.get_warmup_steps(args.max_steps),
        }
        self._resume_path = None
        self._restore_start_ns = 0
        self._resume_loss = None
        self._pending_loss = None
        self.add_callback(_CheckPermit(self._attempt))

    def get_train_dataloader(self):
        # Trainer still owns epoch math and skip_first_batches. Recreate the
        # epoch order, but do not seek here as that would skip batches twice.
        dataset = self.train_dataset
        collator = self._get_collator_with_removed_columns(self.data_collator, description="Training")
        return _EpochLoader(dataset, batch_size=self.args.train_batch_size, collate_fn=collator,
                            sampler=_EpochSampler(self._size, self._seed), drop_last=self.args.dataloader_drop_last,
                            generator=torch.Generator().manual_seed(self._seed), pin_memory=self.args.dataloader_pin_memory)

    def _load_from_checkpoint(self, resume_from_checkpoint, model=None):
        with _restore_payload(resume_from_checkpoint, "adapter"):
            super()._load_from_checkpoint(resume_from_checkpoint, model)

    def _load_optimizer_and_scheduler(self, checkpoint):
        with _restore_payload(checkpoint, "optimizer or scheduler"):
            super()._load_optimizer_and_scheduler(checkpoint)

    def _load_scaler(self, checkpoint):
        with _restore_payload(checkpoint, "gradient scaler"):
            super()._load_scaler(checkpoint)

    def _load_rng_state(self, checkpoint):
        if self._resume_path is None:
            return
        self._attempt.check_control()
        with _restore_payload(checkpoint, "RNG state"):
            _restore_rng(torch.load(Path(checkpoint) / "rng_state.pth", map_location="cpu", weights_only=False))
        self._resume_path = None
        self._attempt.restore_ms = (time.monotonic_ns() - self._restore_start_ns) // 1_000_000

    def get_batch_samples(self, epoch_iterator, num_batches, device):
        # The pinned Trainer normally restores RNG *after* fetching the first
        # resumed batch mid-epoch. Move it before that fetch; its later hook
        # is then a no-op. The DataLoader's private generator isolates iterator creation.
        if self._resume_path is not None:
            self._load_rng_state(self._resume_path)
        self._attempt.start_work()
        return super().get_batch_samples(epoch_iterator, num_batches, device)

    def _maybe_log_save_evaluate(self, tr_loss, grad_norm, model, trial, epoch, ignore_keys_for_eval, start_time,
                                 learning_rate=None):
        self._attempt.end_work()
        if self._resume_loss is not None:
            self._total_loss_scalar = self._resume_loss["total"]
            self._globalstep_last_logged = self._resume_loss["last_logged"]
            tr_loss += self._resume_loss["pending"]
            self._resume_loss = None
        step = self.state.global_step
        if self._attempt.should_save(step, final=step == self.state.max_steps):
            self.control.should_save = True
        if self._attempt.worker.termination_requested:
            self.control.should_training_stop = True
        self._pending_loss = tr_loss
        saving = self.control.should_save
        super()._maybe_log_save_evaluate(tr_loss, grad_norm, model, trial, epoch, ignore_keys_for_eval, start_time,
                                        learning_rate=learning_rate)
        if not saving:
            self._attempt.report(step)
        # A signal delivered during a report/save still belongs to this
        # optimizer boundary, not the next one.
        if self._attempt.worker.termination_requested:
            self.control.should_training_stop = True
            if self._attempt.should_save(step):
                self._save_checkpoint(model, trial)
                self.control = self.callback_handler.on_save(self.args, self.state, self.control)
        self._pending_loss = None

    def _save_checkpoint(self, model, trial):
        def write(path: Path) -> None:
            self.store_flos()
            # Frozen base/embeddings come from the pinned model, not a Hub
            # lookup at save time. PEFT retains trainable adapter tensors.
            self.model.save_pretrained(path, safe_serialization=self.args.save_safetensors,
                                       save_embedding_layers=False)
            self._save_optimizer_and_scheduler(str(path))
            self._save_scaler(str(path))
            torch.save(_rng_state(), path / "rng_state.pth")
            callbacks = {}
            for callback in [*self.callback_handler.callbacks, self.control]:
                if isinstance(callback, ExportableState):
                    callbacks.setdefault(type(callback).__name__, []).append(callback.state())
            self.state.stateful_callbacks = {name: values[0] if len(values) == 1 else values
                                             for name, values in callbacks.items()}
            self.state.save_to_json(str(path / TRAINER_STATE_NAME))
            progress = {"contract": self._contract, "loss": {
                "total": self._total_loss_scalar, "pending": self._pending_loss.item(),
                "last_logged": self._globalstep_last_logged,
            }}
            (path / "kubeml_trainer.json").write_text(json.dumps(progress), encoding="utf-8")

        self._attempt.save(self.state.global_step, write)

    def train_from_store(self, *, required: bool, allow_older: bool) -> TrainOutput:
        """Resume from the PVC; the controller can require restore or forbid fallback."""
        with self._attempt.watch_control() as control:
            return self._train_from_store(control, required=required, allow_older=allow_older)

    def _train_from_store(self, control, *, required: bool, allow_older: bool) -> TrainOutput:
        self._restore_start_ns = time.monotonic_ns()
        path = self._attempt.worker.store.restore_latest(required=required or control.must_restore,
                                                         allow_older=allow_older and control.allow_older_fallback)
        if path is None:
            return self.train()
        try:
            progress = json.loads((path / "kubeml_trainer.json").read_text(encoding="utf-8"))
            contract = progress["contract"]
            for key in ("base_model_id", "base_config_sha256"):
                if contract[key] != self._contract[key]:
                    raise InvalidCheckpoint("LoRA checkpoint requires a different base model or config")
            if contract != self._contract:
                raise InvalidCheckpoint("incompatible LoRA checkpoint format, schedule or data geometry")
            weights = "adapter_model.safetensors" if self.args.save_safetensors else "adapter_model.bin"
            files = [weights, "adapter_config.json", OPTIMIZER_NAME, SCHEDULER_NAME, "rng_state.pth"]
            if self.accelerator.scaler is not None:
                files.append(SCALER_NAME)
            for name in files:
                if not (path / name).is_file():
                    raise InvalidCheckpoint(f"LoRA checkpoint is missing {name}")
            state = TrainerState.load_from_json(str(path / TRAINER_STATE_NAME))
            if not 0 < state.global_step <= self.args.max_steps or state.max_steps != self.args.max_steps:
                raise InvalidCheckpoint("invalid LoRA global step or step budget")
            _check_bundle_step(path, state.global_step)
            self._resume_path = path
            loss = progress["loss"]
            if (type(loss["last_logged"]) is not int or not 0 <= loss["last_logged"] <= state.global_step
                    or any(type(loss[key]) not in (int, float) for key in ("total", "pending"))):
                raise InvalidCheckpoint("invalid LoRA loss progress")
            self._resume_loss = loss
        except (OSError, KeyError, ValueError, TypeError) as error:
            raise InvalidCheckpoint(f"cannot read LoRA checkpoint metadata from {path.name}") from error
        if state.global_step < self.args.max_steps:
            return self.train(resume_from_checkpoint=str(path))

        # A previous attempt may have committed its final step and died
        # before exiting. Trainer's normal loop would take one extra step.
        self._load_from_checkpoint(str(path))
        self.create_optimizer_and_scheduler(num_training_steps=self.args.max_steps)
        self._load_optimizer_and_scheduler(str(path))
        self._load_scaler(str(path))
        self._load_rng_state(path)
        loss = (loss["total"] + loss["pending"]) / state.global_step
        self.state = state
        self._resume_loss = None
        self._attempt.report(state.global_step)
        return TrainOutput(state.global_step, loss, {"train_loss": loss})
