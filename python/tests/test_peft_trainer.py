import pytest

peft = pytest.importorskip("peft")
torch = pytest.importorskip("torch")
transformers = pytest.importorskip("transformers")

from kubeml.checkpoint import InvalidCheckpoint
from kubeml.peft_trainer import CheckpointingTrainer


class TerminateAfterThree(transformers.TrainerCallback):
    def __init__(self, worker):
        self.worker = worker

    def on_step_end(self, args, state, control, **kwargs):
        if state.global_step == 3:
            self.worker.termination_requested = True


class TrackingTrainer(CheckpointingTrainer):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.seen = []

    def training_step(self, model, inputs, num_items_in_batch=None):
        self.seen.extend(inputs.pop("sample_id").tolist())
        return super().training_step(model, inputs, num_items_in_batch)


def make_trainer(tmp_path, worker, *, size=5, positions=16, stop=False):
    transformers.set_seed(19)
    config = transformers.BertConfig(vocab_size=32, hidden_size=12, num_hidden_layers=1,
                                     num_attention_heads=2, intermediate_size=16,
                                     max_position_embeddings=positions, num_labels=2)
    model = peft.get_peft_model(transformers.BertForSequenceClassification(config), peft.LoraConfig(
        task_type=peft.TaskType.SEQ_CLS, target_modules=["query", "value"], r=2, lora_dropout=0.3,
    ))
    dataset = [{"input_ids": [i + 1, i + 3, i + 4], "labels": i % 2, "sample_id": i} for i in range(size)]
    args = transformers.TrainingArguments(
        output_dir=str(tmp_path), use_cpu=True, seed=19, per_device_train_batch_size=1,
        max_steps=8, learning_rate=0.005, save_strategy="no", logging_steps=5,
        remove_unused_columns=False, disable_tqdm=True, report_to=[],
    )
    return TrackingTrainer(model=model, args=args, train_dataset=dataset, worker=worker,
                           base_model_id="synthetic-bert:seed19", callbacks=[TerminateAfterThree(worker)] if stop else [])


@pytest.mark.parametrize("size", [3, 5], ids=["epoch-boundary", "interior-of-epoch"])
def test_peft_resume_matches_reference(tmp_path, attempt, size):
    reference = make_trainer(tmp_path / "reference", attempt("reference")[0], size=size)
    expected = reference.train_from_store(required=False, allow_older=False)

    first = make_trainer(tmp_path / "first", attempt("split")[0], size=size, stop=True)
    assert first.train_from_store(required=False, allow_older=False).global_step == 3
    fresh = make_trainer(tmp_path / "fresh", attempt("split", 2)[0], size=size)
    actual = fresh.train_from_store(required=True, allow_older=False)

    assert len(set(reference.seen[:size])) == size
    assert first.seen == reference.seen[:3] and fresh.seen == reference.seen[3:]
    assert fresh.seen[0] != reference.seen[0]
    assert fresh.state.global_step == actual.global_step == expected.global_step == 8
    assert actual.training_loss == pytest.approx(expected.training_loss, abs=1e-6)
    assert fresh.lr_scheduler.get_last_lr() == reference.lr_scheduler.get_last_lr()
    adapter_actual = peft.get_peft_model_state_dict(fresh.model, save_embedding_layers=False)
    adapter_expected = peft.get_peft_model_state_dict(reference.model, save_embedding_layers=False)
    torch.testing.assert_close(adapter_actual, adapter_expected, rtol=1e-5, atol=1e-6)
    torch.testing.assert_close(fresh.optimizer.state_dict(), reference.optimizer.state_dict(), rtol=1e-5, atol=1e-6)


def test_peft_rejects_checkpoint_for_another_base_config(tmp_path, attempt):
    first = make_trainer(tmp_path / "first", attempt("split")[0], stop=True)
    first.train_from_store(required=False, allow_older=False)
    fresh = make_trainer(tmp_path / "fresh", attempt("split", 2)[0], positions=32)
    with pytest.raises(InvalidCheckpoint, match="base model"):
        fresh.train_from_store(required=True, allow_older=False)
    assert fresh.seen == []


def test_lora_entrypoint_smoke(run_example):
    payload = run_example("lora")
    assert transformers.TrainerState.load_from_json(str(payload / "trainer_state.json")).global_step == 2
    adapter = peft.PeftConfig.from_pretrained(str(payload))
    assert adapter.peft_type == peft.PeftType.LORA
