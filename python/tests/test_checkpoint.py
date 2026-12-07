import hashlib
import json
import os
import stat
from pathlib import Path

import pytest

from kubeml.checkpoint import CheckpointStore, CheckpointWriteError, InvalidCheckpoint, Version


@pytest.fixture
def store(tmp_path):
    return CheckpointStore(tmp_path.resolve(), "job-a")


def save(store, attempt, sequence, contents):
    return store.publish(
        Version(attempt, sequence), 17, 2400,
        lambda path: (path / "state.bin").write_bytes(contents),
    )


def restore(store, *, older=False, required=True):
    return store.restore_latest(allow_older=older, required=required)


def test_failed_write_leaves_previous_commit(store):
    save(store, 1, 1, b"old")
    old_path = restore(store)

    def interrupted(path):
        (path / "state.bin").write_bytes(b"partial")
        raise OSError("injected write failure")

    with pytest.raises(CheckpointWriteError) as error:
        store.publish(Version(1, 2), 18, 2600, interrupted)

    assert error.value.exit_code == 43
    assert restore(store) == old_path
    assert list(old_path.parent.iterdir()) == [old_path]
    assert (old_path / "state.bin").read_bytes() == b"old"


def test_restore_discovers_unreported_commit(store, tmp_path):
    save(store, 2, 80, b"old attempt")
    old_path = restore(store)
    save(store, 10, 1, b"new attempt")
    new_path = restore(store)
    save(store, 9, 999, b"late older attempt")
    os.utime(old_path, (2_000_000_000, 2_000_000_000))

    restarted = CheckpointStore(tmp_path.resolve(), "job-a")
    assert restore(restarted) == new_path
    assert (new_path / "state.bin").read_bytes() == b"new attempt"


def test_corruption_requires_opt_in_fallback(store):
    save(store, 1, 2, b"good")
    old_path = restore(store)
    save(store, 1, 10, b"latest")
    newest = restore(store)
    (newest / "state.bin").write_bytes(b"latest"[:-1] + b"X")

    with pytest.raises(InvalidCheckpoint) as error:
        restore(store)
    assert error.value.exit_code == 42
    assert restore(store, older=True) == old_path
    (old_path / "state.bin").unlink()
    with pytest.raises(InvalidCheckpoint):
        restore(store, older=True)


def test_required_restore_rejects_empty_and_ignores_staging(store, tmp_path):
    stage = tmp_path.resolve() / "job-a" / ".staging-interrupted"
    stage.mkdir(parents=True)
    (stage / "state.bin").write_bytes(b"uncommitted")
    assert restore(store, required=False) is None
    with pytest.raises(InvalidCheckpoint):
        restore(store)


def test_prune_preserves_last_valid_bundle_below_corruption(store):
    save(store, 1, 1, b"expired")
    expired = restore(store)
    save(store, 1, 2, b"good")
    good = restore(store)
    save(store, 1, 3, b"newest")
    bad = restore(store)
    (bad / "state.bin").unlink()

    store.prune(keep=1)

    assert not expired.exists()
    with pytest.raises(InvalidCheckpoint):
        restore(store)
    assert restore(store, older=True) == good
    assert (good / "state.bin").read_bytes() == b"good"


def test_manifest_records_nested_payload_and_rejects_foreign_job(store):
    def write(path):
        (path / "nested").mkdir()
        (path / "nested" / "state").write_bytes(b"training state")

    manifest = store.publish(Version(3, 12), 9, 140, write)
    path = restore(store)
    persisted = path / "manifest.json"
    raw = json.loads(persisted.read_text())
    assert raw == {
        "schema": 1, "jobUid": "job-a", "version": {"attempt": 3, "sequence": 12},
        "step": 9, "activeMillis": 140,
        "files": [{"path": "nested/state", "size": 14,
                   "sha256": hashlib.sha256(b"training state").hexdigest()}],
    }
    assert manifest.version == Version(3, 12)

    raw["jobUid"] = "job-b"
    persisted.write_text(json.dumps(raw))
    with pytest.raises(InvalidCheckpoint):
        restore(store)


def test_restore_rejects_payload_symlink_even_with_identical_bytes(store, tmp_path):
    save(store, 1, 1, b"training")
    bundle = restore(store)
    outside = tmp_path / "outside"
    (bundle / "state.bin").rename(outside)
    (bundle / "state.bin").symlink_to(outside)
    with pytest.raises(InvalidCheckpoint):
        restore(store)


def test_publish_rejects_writer_symlink_without_touching_target(store, tmp_path):
    outside = tmp_path / "outside"
    outside.write_bytes(b"not a checkpoint")
    with pytest.raises(CheckpointWriteError):
        store.publish(Version(1, 1), 1, 10, lambda path: (path / "state.bin").symlink_to(outside))
    assert restore(store, required=False) is None
    assert outside.read_bytes() == b"not a checkpoint"


def test_publish_does_not_replace_an_existing_version(store):
    save(store, 1, 1, b"original")
    with pytest.raises(CheckpointWriteError):
        save(store, 1, 1, b"replacement")
    assert (restore(store) / "state.bin").read_bytes() == b"original"


def test_payload_sync_failure_does_not_publish(store, monkeypatch):
    save(store, 1, 1, b"old")
    original = restore(store)
    fsync = os.fsync

    def fail_payload(fd):
        if stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError("injected fsync failure")
        fsync(fd)

    monkeypatch.setattr(os, "fsync", fail_payload)
    with pytest.raises(CheckpointWriteError):
        save(store, 1, 2, b"new")
    assert restore(store) == original


def test_job_directory_symlink_is_not_traversed(store, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (tmp_path / "job-a").symlink_to(outside, target_is_directory=True)
    with pytest.raises(CheckpointWriteError):
        save(store, 1, 1, b"new")
    with pytest.raises(InvalidCheckpoint):
        restore(store)
    assert not list(Path(outside).iterdir())


def test_retry_requires_sync_of_existing_job_directory_entry(store, tmp_path, monkeypatch):
    root = tmp_path.resolve().stat()
    fsync = os.fsync

    def fail_store_parent(fd):
        target = os.fstat(fd)
        if (target.st_dev, target.st_ino) == (root.st_dev, root.st_ino):
            raise OSError("injected checkpoint root fsync failure")
        fsync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail_store_parent)
        with pytest.raises(CheckpointWriteError):
            save(store, 1, 1, b"first publish")
        assert (tmp_path / "job-a").is_dir()
        with pytest.raises(CheckpointWriteError):
            save(store, 1, 1, b"retry")
        assert restore(store, required=False) is None

    save(store, 1, 1, b"recovered")
    assert (restore(store) / "state.bin").read_bytes() == b"recovered"


@pytest.mark.parametrize("operation", ["restore", "fallback", "prune"])
def test_final_job_directory_barrier_must_complete(store, monkeypatch, operation):
    save(store, 1, 1, b"old")
    old = restore(store)
    job = old.parent.stat()
    fsync = os.fsync

    def fail_job_barrier(fd):
        target = os.fstat(fd)
        if (target.st_dev, target.st_ino) == (job.st_dev, job.st_ino):
            raise OSError("injected final job directory fsync failure")
        fsync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail_job_barrier)
        with pytest.raises(CheckpointWriteError) as failed_publish:
            save(store, 1, 2, b"unreported snapshot")
        assert failed_publish.value.exit_code == 43
        if operation == "prune":
            with pytest.raises(CheckpointWriteError):
                store.prune(keep=1)
        else:
            with pytest.raises(InvalidCheckpoint) as failed_restore:
                restore(store, older=operation == "fallback", required=False)
            assert failed_restore.value.exit_code == 42
        assert (old / "state.bin").read_bytes() == b"old"

    recovered = restore(store)
    assert (recovered / "state.bin").read_bytes() == b"unreported snapshot"
    store.prune(keep=1)
    assert not old.exists()
    assert restore(store) == recovered


def test_optional_fallback_restore_fails_if_every_candidate_is_corrupt(store):
    save(store, 1, 1, b"snapshot")
    bundle = restore(store)
    (bundle / "state.bin").write_bytes(b"corrupt!")
    with pytest.raises(InvalidCheckpoint) as error:
        restore(store, older=True, required=False)
    assert error.value.exit_code == 42
