"""Atomic, versioned checkpoint bundles on a POSIX filesystem."""

import hashlib
import json
import os
import re
import shutil
import stat
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

_MANIFEST = "manifest.json"
_VERSION_NAME = re.compile(r"(0|[1-9][0-9]*)-(0|[1-9][0-9]*)")
_JOB_UID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_READ_FILE = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


class InvalidCheckpoint(Exception):
    """No checkpoint satisfies the requested restore policy."""

    exit_code = 42


class CheckpointWriteError(Exception):
    """Checkpoint write or storage operation failed."""

    exit_code = 43


def _nonnegative(value: int) -> None:
    if type(value) is not int or value < 0:
        raise ValueError("checkpoint counters must be nonnegative integers")


@dataclass(frozen=True, order=True, slots=True)
class Version:
    attempt: int
    sequence: int

    def __post_init__(self) -> None:
        _nonnegative(self.attempt)
        _nonnegative(self.sequence)

    @property
    def _directory(self) -> str:
        return f"{self.attempt}-{self.sequence}"


@dataclass(frozen=True, slots=True)
class PayloadFile:
    path: str
    size: int
    sha256: str


@dataclass(frozen=True, slots=True)
class Manifest:
    job_uid: str
    version: Version
    step: int
    active_ms: int
    files: tuple[PayloadFile, ...]

    def _document(self) -> dict:
        return {
            "schema": 1,
            "jobUid": self.job_uid,
            "version": {"attempt": self.version.attempt, "sequence": self.version.sequence},
            "step": self.step,
            "activeMillis": self.active_ms,
            "files": [{"path": f.path, "size": f.size, "sha256": f.sha256} for f in self.files],
        }


@contextmanager
def _directory_at(parent: int | None, name: str, *, create: bool = False) -> Iterator[int]:
    if create:
        try:
            os.mkdir(name, mode=0o700, dir_fd=parent)
        except FileExistsError:
            pass
        # A prior publish may have created this entry but failed to sync it.
        os.fsync(parent)
    fd = os.open(name, _DIRECTORY, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


@contextmanager
def _read_file(directory: int, name: str):
    fd = os.open(name, _READ_FILE, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError(f"not an unaliased regular file: {name}")
        yield stream, info.st_size


def _payload_files(directory: int, *, sync: bool, prefix: str = "") -> Iterator[PayloadFile]:
    for name in sorted(os.listdir(directory)):
        if not prefix and name == _MANIFEST:
            if sync:
                raise ValueError(f"payload cannot contain reserved name {_MANIFEST}")
            continue
        relative = prefix + name
        mode = os.stat(name, dir_fd=directory, follow_symlinks=False).st_mode
        if stat.S_ISDIR(mode):
            with _directory_at(directory, name) as nested:
                yield from _payload_files(nested, sync=sync, prefix=relative + "/")
        elif stat.S_ISREG(mode):
            with _read_file(directory, name) as (stream, size):
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
                if sync:
                    os.fsync(stream.fileno())
            yield PayloadFile(relative, size, digest)
        else:
            raise ValueError(f"unsupported checkpoint entry: {relative}")
    if sync and prefix:
        os.fsync(directory)


def _versions(directory: int) -> list[Version]:
    versions = []
    for name in os.listdir(directory):
        if match := _VERSION_NAME.fullmatch(name):
            versions.append(Version(int(match[1]), int(match[2])))
    return sorted(versions, reverse=True)


def _validate_files(entries: object, directory: int) -> None:
    if not isinstance(entries, list) or not entries:
        raise ValueError("manifest must describe payload files")
    expected = {}
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("invalid file entry")
        path, size, digest = entry["path"], entry["size"], entry["sha256"]
        _nonnegative(size)
        if not isinstance(path, str) or not isinstance(digest, str) or path in expected:
            raise ValueError("invalid or duplicate file entry")
        expected[path] = PayloadFile(path, size, digest)
    # Never open a path from the manifest. Enumerate the real tree instead, so
    # unsafe names, missing files and extra files cannot validate.
    for file in _payload_files(directory, sync=False):
        if expected.pop(file.path, None) != file:
            raise ValueError(f"missing or mismatched checksum: {file.path}")
    if expected:
        raise ValueError("manifest lists missing files")


def _unique_fields(pairs: list[tuple[str, object]]) -> dict:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate manifest field")
    return fields


class CheckpointStore:
    """Store immutable bundles under ``root / job_uid``.

    The root is an existing filesystem directory (the mounted PVC in a pod).
    The writer receives a private staging directory and must finish writing
    before returning. Restore returns the committed bundle directory.
    """

    def __init__(self, root: Path, job_uid: str):
        if not _JOB_UID.fullmatch(job_uid):
            raise ValueError("invalid checkpoint job UID")
        self._job_uid = job_uid
        self._path = Path(os.path.abspath(root)) / job_uid

    @contextmanager
    def _open(self, *, create: bool = False) -> Iterator[int]:
        with ExitStack() as stack:
            anchor, *parts = self._path.parent.parts
            directory = stack.enter_context(_directory_at(None, anchor))
            for part in parts:
                directory = stack.enter_context(_directory_at(directory, part))
            with _directory_at(directory, self._job_uid, create=create) as job:
                yield job

    def publish(
        self, version: Version, step: int, active_ms: int, write_payload: Callable[[Path], None],
    ) -> Manifest:
        """Publish exactly one version, after syncing its payload and manifest."""
        _nonnegative(step)
        _nonnegative(active_ms)
        name = version._directory
        stage = f".staging-{uuid4().hex}"
        try:
            with self._open(create=True) as directory:
                try:
                    os.stat(name, dir_fd=directory, follow_symlinks=False)
                except FileNotFoundError:
                    pass
                else:
                    raise FileExistsError(f"checkpoint version already exists: {name}")
                os.mkdir(stage, mode=0o700, dir_fd=directory)
                renamed = False
                try:
                    write_payload(self._path / stage)
                    with _directory_at(directory, stage) as staging:
                        files = tuple(_payload_files(staging, sync=True))
                        if not files:
                            raise ValueError("checkpoint payload has no files")
                        manifest = Manifest(self._job_uid, version, step, active_ms, files)
                        fd = os.open(_MANIFEST, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                     mode=0o600, dir_fd=staging)
                        with os.fdopen(fd, "w", encoding="utf-8") as stream:
                            json.dump(manifest._document(), stream, separators=(",", ":"))
                            stream.flush()
                            os.fsync(stream.fileno())
                        os.fsync(staging)
                    os.rename(stage, name, src_dir_fd=directory, dst_dir_fd=directory)
                    renamed = True
                    os.fsync(directory)
                    return manifest
                finally:
                    if not renamed:
                        try:
                            shutil.rmtree(stage, dir_fd=directory)
                        except OSError:
                            # An interrupted staging directory is never a restore candidate.
                            pass
        except Exception as error:
            raise CheckpointWriteError(f"cannot publish checkpoint {name}") from error

    def _validate(self, directory: int, version: Version) -> None:
        with _directory_at(directory, version._directory) as bundle:
            with _read_file(bundle, _MANIFEST) as (stream, _):
                manifest = json.load(stream, object_pairs_hook=_unique_fields)
            if (not isinstance(manifest, dict) or type(manifest.get("schema")) is not int
                    or manifest["schema"] != 1 or manifest.get("jobUid") != self._job_uid):
                raise ValueError("manifest schema or job UID does not match")
            stored = manifest["version"]
            if not isinstance(stored, dict) or Version(stored["attempt"], stored["sequence"]) != version:
                raise ValueError("manifest version does not match the bundle name")
            _nonnegative(manifest["step"])
            _nonnegative(manifest["activeMillis"])
            _validate_files(manifest["files"], bundle)

    def _valid(self, directory: int, version: Version) -> None:
        try:
            self._validate(directory, version)
        except (OSError, ValueError, KeyError, RecursionError) as error:
            raise InvalidCheckpoint(f"invalid checkpoint {version._directory}") from error

    @staticmethod
    def _durable_versions(directory: int) -> list[Version]:
        versions = _versions(directory)
        if versions:
            # A publisher can stop after rename but before its final fsync.
            # Complete that barrier before using any candidate from this scan.
            os.fsync(directory)
        return versions

    def restore_latest(self, *, allow_older: bool, required: bool) -> Path | None:
        """Restore the newest valid bundle, or return None for an optional empty store."""
        invalid = None
        opened = False
        try:
            with self._open() as directory:
                opened = True
                for version in self._durable_versions(directory):
                    try:
                        self._valid(directory, version)
                    except InvalidCheckpoint as error:
                        if not allow_older:
                            raise
                        invalid = error
                    else:
                        return self._path / version._directory
        except OSError as error:
            if opened or not isinstance(error, FileNotFoundError):
                raise InvalidCheckpoint("cannot read or sync checkpoint store") from error
        if required or invalid is not None:
            raise InvalidCheckpoint("no acceptable checkpoint to restore") from invalid
        return None

    def prune(self, keep: int) -> None:
        """Keep at least one valid version without hiding newer corruption."""
        if type(keep) is not int or keep < 1:
            raise ValueError("keep must be a positive integer")
        opened = False
        try:
            with self._open() as directory:
                opened = True
                remaining = keep
                for version in self._durable_versions(directory):
                    if remaining:
                        try:
                            self._valid(directory, version)
                        except InvalidCheckpoint:
                            continue
                        remaining -= 1
                        continue
                    name = version._directory
                    garbage = f".pruned-{uuid4().hex}"
                    os.rename(name, garbage, src_dir_fd=directory, dst_dir_fd=directory)
                    os.fsync(directory)
                    mode = os.stat(garbage, dir_fd=directory, follow_symlinks=False).st_mode
                    if stat.S_ISDIR(mode):
                        shutil.rmtree(garbage, dir_fd=directory)
                    else:
                        os.unlink(garbage, dir_fd=directory)
                    os.fsync(directory)
        except OSError as error:
            if not opened and isinstance(error, FileNotFoundError):
                return
            raise CheckpointWriteError("cannot prune checkpoints") from error
