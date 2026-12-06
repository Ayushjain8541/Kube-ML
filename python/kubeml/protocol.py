"""Types for the per-attempt Kubernetes ConfigMap protocol."""

import re
from dataclasses import dataclass
from datetime import datetime

_RFC3339_NANO = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z")


def _field(data: dict, name: str, kind: type):
    value = data.get(name)
    if type(value) is not kind or (kind is int and value < 0):
        raise ValueError(f"invalid {name} in attempt ConfigMap")
    return value


@dataclass(frozen=True, slots=True)
class CheckpointRequest:
    id: str
    deadline: str

    @classmethod
    def _parse(cls, data: dict) -> "CheckpointRequest":
        request_id = _field(data, "id", str)
        deadline = _field(data, "deadline", str)
        if not request_id or not _RFC3339_NANO.fullmatch(deadline):
            raise ValueError("invalid checkpoint request identity or UTC deadline")
        datetime.fromisoformat(deadline)
        return cls(request_id, deadline)


@dataclass(frozen=True, slots=True)
class Control:
    attempt_id: str
    permit_pod_uid: str
    must_restore: bool
    allow_older_fallback: bool
    retain_versions: int
    checkpoint_request: CheckpointRequest | None

    @classmethod
    def _parse(cls, data: dict) -> "Control":
        request = data.get("checkpointRequest")
        if request is not None and not isinstance(request, dict):
            raise ValueError("invalid checkpointRequest in attempt ConfigMap")
        return cls(
            attempt_id=_field(data, "attemptId", str),
            permit_pod_uid=_field(data, "permitPodUid", str),
            must_restore=_field(data, "mustRestore", bool),
            allow_older_fallback=_field(data, "allowOlderFallback", bool),
            retain_versions=_field(data, "retainVersions", int),
            checkpoint_request=CheckpointRequest._parse(request) if request is not None else None,
        )


@dataclass(frozen=True, slots=True)
class Progress:
    """Trainer telemetry; Worker supplies attempt, sequence and checkpoint fields."""

    checkpoint_capable: bool
    step: int
    active_ms: int
    restore_ms: int = 0

    def _document(self) -> dict:
        document = {
            "checkpointCapable": self.checkpoint_capable,
            "step": self.step,
            "activeMillis": self.active_ms,
            "restoreMillis": self.restore_ms,
        }
        _field(document, "checkpointCapable", bool)
        for name in ("step", "activeMillis", "restoreMillis"):
            _field(document, name, int)
        return document
