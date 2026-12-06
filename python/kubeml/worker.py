"""Worker-side attempt control, checkpoint acknowledgement and telemetry."""

import ipaddress
import json
import os
import re
import signal
import ssl
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from threading import Condition, Thread
from typing import Protocol
from urllib.error import HTTPError
from urllib.request import HTTPSHandler, HTTPRedirectHandler, ProxyHandler, Request, build_opener

from .checkpoint import CheckpointStore, CheckpointWriteError, Manifest, Version
from .protocol import CheckpointRequest, Control, Progress, _field

_PROJECTED_TOKEN = Path("/var/run/kubeml/token/token")
_PROJECTED_CA = Path("/var/run/kubeml/token/ca.crt")
_CHECKPOINT_ROOT = Path("/checkpoints")
_NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?")
_ATTEMPT_NUMBER = re.compile(r"[1-9][0-9]*")


class _Transport(Protocol):
    def __call__(self, method: str, path: str, body: dict | None = None) -> dict: ...


class _NoRedirect(HTTPRedirectHandler):
    # Never send the pod's bearer token to a redirect target.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class _KubernetesREST:
    def __init__(self):
        address = ipaddress.ip_address(os.environ["KUBERNETES_SERVICE_HOST"])
        port = int(os.environ.get("KUBERNETES_SERVICE_PORT_HTTPS") or os.environ["KUBERNETES_SERVICE_PORT"])
        if not 1 <= port <= 65535:
            raise ValueError("invalid Kubernetes service port")
        host = f"[{address}]" if address.version == 6 else str(address)
        self._origin = f"https://{host}:{port}"
        context = ssl.create_default_context(cafile=str(_PROJECTED_CA))
        self._opener = build_opener(ProxyHandler({}), _NoRedirect(), HTTPSHandler(context=context))

    def __call__(self, method: str, path: str, body: dict | None = None) -> dict:
        token = _PROJECTED_TOKEN.read_text(encoding="utf-8").strip()
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        data = None
        if body is not None:
            headers["Content-Type"] = "application/merge-patch+json"
            data = json.dumps(body, separators=(",", ":")).encode("utf-8")
        request = Request(self._origin + path, method=method, data=data, headers=headers)
        with self._opener.open(request, timeout=5) as response:
            return json.load(response)


def _document(config_map: dict, key: str, *, optional: bool = False) -> dict | None:
    encoded = (config_map.get("data") or {}).get(key)
    if encoded is None and optional:
        return None
    if not isinstance(encoded, str):
        raise ValueError(f"missing ConfigMap data: {key}")
    value = json.loads(encoded)
    if not isinstance(value, dict):
        raise ValueError(f"invalid ConfigMap JSON object: {key}")
    return value


class _ControlObserver:
    """One reader; only the training thread applies its latest snapshot."""

    def __init__(self, read: Callable[[], Control]):
        self._read = read
        self._condition = Condition()
        self._requested = self._served = 0
        self._snapshot = None
        self._error = None
        self._stopped = False
        self.thread = Thread(target=self._run, name="kubeml-control")

    def _run(self) -> None:
        deadline = time.monotonic() + 1
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._stopped or self._requested != self._served,
                                         timeout=max(0, deadline - time.monotonic()))
                if self._stopped:
                    return
                # A refresh requested during this read must get a later GET.
                generation = self._requested
            deadline = time.monotonic() + 1
            try:
                control = self._read()
            except Exception as error:
                with self._condition:
                    self._error = error
                    self._condition.notify_all()
                return
            with self._condition:
                self._snapshot = control
                self._served = generation
                self._condition.notify_all()

    def get(self, *, refresh: bool) -> Control:
        with self._condition:
            if refresh or self._snapshot is None:
                self._requested += 1
                generation = self._requested
                self._condition.notify_all()
                self._condition.wait_for(lambda: self._error is not None or self._served >= generation)
            if self._error is not None:
                raise self._error
            return self._snapshot

    def close(self) -> None:
        with self._condition:
            self._stopped = True
            self._condition.notify_all()
        self.thread.join()


class Worker:
    """Single trainer's control and report session for one pod attempt.

    Poll once per second, or use ``observe_control`` for long operations.
    Apply snapshots and perform checkpoint I/O on the trainer thread at a
    safe boundary. The signal handler only marks termination.
    """

    def __init__(
        self, *, store: CheckpointStore, attempt_id: str, attempt: int, pod_uid: str,
        control_path: str, report_path: str, transport: _Transport,
    ):
        self.store = store
        self.attempt_id = attempt_id
        self.attempt = attempt
        self.pod_uid = pod_uid
        self.termination_requested = False
        self._control_path = control_path
        self._report_path = report_path
        self._transport = transport
        self._seq = 0
        self._request: CheckpointRequest | None = None
        self._request_deadline: datetime | None = None
        self._ack_request_id: str | None = None
        self._checkpoint: Manifest | None = None
        self._write_ms = 0
        self._observer: _ControlObserver | None = None

    @classmethod
    def from_env(
        cls, *, transport: _Transport | None = None, checkpoint_root: Path = _CHECKPOINT_ROOT,
    ) -> "Worker":
        job_uid = os.environ["KUBEML_JOB_UID"]
        attempt_id = os.environ["KUBEML_ATTEMPT_ID"]
        uid, _, number = attempt_id.partition("/")
        if uid != job_uid or not _NAME.fullmatch(uid) or not _ATTEMPT_NUMBER.fullmatch(number):
            raise ValueError("invalid worker attempt identity")
        namespace = os.environ["KUBEML_NAMESPACE"]
        pod_uid = os.environ["KUBEML_POD_UID"]
        if not _NAME.fullmatch(namespace) or not pod_uid:
            raise ValueError("invalid worker namespace or pod identity")
        attempt_base = f"km-{job_uid.replace('-', '')}-{number}"
        control = os.environ["KUBEML_CONTROL_NAME"]
        report = os.environ["KUBEML_REPORT_NAME"]
        if (control, report) != (f"{attempt_base}-ctl", f"{attempt_base}-report"):
            raise ValueError("ConfigMap names do not match worker attempt identity")
        prefix = f"/api/v1/namespaces/{namespace}/configmaps/"
        worker = cls(
            store=CheckpointStore(checkpoint_root, job_uid), attempt_id=attempt_id, attempt=int(number),
            pod_uid=pod_uid, control_path=prefix + control, report_path=prefix + report,
            transport=_KubernetesREST() if transport is None else transport,
        )
        signal.signal(signal.SIGTERM, worker._on_sigterm)
        return worker

    def _on_sigterm(self, _signum, _frame) -> None:
        self.termination_requested = True

    def _read_control(self) -> Control:
        config_map = self._transport("GET", self._control_path)
        control = Control._parse(_document(config_map, "control.json"))
        if control.attempt_id != self.attempt_id:
            raise ValueError("control ConfigMap belongs to another attempt")
        return control

    def _read_permitted_control(self) -> Control:
        control = self._read_control()
        if control.permit_pod_uid != self.pod_uid:
            raise RuntimeError("worker pod does not have permission to train")
        return control

    def _accept_control(self, control: Control) -> Control:
        request = control.checkpoint_request if control.permit_pod_uid == self.pod_uid else None
        if request != self._request:
            self._ack_request_id = None
            self._request = request
            self._request_deadline = datetime.fromisoformat(request.deadline) if request is not None else None
        return control

    @property
    def checkpoint_request_id(self) -> str | None:
        """The request in the consumed control snapshot, if still live."""
        if self._request is not None and datetime.now(UTC) < self._request_deadline:
            return self._request.id
        return None

    @property
    def _checkpoint_pending(self) -> bool:
        return self._ack_request_id is None and self.checkpoint_request_id is not None

    def _confirm_checkpoint_ack(self) -> str | None:
        observer = self._observer
        control = observer.get(refresh=True) if observer is not None else self._read_permitted_control()
        self._accept_control(control)
        if self._ack_request_id != self.checkpoint_request_id:
            self._ack_request_id = None
        return self._ack_request_id

    def poll(self) -> Control:
        return self._accept_control(self._read_control())

    @contextmanager
    def observe_control(self) -> Iterator[Callable[..., Control]]:
        """Poll in the background; the yielded callable is for the trainer only.

        ``refresh=True`` waits for a new GET. Any read failure or observed
        permit loss stops the observer and is raised to the caller. The
        transport must allow concurrent control and report requests.
        """
        observer = _ControlObserver(self._read_permitted_control)
        observer.thread.start()
        self._observer = observer
        try:
            def consume(*, refresh: bool = False) -> Control:
                return self._accept_control(observer.get(refresh=refresh))

            yield consume
        finally:
            self._observer = None
            observer.close()

    def checkpoint(
        self, version: Version, step: int, active_ms: int, write_payload: Callable[[Path], None],
    ) -> Manifest:
        """Commit a bundle and associate it with the request observed before saving."""
        if version.attempt != self.attempt or (self._checkpoint and version <= self._checkpoint.version):
            raise CheckpointWriteError("checkpoint version must advance within the current attempt")
        request = self._request if self.checkpoint_request_id is not None else None
        start = time.perf_counter_ns()
        manifest = self.store.publish(version, step, active_ms, write_payload)
        self._write_ms = (time.perf_counter_ns() - start) // 1_000_000
        self._checkpoint = manifest
        self._ack_request_id = request.id if request is not None and request == self._request else None
        return manifest

    def report(self, progress: Progress) -> None:
        """CAS the report, refreshing control before each PATCH that might acknowledge a save."""
        report = progress._document()
        report["attemptId"] = self.attempt_id
        if checkpoint := self._checkpoint:
            report["checkpoint"] = {
                "attempt": checkpoint.version.attempt, "sequence": checkpoint.version.sequence,
                "step": checkpoint.step, "activeMillis": checkpoint.active_ms, "writeMillis": self._write_ms,
            }

        control_error = None
        for retry in range(5):
            config_map = self._transport("GET", self._report_path)
            current = _document(config_map, "report.json", optional=True)
            previous_seq = 0
            if current is not None:
                if _field(current, "attemptId", str) != self.attempt_id:
                    raise ValueError("report ConfigMap belongs to another attempt")
                previous_seq = _field(current, "seq", int)
            seq = max(self._seq, previous_seq) + 1
            report["seq"] = seq
            resource_version = _field(config_map.get("metadata") or {}, "resourceVersion", str)
            if not resource_version:
                raise ValueError("report ConfigMap is missing metadata.resourceVersion")
            ack = None
            if self._ack_request_id is not None:
                try:
                    ack = self._confirm_checkpoint_ack()
                except Exception as error:
                    # Still report the durable checkpoint, even if training must stop.
                    self._ack_request_id = None
                    control_error = error
            if ack is None:
                report.pop("ackRequestId", None)
            else:
                report["ackRequestId"] = ack
            patch = {
                "metadata": {"resourceVersion": resource_version},
                "data": {"report.json": json.dumps(report, separators=(",", ":"))},
            }
            try:
                self._transport("PATCH", self._report_path, patch)
            except HTTPError as error:
                if error.code != 409 or retry == 4:
                    raise
                error.close()
            else:
                self._seq = seq
                if control_error is not None:
                    raise control_error
                return
