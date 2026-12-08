"""Namespaced, read/write Kubernetes client for the owned local kind replay."""

import base64
import http.client
import json
import os
import re
import socket
import ssl
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from urllib.parse import urlencode, urlsplit

GROUP = "scheduling.kubeml.io"
JOB_UID = GROUP + "/job-uid"
NAMESPACE = "kubeml-bench"
CR = f"/apis/{GROUP}/v1alpha1/namespaces/{NAMESPACE}"
CORE = f"/api/v1/namespaces/{NAMESPACE}"
JOBS = CR + "/trainingjobs"
QUEUES = CR + "/trainingqueues"
PODS = CORE + "/pods"
CM = CORE + "/configmaps"
CLAIMS = CORE + "/persistentvolumeclaims"
NATIVE_JOBS = f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs"
LEDGER = CM + "/kubeml-ledger"
APPS = f"/apis/apps/v1/namespaces/{NAMESPACE}"
CONTROLLER = "kubeml-controller"
IMAGE_TAGS = {name: f"kubeml-{name}:e2e" for name in ("controller", "pytorch", "lora")}
IMAGE_DIGEST = re.compile(r"sha256:[a-f0-9]{64}")
MANIFEST_TYPES = {"application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json"}
ERRORS = (ValueError, KeyError, OSError, RuntimeError, http.client.HTTPException)


def command(*args, timeout=20, binary=False):
    try:
        result = subprocess.run(args, text=not binary, capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"{args[0]} timed out after {timeout} seconds") from None
    if result.returncode:
        error = result.stderr.decode(errors="replace") if binary else result.stderr
        raise RuntimeError(f"{args[0]} exited {result.returncode}: {error.strip()}")
    return result.stdout


class APIError(RuntimeError):
    def __init__(self, method, path, status):
        super().__init__(f"Kubernetes {method} {path} returned HTTP {status}")
        self.status = status


def image_digest(value):
    if not value or not IMAGE_DIGEST.fullmatch(value):
        raise ValueError("runtime did not supply a SHA-256 image config identity")
    return value


def controller_owner(obj, kind):
    return next((owner["uid"] for owner in obj["metadata"].get("ownerReferences", ())
                 if owner["kind"] == kind and owner.get("controller")), None)


def checkpoint_claim(uid):
    return f"km-{uid.replace('-', '')}-checkpoints"


class Cluster:
    def __init__(self, scratch: Path, config: Path, context: str):
        if not config.is_absolute() or config.name != "kubeconfig":
            raise ValueError("an absolute generated kind kubeconfig path is required")
        ownership = (config.parent / "owned-cluster").read_text().splitlines()
        if len(ownership) != 7:
            raise ValueError("expected complete kind ownership record")
        owner = ownership[0]
        if not re.fullmatch(r"kubeml-[a-z0-9]+(?:-[a-z0-9]+)*", owner) or context != "kind-" + owner:
            raise ValueError("context does not match the kind ownership record")
        self.cli = ("kubectl", "--kubeconfig", str(config), "--context", context)
        raw = json.loads(command(*self.cli, "config", "view", "--raw", "-o", "json"))
        if raw.get("current-context") != context or len(raw["contexts"]) != 1:
            raise ValueError("the generated kubeconfig must contain exactly the owned context")
        selected = raw["contexts"][0]["context"]
        cluster = next((item["cluster"] for item in raw["clusters"] if item["name"] == selected["cluster"]), None)
        user = next((item["user"] for item in raw["users"] if item["name"] == selected["user"]), None)
        if not cluster or not user:
            raise ValueError("owned kind kubeconfig does not select a cluster and TLS identity")
        addr = urlsplit(cluster["server"])
        if (addr.scheme, addr.hostname, addr.path, addr.query, addr.username) != ("https", "127.0.0.1", "", "", None):
            raise ValueError("expected a loopback HTTPS API server")
        if (addr.port is None or cluster.get("insecure-skip-tls-verify") or cluster.get("proxy-url")
                or cluster.get("tls-server-name") or set(user) != {"client-certificate-data", "client-key-data"}):
            raise ValueError("expected the generated kind TLS certificate, not an external credential provider")
        ca = base64.b64decode(cluster["certificate-authority-data"]).decode("ascii")
        self.tls = ssl.create_default_context(cadata=ca)
        with tempfile.TemporaryDirectory(dir=scratch) as temp:
            cert, key = (Path(temp) / name for name in ("cert", "key"))
            cert.write_bytes(base64.b64decode(user["client-certificate-data"]))
            key.write_bytes(base64.b64decode(user["client-key-data"]))
            self.tls.load_cert_chain(cert, key)
        self.port = addr.port
        self.docker, self.node_ids = self.owned_nodes(config.parent, ownership)
        self.runtime_configs = {}
        controlplane = self.node_ids[f"{owner}-control-plane"]
        bindings = json.loads(command(*self.docker, "inspect", "--type", "container", "--format",
                                      '{{json (index .NetworkSettings.Ports "6443/tcp")}}', controlplane))
        if {"HostIp": "127.0.0.1", "HostPort": str(self.port)} not in (bindings or []):
            raise ValueError("API server port does not belong to the owned kind control plane")

    @staticmethod
    def owned_nodes(state_dir, ownership):
        owner, endpoint, daemon, marker, *recorded = ownership
        active = os.environ.get("DOCKER_HOST")
        if not active or os.environ.get("DOCKER_CONTEXT"):
            context = os.environ.get("DOCKER_CONTEXT") or command("docker", "context", "show").strip()
            active = command("docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}", context).strip()
        if not endpoint.startswith("unix:///") or endpoint != active:
            raise ValueError("active local Docker socket does not match the kind ownership record")
        docker = ("docker", "--host", endpoint)
        if command(*docker, "info", "--format", "{{.ID}}").strip() != daemon:
            raise ValueError("Docker daemon does not match the kind ownership record")
        live = command(*docker, "ps", "--all", "--no-trunc", "--filter", f"label=io.x-k8s.kind.cluster={owner}",
                       "--format", "{{.Names}} {{.ID}}").splitlines()
        if sorted(live) != recorded or not all(re.fullmatch(r"[^ ]+ [a-f0-9]{64}", item) for item in recorded):
            raise ValueError("Docker node identities do not match the kind ownership record")
        nodes = dict(item.split(" ") for item in recorded)
        if set(nodes) != {f"{owner}-{role}" for role in ("control-plane", "worker", "worker2")}:
            raise ValueError("unexpected membership for the owned kind cluster")
        marker_dir = state_dir.resolve() / marker
        if not re.fullmatch(r"owner-mount\.[A-Za-z0-9]{10}", marker) or not marker_dir.is_dir() or marker_dir.is_symlink():
            raise ValueError("kind ownership boot marker missing")
        mount = ('{{range .Mounts}}{{if eq .Destination "/run/kubeml-kind-owner"}}'
                 '{{printf "%s %t %s" .Type .RW .Source}}{{end}}{{end}}')
        for identity in nodes.values():
            if command(*docker, "inspect", "--type", "container", "--format", mount, identity).strip() != f"bind false {marker_dir}":
                raise ValueError("kind node boot marker does not match the ownership record")
        return docker, nodes

    def capture_images(self, nodes, images, loaded, host_descriptors):
        self.node_arch = {}
        for node in nodes:
            info = node["status"]["nodeInfo"]
            if info["operatingSystem"] != "linux" or not info["containerRuntimeVersion"].startswith("containerd://"):
                raise ValueError("benchmark requires Linux kind nodes running containerd")
            self.node_arch[node["metadata"]["name"]] = info["architecture"]
        if self.node_arch.keys() != self.node_ids.keys():
            raise ValueError("Kubernetes node names do not match owned Docker node identities")
        if len(set(self.node_arch.values())) != 1:
            raise ValueError("expected one image platform across the owned kind nodes")
        source_node = min(self.node_ids)
        self.images = images
        for name, tag in IMAGE_TAGS.items():
            evidence = host_descriptors[name] = {}
            images[name] = self.docker_image_config(tag, source_node, evidence)
        for node in sorted(self.node_ids):
            loaded[node] = configs = {}
            for name, tag in IMAGE_TAGS.items():
                configs[name] = self.cri_image_config(node, tag)
                if configs[name] != images[name]:
                    raise ValueError(f"{node}: preloaded {tag} config {configs[name]} differs from local Docker {images[name]}")

    def docker_image_config(self, tag, node, evidence):
        # Docker's containerd store reports an OCI descriptor digest as .Id;
        # the classic store instead reports the config ID with no descriptor.
        inspect = (*self.docker, "image", "inspect")
        [selected] = json.loads(command(*inspect, tag))
        target = image_digest(selected["Id"])
        platform = f"linux/{self.node_arch[node]}"
        evidence.update(platform=platform, target_digest=target, platform_manifest_digest=None)
        if descriptor := selected.get("Descriptor"):
            if descriptor["digest"] != target:
                raise ValueError(f"{tag}: inconsistent Docker target descriptor")
            [selected] = json.loads(command(*inspect, f"--platform={platform}", target))
            manifest = image_digest(selected["Id"])
            descriptor = selected["Descriptor"]
            if descriptor["digest"] != manifest or descriptor["mediaType"] not in MANIFEST_TYPES:
                raise ValueError(f"{tag}: Docker did not return a platform image manifest")
            evidence["platform_manifest_digest"] = manifest
            config = image_digest(self.oci_content(node, manifest)["config"]["digest"])
        else:
            config = target
        actual_platform = f"{selected['Os']}/{selected['Architecture']}"
        if actual_platform != platform:
            raise ValueError(f"{tag}: Docker image platform {actual_platform} does not match {platform}")
        evidence["config_id"] = config
        return config

    def oci_content(self, node, digest):
        blob = command(*self.docker, "exec", self.node_ids[node], "ctr", "-n", "k8s.io", "content", "get",
                       image_digest(digest), binary=True)
        if "sha256:" + sha256(blob).hexdigest() != digest:
            raise ValueError(f"{node}: OCI content digest mismatch for {digest}")
        return json.loads(blob)

    def cri_image_config(self, node, ref):
        node_exec = (*self.docker, "exec", self.node_ids[node])
        try:
            image = json.loads(command(*node_exec, "crictl", "inspecti", "-o", "json", ref))
        except RuntimeError:
            # A kubelet imageID can name a manifest/content digest even when
            # that repository-qualified reference is not registered with CRI.
            content = ref.rsplit("@", 1)[-1]
            if not IMAGE_DIGEST.fullmatch(content):
                raise
            manifest = self.oci_content(node, content)
            if "manifests" in manifest:
                candidates = [entry["digest"] for entry in manifest["manifests"]
                              if entry.get("platform", {}).get("os") == "linux"
                              and entry["platform"]["architecture"] == self.node_arch[node]]
                if len(candidates) != 1:
                    raise ValueError(f"{node}: ambiguous Linux platform manifest for {ref}")
                manifest = self.oci_content(node, candidates[0])
            return image_digest(manifest["config"]["digest"])
        return image_digest(image["status"]["id"])

    def attest_image(self, node, reported, role, expected, pod_uid):
        ref = (reported or "").split("://", 1)[-1]
        if not IMAGE_DIGEST.fullmatch(ref.rsplit("@", 1)[-1]):
            raise ValueError(f"{role} on Pod {pod_uid} has no immutable kubelet imageID")
        key = (node, ref)
        if key not in self.runtime_configs:
            self.runtime_configs[key] = self.cri_image_config(node, ref)
        config = self.runtime_configs[key]
        return {"role": role, "pod_uid": pod_uid, "node": node, "image_id": reported, "config_id": config,
                "expected_config_id": self.images[expected]}

    @staticmethod
    def require_image(evidence):
        if evidence["config_id"] != evidence["expected_config_id"]:
            raise ValueError(f"{evidence['role']} on Pod {evidence['pod_uid']} has config {evidence['config_id']}, "
                             f"expected {evidence['expected_config_id']}")

    def controller_image(self):
        deployment = self.request(f"{APPS}/deployments/{CONTROLLER}")
        selector = urlencode({"labelSelector": ",".join(f"{k}={v}" for k, v in
                             deployment["spec"]["selector"]["matchLabels"].items())})
        replicas = {rs["metadata"]["uid"] for rs in self.request(f"{APPS}/replicasets?{selector}")["items"]
                    if controller_owner(rs, "Deployment") == deployment["metadata"]["uid"]}
        pods = self.request(f"{PODS}?{selector}")["items"]
        if len(pods) != 1 or controller_owner(pods[0], "ReplicaSet") not in replicas:
            raise ValueError("expected exactly one controller Pod owned by the benchmark deployment")
        pod = pods[0]
        status = next((cs for cs in pod["status"]["containerStatuses"] if cs["name"] == "controller"), {})
        if pod["metadata"].get("deletionTimestamp") or not status.get("ready") or not status.get("state", {}).get("running"):
            raise ValueError("benchmark controller Pod is not running and ready")
        evidence = self.attest_image(pod["spec"]["nodeName"], status["imageID"], "controller", "controller",
                                     pod["metadata"]["uid"])
        self.require_image(evidence)
        return {**evidence, "container_id": status["containerID"]}

    def verify_attempt_images(self, history, job_uids, records):
        observed, needed, errors = set(), set(), []
        for event in history:
            pod = event["data"]
            uid = pod["uid"]
            if pod["jobUid"] not in job_uids:
                errors.append(f"unowned Pod {uid} in replay watch")
                continue
            for role, expected, reported, started in (
                ("gate", "controller", pod["gateImageID"], pod["gateStartedAt"] or pod.get("gateContainerID")),
                ("worker", "pytorch", pod["imageID"], pod["startedAt"] or pod.get("containerID")),
            ):
                if started:
                    needed.add((uid, role))
                    if role == "worker":
                        needed.add((uid, "gate"))
                key = (uid, role, reported)
                if not reported or key in observed:
                    continue
                observed.add(key)
                record = {"role": role, "pod_uid": uid, "node": pod["node"], "image_id": reported}
                records.append(record)
                try:
                    record.update(self.attest_image(pod["node"], reported, role, expected, uid))
                    self.require_image(record)
                except ERRORS as error:
                    record["error"] = str(error)
                    errors.append(str(error))
        missing = needed - {(uid, role) for uid, role, _ in observed}
        if missing:
            errors.append("missing actual image evidence for " + ", ".join(f"{uid}/{role}" for uid, role in sorted(missing)))
        if errors:
            raise ValueError("; ".join(dict.fromkeys(errors)))

    @contextmanager
    def response(self, path, method="GET", body=None, watch=None):
        connection = http.client.HTTPSConnection("127.0.0.1", self.port, context=self.tls, timeout=10)
        try:
            headers = {"Accept": "application/json"}
            if body is not None:
                headers["Content-Type"] = "application/json"
            connection.request(method, path, body=json.dumps(body) if body is not None else None, headers=headers)
            if watch is not None:
                watch.set_socket(connection.sock)
            with connection.getresponse() as response:
                if not 200 <= response.status < 300:
                    raise APIError(method, path, response.status)
                yield response
        finally:
            if watch is not None:
                watch.set_socket(None)
            connection.close()

    def request(self, path, method="GET", body=None):
        with self.response(path, method, body) as response:
            return json.load(response)

    def delete(self, path, uid):
        try:
            self.request(path, "DELETE", {"preconditions": {"uid": uid}})
        except APIError as error:
            if error.status != 404:
                raise

    def ledger(self):
        return json.loads(self.request(LEDGER)["data"]["state.json"])

    def install(self, config, context, chart, pool):
        values = (f"image.repository=kubeml-controller,image.tag=e2e,image.pullPolicy=Never,"
                  f"pool.capacity.cpuMilli={pool['cpuMilli']},pool.capacity.memoryBytes={pool['memoryBytes']},"
                  rf"pool.capacity.gpus={pool['gpus']},pool.nodeSelector.scheduling\.kubeml\.io/pool=acceptance")
        helm = ("helm", "--kubeconfig", str(config), "--kube-context", context, "--namespace", NAMESPACE)
        releases = json.loads(command(*helm, "list", "--all", "-o", "json"))
        if not releases:
            try:
                self.request(f"/api/v1/namespaces/{NAMESPACE}")
            except APIError as error:
                if error.status != 404:
                    raise
            else:
                raise ValueError("refusing to adopt an existing namespace without the benchmark release")
            command(*helm, "install", "kubeml", str(chart), "--create-namespace", "--wait", "--timeout", "90s",
                    "--set", values, timeout=100)
        elif len(releases) != 1 or releases[0]["name"] != "kubeml" or releases[0]["status"] != "deployed":
            raise ValueError("refusing to adopt unexpected Helm releases in the replay namespace")
        expected = command(*helm, "template", "kubeml", str(chart), "--set", values)
        if command(*helm, "get", "manifest", "kubeml").strip() != expected.strip():
            raise ValueError("installed Helm manifest differs from the requested chart")
        deployed = self.request(f"{APPS}/deployments/{CONTROLLER}")
        container = deployed["spec"]["template"]["spec"]["containers"][0]
        gate = next((item.get("value") for item in container.get("env", ()) if item["name"] == "KUBEML_GATE_IMAGE"), None)
        if container["image"] != IMAGE_TAGS["controller"] or container["imagePullPolicy"] != "Never" or gate != IMAGE_TAGS["controller"]:
            raise ValueError("unexpected benchmark controller deployment")
        actual = json.loads(command(*helm, "get", "values", "kubeml", "--all", "-o", "json"))
        if actual["pool"]["capacity"] != pool or actual["pool"]["nodeSelector"] != {GROUP + "/pool": "acceptance"}:
            raise ValueError("live benchmark release differs from requested pool")
        until(lambda: self.ledger()["epoch"]["number"] if "state.json" in self.request(LEDGER).get("data", {}) else 0,
              75, "observed VAP fail-closed startup and durable writer epoch")


def until(probe, seconds, description):
    deadline = time.monotonic() + seconds
    while True:
        if result := probe():
            return result
        left = deadline - time.monotonic()
        if left <= 0:
            raise RuntimeError(f"timed out: {description}")
        time.sleep(min(.2, left))


def job_projection(obj):
    meta = obj["metadata"]
    status = obj.get("status", {})
    fields = ("phase", "attempt", "latestCheckpoint", "progressStep", "lastDecision", "retry", "queueReason")
    return {"name": meta["name"], "uid": meta["uid"], "createdAt": meta["creationTimestamp"],
            **{key: status[key] for key in fields if key in status},
            "conditions": {item["type"]: {key: item[key] for key in ("status", "reason", "lastTransitionTime")}
                           for item in status.get("conditions", [])}}


def pod_projection(obj):
    meta, spec, status = obj["metadata"], obj["spec"], obj.get("status", {})
    worker = next((cs for cs in status.get("containerStatuses", []) if cs["name"] == "worker"), {})
    gate = next((cs for cs in status.get("initContainerStatuses", []) if cs["name"] == "permit"), {})
    gate_state = gate.get("state", {})
    state = worker.get("state", {})
    terminated = state.get("terminated", {})
    container = next(c for c in spec["containers"] if c["name"] == "worker")
    owner = next((identity for identity in meta.get("ownerReferences", []) if identity.get("controller")), {})
    return {"uid": meta["uid"], "name": meta["name"], "ownerUid": owner.get("uid"),
            "jobUid": meta["labels"][GROUP + "/job-uid"], "attempt": int(meta["labels"][GROUP + "/attempt"]),
            "node": spec.get("nodeName"), "nativeGraceSeconds": spec["terminationGracePeriodSeconds"],
            "requests": container["resources"]["requests"], "phase": status.get("phase"),
            "startedAt": state.get("running", {}).get("startedAt") or terminated.get("startedAt"),
            "finishedAt": terminated.get("finishedAt"), "exitCode": terminated.get("exitCode"),
            "reason": terminated.get("reason"), "signal": terminated.get("signal"),
            "imageID": worker.get("imageID"), "containerID": worker.get("containerID"),
            "gateImageID": gate.get("imageID"), "gateContainerID": gate.get("containerID"),
            "gateStartedAt": gate_state.get("running", {}).get("startedAt") or gate_state.get("terminated", {}).get("startedAt"),
            "deletionTimestamp": meta.get("deletionTimestamp"),
            "containerRestarts": worker.get("restartCount"), "createdAt": meta["creationTimestamp"]}


class Watch:
    def __init__(self, cluster, path, project, **selector):
        self.cluster, self.path, self.project, self.selector = cluster, path, project, selector
        self.history = []
        self.current = {}
        self.failure = None
        self.stop = threading.Event()
        self.sock = None
        self.socket_lock = threading.Lock()
        initial = cluster.request(path + "?" + urlencode(selector))
        self.rv = initial["metadata"]["resourceVersion"]
        for item in initial["items"]:
            self.record("INITIAL", item)
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def __enter__(self):
        return self

    @property
    def joined(self):
        return not self.thread.is_alive()

    def __exit__(self, *_):
        self.finish()
        self.thread.join(6)
        if self.thread.is_alive():
            self.failure = f"watch {self.path} did not stop after its server timeout"
            with self.socket_lock:
                if self.sock is not None:
                    try:
                        self.sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass  # The response closed while the shutdown was being issued.
            self.thread.join(11)
            if self.thread.is_alive():
                raise RuntimeError(f"watch {self.path} did not join after socket shutdown")

    def finish(self):
        self.stop.set()

    def set_socket(self, sock):
        with self.socket_lock:
            self.sock = sock

    def record(self, event, obj):
        uid = obj["metadata"]["uid"]
        entry = self.project(obj)
        self.history.append({"type": event, "seenWallNs": time.time_ns(),
                             "rv": obj["metadata"]["resourceVersion"], "data": entry})
        if event == "DELETED":
            self.current.pop(uid, None)
        else:
            self.current[uid] = entry

    def run(self):
        try:
            while not self.stop.is_set():
                query = urlencode({**self.selector, "watch": "true", "resourceVersion": self.rv,
                                   "timeoutSeconds": 4})
                with self.cluster.response(self.path + "?" + query, watch=self) as response:
                    for raw in response:
                        evt = json.loads(raw)
                        kind, obj = evt["type"], evt["object"]
                        if kind not in {"ADDED", "MODIFIED", "DELETED"}:
                            raise RuntimeError(f"watch {self.path} returned {kind}; refusing evidence with a gap")
                        self.rv = obj["metadata"]["resourceVersion"]
                        self.record(kind, obj)
        except ERRORS as error:
            if self.failure is None:
                self.failure = str(error)


def ledger_projection(obj):
    return json.loads(obj["data"]["state.json"])


def read_event_logs(cluster, jobs, raw):
    """Accumulate each stopped trainer's valid prefix and independent PVC errors."""
    try:
        claims = {p["metadata"]["name"]: p["metadata"] for p in cluster.request(CLAIMS)["items"]}
    except ERRORS as error:
        for name in jobs:
            raw["trainerErrors"][name] = [f"list PVCs: {error}"]
        return
    for name, job in jobs.items():
        uid = job["uid"]
        claim = checkpoint_claim(uid)
        records = raw["trainer"][name] = []
        errors = []
        reader = None
        try:
            if claims.get(claim, {}).get("labels", {}).get(JOB_UID) != uid:
                raise ValueError("owned checkpoint PVC not found")
            reader = cluster.request(PODS, "POST", {
                "apiVersion": "v1", "kind": "Pod", "metadata": {"generateName": "bench-read-"},
                "spec": {"restartPolicy": "Never", "automountServiceAccountToken": False,
                         "containers": [{"name": "read", "image": IMAGE_TAGS["pytorch"], "imagePullPolicy": "Never",
                                         "command": ["cat", "/checkpoints/bench-events.jsonl"],
                                         "volumeMounts": [{"name": "checkpoints", "mountPath": "/checkpoints", "readOnly": True}]}],
                         "volumes": [{"name": "checkpoints", "persistentVolumeClaim": {"claimName": claim, "readOnly": True}}]},
            })["metadata"]
            path = f"{PODS}/{reader['name']}"

            def terminal_phase():
                pod = cluster.request(path)
                if pod["metadata"]["uid"] != reader["uid"]:
                    raise ValueError("PVC reader was replaced")
                phase = pod.get("status", {}).get("phase")
                return phase if phase in {"Succeeded", "Failed"} else None

            if until(terminal_phase, 45, f"PVC reader {name}") != "Succeeded":
                errors.append("PVC reader exited unsuccessfully")
            with cluster.response(path + "/log") as response:
                for line in response:
                    if line.strip():
                        records.append(json.loads(line))
        except ERRORS as error:
            errors.append(f"read: {error}")
        finally:
            if reader is not None:
                try:
                    cluster.delete(f"{PODS}/{reader['name']}", reader["uid"])
                except ERRORS as error:
                    errors.append(f"delete reader: {error}")
        if errors:
            raw["trainerErrors"][name] = errors
