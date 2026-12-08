"""Release input and archive checks. Only the staging script calls this."""

import csv
from email.parser import BytesParser
import gzip
import hashlib
import json
from pathlib import Path
import sys
import tarfile
import tomllib
import zipfile


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def source(version, manifest, destination):
    paths = Path(manifest).read_text().splitlines()
    require(paths and len(paths) == len(set(paths)), "empty or duplicate local source paths")
    root = Path.cwd()
    for item in paths:
        path = Path(item)
        require(path.is_file() and not path.is_absolute() and path.as_posix() == item
                and not item.startswith("-") and all(not part.startswith(".") or part == ".github" for part in path.parts)
                and path.resolve() == root / path, f"unsafe local source path: {item}")

    def normalize(entry):
        entry.uid = entry.gid = entry.mtime = 0
        entry.uname = entry.gname = ""
        return entry

    with Path(destination).open("xb") as stream, gzip.GzipFile(fileobj=stream, mode="wb", filename="", mtime=0) as data:
        with tarfile.open(mode="w", fileobj=data) as tar:
            for item in sorted(paths):
                tar.add(item, f"kubeml-{version}/{item}", recursive=False, filter=normalize)
    with Path(destination).open("rb") as archive:
        print("local-" + hashlib.file_digest(archive, "sha256").hexdigest())


def field(path, prefix):
    values = [line.removeprefix(prefix).strip().strip('"') for line in Path(path).read_text().splitlines()
              if line.startswith(prefix)]
    require(len(values) == 1, f"expected one {prefix} field in {path}")
    return values[0]


def metadata(version, prefix):
    chart = "charts/kubeml/Chart.yaml"
    require(field(chart, "version:") == field(chart, "appVersion:") == version, "chart metadata version mismatch")
    with Path("python/pyproject.toml").open("rb") as file:
        require(tomllib.load(file)["project"]["version"] == version, "SDK project version mismatch")
    require(field("charts/kubeml/values.yaml", "  repository:") == prefix + "-controller", "chart image repository mismatch")
    for fixture in ("pytorch", "lora"):
        require(field(f"examples/{fixture}/trainingjob.yaml", "  image:") == f"{prefix}-{fixture}:{version}",
                f"{fixture} manifest image mismatch")


def wheel(version, archive):
    with zipfile.ZipFile(archive) as wheel_zip:
        dist = f"kubeml-{version}.dist-info"
        metadata_doc = BytesParser().parsebytes(wheel_zip.read(f"{dist}/METADATA"))
        require(metadata_doc["Name"] == "kubeml" and metadata_doc["Version"] == version, "SDK wheel metadata mismatch")
        require(wheel_zip.testzip() is None and all(name in wheel_zip.namelist() for name in (
            "kubeml/worker.py", "kubeml/checkpoint.py", "kubeml/torch_trainer.py", "kubeml/peft_trainer.py", f"{dist}/RECORD")),
            "SDK wheel omits a public module or is corrupt")
        records = list(csv.reader(wheel_zip.read(f"{dist}/RECORD").decode().splitlines()))
        require({row[0] for row in records} == set(wheel_zip.namelist()), "wheel RECORD and contents differ")


def image(version, filename, arch, tag, revision):
    manifests = configs = None
    labels = {"org.opencontainers.image.version": version, "org.opencontainers.image.revision": revision,
              "org.opencontainers.image.source": "https://github.com/Ayushjain8541/Kube-ML"}
    candidates = {}
    with tarfile.open(filename, "r|gz") as tar:
        for entry in tar:
            if not entry.isfile() or entry.size > 512 * 1024:
                continue
            if entry.name == "manifest.json":
                manifests = json.load(tar.extractfile(entry))
            elif entry.name == "oci-layout":
                configs = json.load(tar.extractfile(entry))
            elif entry.name.endswith(".json") or entry.name.startswith("blobs/sha256/"):
                data = tar.extractfile(entry).read()
                if data.startswith(b"{"):
                    try:
                        obj = json.loads(data)
                    except (UnicodeError, json.JSONDecodeError):
                        continue
                    if "architecture" in obj and "config" in obj:
                        candidates[entry.name] = obj
    require(configs == {"imageLayoutVersion": "1.0.0"}, "archive missing OCI image layout")
    require(manifests and len(manifests) == 1 and manifests[0]["RepoTags"] == [tag], "archive tag/platform mismatch")
    config = candidates.get(manifests[0]["Config"], {})
    require(config.get("architecture") == arch and config.get("os") == "linux", "archive image architecture mismatch")
    require(all(config["config"]["Labels"].get(key) == value for key, value in labels.items()), "archive image labels mismatch")


if __name__ == "__main__":
    operation, *args = sys.argv[1:]
    {"source": source, "metadata": metadata, "wheel": wheel, "image": image}[operation](*args)
