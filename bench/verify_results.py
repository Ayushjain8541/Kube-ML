"""Reject incomplete, stale, or corrupted evidence before staging a public release."""

import gzip
import hashlib
import json
from math import isclose
from pathlib import Path
import re

from bench.metrics import REGISTERED_POLICIES, REGISTERED_SEEDS, Run, summarize
from bench.observe import derive
from bench.run import ARRIVAL_JITTER_BOUND_NS, digest, manifest as job_manifest, source_provenance

CAMPAIGNS = {
    'immediate': ('contention', 'immediate', REGISTERED_POLICIES['immediate']),
    'cooperative': ('contention', 'cooperative', REGISTERED_POLICIES['cooperative']),
    'uncontended': ('uncontended', 'immediate', REGISTERED_POLICIES['immediate']),
}
ACCEPTANCE = ('acceptance/cpu-demo.md', 'acceptance/grafana-live-cpu.webp', 'acceptance/live-metrics.json')
REPORTS = ('trace.json', 'environment.json', 'summary.json', 'summary.csv', 'report.md')
BASE = Path('bench/results')


def raw_names(policies: tuple[str, ...]) -> list[str]:
    return [f'raw-{policy}-{seed}.json.gz' for seed in REGISTERED_SEEDS for policy in policies]


def sha256(path: Path) -> str:
    with path.open('rb') as file:
        return hashlib.file_digest(file, 'sha256').hexdigest()


def expected_paths() -> set[Path]:
    return {BASE / name for name in ACCEPTANCE} | {
        BASE / label / name
        for label, (_, _, policies) in CAMPAIGNS.items()
        for name in (*REPORTS, *raw_names(policies))
    }

def verify_acceptance(sample: dict) -> None:
    if not (any(row['metric'].get('policy') == 'CheckpointAware'
                and row['metric'].get('reason') == 'PreemptionRequired'
                and float(row['value'][1]) > 0 for row in sample['decisions'])
            and any(row['metric'].get('__name__') == 'kubeml_recovery_duration_seconds_count'
                    and float(row['value'][1]) > 0 for row in sample['recoveries'])):
        raise ValueError('acceptance sample must show live preemption and recovery')


def verify_trial_observations(run: Run, trace: dict) -> None:
    metrics, waits = run.metrics, run.urgent_wait_s
    try:
        raw = run.observations
        submissions = raw['submissions']
        if set(submissions) != {row['name'] for row in trace['jobs']}:
            raise ValueError('submission observations do not match the trace')
        for row in trace['jobs']:
            late = submissions[row['name']]['sendOffsetNs'] - int(row['at'] * 1e9)
            if not 0 <= late <= ARRIVAL_JITTER_BOUND_NS:
                raise ValueError(f"{row['name']} exceeded the registered arrival jitter bound")
        derive(run, trace, raw)
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f'incomplete trial observations: {run.policy} seed {run.seed}: {error}') from error

    for recorded, observed in ((metrics, run.metrics), (waits, run.urgent_wait_s)):
        if recorded.keys() != observed.keys() or any(
            not isclose(recorded[key], value, rel_tol=1e-12, abs_tol=1e-12)
            if isinstance(value, float) and type(recorded[key]) in (int, float)
            else type(recorded[key]) is not type(value) or recorded[key] != value
            for key, value in observed.items()
        ):
            raise ValueError(f'trial metrics differ from observations: {run.policy} seed {run.seed}')
    run.metrics, run.urgent_wait_s = metrics, waits


def verify_results(root: Path) -> None:
    manifest = BASE / 'SHA256SUMS'
    checksums = {}
    for line in (root / manifest).read_text().splitlines():
        checksum, _, name = line.partition('  ')
        path = Path(name)
        if not re.fullmatch(r'[0-9a-f]{64}', checksum) or path.as_posix() != name or path in checksums:
            raise ValueError(f'invalid evidence checksum entry: {line}')
        checksums[path] = checksum
    expected = expected_paths()
    if missing := expected - checksums.keys():
        raise ValueError(f'missing registered evidence: {", ".join(sorted(map(str, missing)))}')
    actual = {path.relative_to(root) for path in (root / BASE).rglob('*') if not path.is_dir()}
    if checksums.keys() != expected or actual != expected | {manifest}:
        raise ValueError('unexpected content in the release evidence directory or manifest')
    for path, checksum in checksums.items():
        file = root / path
        if not file.is_file() or file.resolve() != root.resolve() / path or sha256(file) != checksum:
            raise ValueError(f'evidence checksum mismatch: {path}')

    verify_acceptance(json.loads((root / BASE / 'acceptance/live-metrics.json').read_bytes()))
    provenance = source_provenance(root)
    images = None
    for label, (trace_name, mode, policies) in CAMPAIGNS.items():
        folder = root / BASE / label
        trace_path = root / 'bench' / 'traces' / f'{trace_name}.json'
        fingerprint = sha256(trace_path)
        if sha256(folder / 'trace.json') != fingerprint:
            raise ValueError(f'{label} trace does not match the frozen input')
        trace = json.loads(trace_path.read_bytes())
        urgent_jobs = {job['name'] for job in trace['jobs'] if job['priority'] == 100}
        term = trace['termination']
        termination = digest({**term, 'mode': mode, 'actualGraceSeconds': term[mode + 'GraceSeconds']})
        env = json.loads((folder / 'environment.json').read_bytes())
        if (env['seeds'] != list(REGISTERED_SEEDS) or env['policies'] != list(policies) or env['mode'] != mode
                or env['trace_sha256'] != fingerprint or env['termination_sha256'] != termination
                or any(env.get(key) != value for key, value in provenance.items())):
            raise ValueError(f'{label} environment does not match the registered campaign or release source')
        if images is None:
            images = env['images']
        if env['images'] != images:
            raise ValueError(f'{label} used a different image set')
        runs = []
        for seed in REGISTERED_SEEDS:
            arrivals = digest({'seed': seed, 'arrivals': [(row['at'], job_manifest(row, seed, trace)) for row in trace['jobs']]})
            for policy in policies:
                with gzip.open(folder / f'raw-{policy}-{seed}.json.gz', 'rt') as raw:
                    run = Run(**json.load(raw))
                if (run.seed != seed or run.policy != policy or run.mode != mode or run.trace_hash != fingerprint
                        or run.termination_hash != termination or run.arrivals_hash != arrivals or run.gpu_evidence
                        or run.urgent_wait_s.keys() != urgent_jobs or run.metrics.get('waste_cpu_core_s') is None
                        or run.error is not None or run.metrics.get('successful_jobs') != len(trace['jobs'])
                        or run.metrics.get('duplicate_admissions') != 0 or run.metrics.get('budget_violation_transitions') != 0):
                    raise ValueError(f'{label} invalid trial: {policy} seed {seed}')
                verify_trial_observations(run, trace)
                runs.append(run)
        summary = summarize(runs)
        recomputed = {'gpu': summary.gpu, 'policies': summary.policies, 'comparisons': summary.comparisons}
        if json.loads((folder / 'summary.json').read_bytes()) != recomputed:
            raise ValueError(f'{label} summary does not match the full raw cohort')


if __name__ == '__main__':
    try:
        verify_results(Path(__file__).resolve().parents[1])
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise SystemExit(f'release evidence: {error}') from None
    print('Verified all registered CPU trials and live acceptance evidence.')
