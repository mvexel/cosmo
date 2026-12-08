"""Engine benchmark driver for the benchmark host.

Runs one cosmo binary over regions x workloads, optionally with a persisted node cache,
optionally several jobs at once, each in its own systemd scope with a memory cap.
Appends one JSON row per job to the results file.
"""
import argparse
import json
import os
import shutil
import subprocess
import threading
import time
from pathlib import Path

STRESS = Path.home() / 'cosmo-stress'          # inputs, catalog.json and workload configs
CATALOG = json.loads((STRESS / 'catalog.json').read_text())
PERF = Path.home() / 'cosmo-perf'
WORK = PERF / 'work'
CACHES = PERF / 'caches'
TIMEOUT = 90 * 60


def tree_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.stat(os.path.join(root, name)).st_blocks * 512
            except OSError:
                pass
    return total


def evict(path):
    """Drop a file's clean pages from the page cache (no root needed)."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    except OSError:
        pass
    try:
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
    finally:
        os.close(fd)


def pressure():
    try:
        line = Path('/proc/pressure/memory').read_text().splitlines()[0]
        return float(line.split('avg10=')[1].split()[0])
    except (OSError, IndexError, ValueError):
        return None


class Job:
    timeout = TIMEOUT

    prlimit_data = None
    extra = []

    def __init__(self, binary, label, region, workload, fmt, jobs, cache, mem, slot=0):
        self.key = f'{label}:{region}:{workload}:{fmt}:j{jobs}:mem{mem}:slot{slot}'
        self.meta = dict(label=label, region=region, workload=workload, format=fmt, jobs=jobs,
                         cache=bool(cache), memory_max=mem, slot=slot)
        self.attempt = WORK / self.key.replace(':', '-')
        shutil.rmtree(self.attempt, ignore_errors=True)
        self.scratch = self.attempt / 'scratch'
        self.scratch.mkdir(parents=True)
        ext = {'parquet': 'parquet', 'geojsonl': 'geojsonl'}[fmt]
        self.cmd = ['systemd-run', '--user', '--scope', '-q', '-p', f'MemoryMax={mem}', '-p', 'MemorySwapMax=0']
        if Job.prlimit_data:
            self.cmd += ['prlimit', f'--data={Job.prlimit_data}']
        self.cmd += [str(binary), '--json-events', 'convert', '--input', CATALOG[region]['path'],
                    '--filters', str(STRESS / 'workloads' / f'{workload}.yaml'),
                    '--output', str(self.attempt / f'out.{ext}'), '--format', fmt, '--jobs', str(jobs),
                    '--manifest', str(self.attempt / 'manifest.json')]
        if cache:
            self.cmd += ['--node-cache-file', str(cache)]
        self.cmd += Job.extra
        self.peaks = {'rss_kb': 0, 'anon_kb': 0, 'file_kb': 0, 'scratch_bytes': 0, 'mem_pressure_avg10': 0.0, 'majflt': 0}
        self.phases, self.last, self.warns = [], {}, []

    def start(self):
        env = {**os.environ, 'TMPDIR': str(self.scratch)}
        self.started = time.monotonic()
        self.proc = subprocess.Popen(self.cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                                     cwd=self.attempt)
        threading.Thread(target=self._sample, daemon=True).start()
        self.killer = threading.Timer(Job.timeout, self.proc.kill)
        self.killer.start()
        self.reader = threading.Thread(target=self._read)
        self.reader.start()

    def _sample(self):
        while self.proc.poll() is None:
            try:
                status = Path(f'/proc/{self.proc.pid}/status').read_text()
                fields = dict(line.split(':', 1) for line in status.splitlines() if ':' in line)
                for name, field in (('rss_kb', 'VmRSS'), ('anon_kb', 'RssAnon'), ('file_kb', 'RssFile')):
                    if field in fields:
                        self.peaks[name] = max(self.peaks[name], int(fields[field].split()[0]))
            except (OSError, ValueError):
                pass
            try:
                stat = Path(f'/proc/{self.proc.pid}/stat').read_text().rsplit(')', 1)[1].split()
                self.peaks['majflt'] = max(self.peaks.get('majflt', 0), int(stat[9]))
                self.peaks['cpu_s'] = round((int(stat[11]) + int(stat[12])) / os.sysconf('SC_CLK_TCK'), 1)
                self.peaks['user_s'] = round(int(stat[11]) / os.sysconf('SC_CLK_TCK'), 1)
                self.peaks['sys_s'] = round(int(stat[12]) / os.sysconf('SC_CLK_TCK'), 1)
                self.peaks['threads'] = max(self.peaks.get('threads', 0), int(stat[17]))
            except (OSError, ValueError, IndexError):
                pass
            self.peaks['scratch_bytes'] = max(self.peaks['scratch_bytes'], tree_bytes(self.scratch))
            p = pressure()
            if p is not None:
                self.peaks['mem_pressure_avg10'] = max(self.peaks['mem_pressure_avg10'], p)
            time.sleep(1)

    def _read(self):
        for raw in self.proc.stderr:
            try:
                event = json.loads(raw)
            except ValueError:
                continue
            kind = event.get('event')
            if kind == 'phase':
                self.phases.append((event['phase'], round(time.monotonic() - self.started, 2)))
            elif kind == 'diagnostic' and event.get('level') in ('WARN', 'ERROR'):
                if len(self.warns) < 5:
                    self.warns.append(str(event.get('fields', {}).get('message'))[:200])
            elif kind in ('completed', 'failed'):
                self.last = event

    def finish(self, results):
        self.reader.join()
        code = self.proc.wait()
        self.killer.cancel()
        wall = time.monotonic() - self.started
        artifacts = self.last.get('artifacts') or []
        # phase durations from arrival offsets
        durations, prev_name, prev_t = {}, None, 0.0
        for name, t in self.phases:
            if prev_name:
                durations[prev_name] = round(t - prev_t, 2)
            prev_name, prev_t = name, t
        if prev_name:
            durations[prev_name] = round(wall - prev_t, 2)
        row = {'key': self.key, **self.meta, 'exit': code, 'wall_s': round(wall, 2),
               'engine_s': self.last.get('elapsed_seconds'), 'event': self.last.get('event'),
               'code': self.last.get('code'), 'class': self.last.get('class'),
               'message': (self.last.get('message') or '')[:300] if self.last.get('event') == 'failed' else None,
               'features': sum(a['features'] for a in artifacts),
               'output_bytes': sum(a['bytes'] or 0 for a in artifacts),
               'phases': durations, 'warns': self.warns, **self.peaks}
        with open(results, 'a') as out:
            out.write(json.dumps(row) + '\n')
        print(json.dumps({k: row[k] for k in ('key', 'exit', 'wall_s', 'features', 'phases', 'anon_kb', 'file_kb',
                                              'scratch_bytes', 'mem_pressure_avg10', 'majflt')}), flush=True)
        shutil.rmtree(self.attempt, ignore_errors=True)
        return row


def done(results, key):
    p = Path(results)
    return p.exists() and any(json.loads(l)['key'] == key for l in p.read_text().splitlines() if l.strip())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--binary', required=True)
    ap.add_argument('--label', required=True)
    ap.add_argument('--results', required=True)
    ap.add_argument('--regions', nargs='+', required=True)
    ap.add_argument('--workloads', nargs='+', required=True)
    ap.add_argument('--format', default='parquet')
    ap.add_argument('--jobs', nargs='+', type=int, default=[8])
    ap.add_argument('--cache', action='store_true', help='use ~/cosmo-perf/caches/<region>.<layout>.nodecache')
    ap.add_argument('--layout', default='sparse')
    ap.add_argument('--cold', action='store_true', help='evict input and cache from the page cache before each job')
    ap.add_argument('--memory-max', default='24G')
    ap.add_argument('--concurrent', type=int, default=1)
    ap.add_argument('--timeout', type=int, default=TIMEOUT)
    ap.add_argument('--extra', default='', help='extra cosmo convert arguments (put them in the label yourself)')
    ap.add_argument('--prlimit-data', type=int, default=None, help='RLIMIT_DATA in bytes via prlimit')
    ap.add_argument('--prewarm', action='store_true', help='read input and cache into the page cache from this (uncapped) process before each batch')
    args = ap.parse_args()
    Job.timeout = args.timeout
    Job.prlimit_data = args.prlimit_data
    Job.extra = args.extra.split() if args.extra else []
    WORK.mkdir(parents=True, exist_ok=True)
    for region in args.regions:
        cache = CACHES / f'{region}.{args.layout}.nodecache' if args.cache else None
        for workload in args.workloads:
            for jobs in args.jobs:
                label = args.label + ('-warm' if args.prewarm else '') + (f'-data{args.prlimit_data >> 20}M' if args.prlimit_data else '') + (f'-{args.layout}' if args.cache and args.layout != 'sparse' else '') + ('-cold' if args.cold else '') + (f'-x{args.concurrent}' if args.concurrent > 1 else '')
                batch = [Job(args.binary, label, region, workload, args.format, jobs, cache, args.memory_max, slot)
                         for slot in range(args.concurrent)]
                if all(done(args.results, j.key) for j in batch):
                    continue
                if args.cold:
                    evict(CATALOG[region]['path'])
                    if cache:
                        evict(str(cache))
                if args.prewarm:
                    for f in [CATALOG[region]['path']] + ([str(cache)] if cache else []):
                        with open(f, 'rb') as fh:
                            while fh.read(1 << 24):
                                pass
                for job in batch:
                    job.start()
                for job in batch:
                    job.finish(args.results)


if __name__ == '__main__':
    main()
