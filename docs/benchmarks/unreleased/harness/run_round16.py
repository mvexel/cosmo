#!/usr/bin/env python3
# Paired round for docs/performance.md: 0.3.0 plus the reporting-only contract commits (f5b90bd) against main (67f31e0).
import random, subprocess, time, pathlib
P = pathlib.Path.home() / "cosmo-perf"; R = P / "results" / "round16.jsonl"
subprocess.run(f"cd {P}/base030 && cargo build --release > {P}/results/build-base030.log 2>&1", shell=True, check=True)
subprocess.run(f"cp -r {P}/cand22/target {P}/cand23/target && cd {P}/cand23 && cargo build --release > {P}/results/build-cand23.log 2>&1", shell=True, check=True)
BIN = {"base": str(P / "base030/target/release/cosmo"), "main": str(P / "cand23/target/release/cosmo")}
def run(lab, b, region, w, extra, gap):
    time.sleep(gap)
    subprocess.run(["python3", str(P / "bench.py"), "--results", str(R), "--binary", BIN[b], "--label", lab, "--regions", region, "--workloads", w, "--timeout", "2400"] + extra)
run("x-warmup", "main", "us", "roads", ["--jobs", "8"], 0)
random.seed(16)
for rep in (1, 2):
    runs = [(b, w) for b in ("base", "main") for w in ("roads", "buildings", "areas", "trees")]
    random.shuffle(runs)
    for b, w in runs: run(f"x-{b}-r{rep}", b, "us", w, ["--jobs", "8"], 60)
for rep in (1, 2):
    runs = [(b, reg, w) for b in ("base", "main") for reg in ("california", "utah") for w in ("roads", "buildings", "areas")]
    random.shuffle(runs)
    for b, reg, w in runs: run(f"x-{b}-r{rep}", b, reg, w, ["--jobs", "8"], 30)
for b in ("main", "base"):
    for w in ("roads", "buildings", "areas"): run(f"x-{b}-limits", b, "us", w, ["--jobs", "4", "--memory-max", "16G", "--prlimit-data", "4294967296"], 60)
for b in ("main", "base"):
    for j in ("1", "2", "4"): run(f"x-{b}", b, "us", "buildings", ["--jobs", j], 60)
print("done-16")
