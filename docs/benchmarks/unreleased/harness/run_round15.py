#!/usr/bin/env python3
import random, subprocess, time, pathlib
P = pathlib.Path.home() / "cosmo-perf"; R = P / "results" / "round15.jsonl"
subprocess.run(f"cp -r {P}/cand21/target {P}/cand22/target && cd {P}/cand22 && cargo build --release > {P}/results/build-cand22.log 2>&1", shell=True, check=True)
B = str(P / "cand22/target/release/cosmo")
def run(lab, region, w, extra, gap):
    time.sleep(gap)
    subprocess.run(["python3", str(P / "bench.py"), "--results", str(R), "--binary", B, "--label", lab, "--regions", region, "--workloads", w, "--timeout", "1800"] + extra)
run("w-warmup", "us", "roads", ["--jobs", "8"], 0)
random.seed(15)
runs = [(f"w-final-r{rep}", w) for rep in (1, 2) for w in ("roads", "buildings", "areas")]
random.shuffle(runs)
for lab, w in runs: run(lab, "us", w, ["--jobs", "8"], 60)
for w in ("roads", "buildings", "areas"): run("w-final-limits", "us", w, ["--jobs", "4", "--memory-max", "16G", "--prlimit-data", "4294967296"], 60)
for w in ("roads", "buildings", "areas", "trees"): run("w-final", "us" if w == "trees" else "california", w, ["--jobs", "8"], 30)
for w in ("roads", "buildings", "areas"): run("w-final", "utah", w, ["--jobs", "8"], 10)
print("done-15")
