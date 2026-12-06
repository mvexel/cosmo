#!/usr/bin/env python3
import random, subprocess, time, pathlib
P = pathlib.Path.home() / "cosmo-perf"; R = P / "results" / "round13.jsonl"
subprocess.run(f"cp -r {P}/cand20/target {P}/cand21/target && cd {P}/cand21 && cargo build --release > {P}/results/build-cand21.log 2>&1", shell=True, check=True)
BASE = P / "cand20/target/release/cosmo"; NEW = P / "cand21/target/release/cosmo"
random.seed(13)
subprocess.run(["python3", str(P / "bench.py"), "--results", str(R), "--binary", str(BASE), "--label", "u-warmup", "--regions", "us", "--workloads", "roads", "--jobs", "8", "--timeout", "1800"])
for rep in (1, 2, 3):
    runs = [(f"u-{n}-r{rep}", b, w) for (n, b) in (("base", BASE), ("rows", NEW)) for w in ("roads", "buildings")]
    random.shuffle(runs)
    for lab, b, w in runs:
        time.sleep(60)
        subprocess.run(["python3", str(P / "bench.py"), "--results", str(R), "--binary", str(b), "--label", lab, "--regions", "us", "--workloads", w, "--jobs", "8", "--timeout", "1800"])
print("done-13")
