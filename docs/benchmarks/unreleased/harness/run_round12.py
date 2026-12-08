#!/usr/bin/env python3
import random, subprocess, time, pathlib
P = pathlib.Path.home() / "cosmo-perf"; R = P / "results" / "round12.jsonl"
subprocess.run(f"cp -r {P}/cand19/target {P}/cand20/target && cd {P}/cand20 && cargo build --release > {P}/results/build-cand20.log 2>&1", shell=True, check=True)
BASE = P / "cand19/target/release/cosmo"; NEW = P / "cand20/target/release/cosmo"
random.seed(12)
subprocess.run(["python3", str(P / "bench.py"), "--results", str(R), "--binary", str(BASE), "--label", "t-warmup", "--regions", "us", "--workloads", "roads", "--jobs", "8", "--timeout", "1800"])
for rep in (1, 2, 3):
    runs = [(f"t-{n}-r{rep}", b, w) for (n, b) in (("base", BASE), ("waydec", NEW)) for w in ("roads", "buildings", "areas")]
    random.shuffle(runs)
    for lab, b, w in runs:
        time.sleep(60)
        subprocess.run(["python3", str(P / "bench.py"), "--results", str(R), "--binary", str(b), "--label", lab, "--regions", "us", "--workloads", w, "--jobs", "8", "--timeout", "1800"])
for w in ("roads", "buildings"):
    for n, b in (("base", BASE), ("waydec", NEW)):
        time.sleep(60)
        subprocess.run(["python3", str(P / "bench.py"), "--results", str(R), "--binary", str(b), "--label", f"t-{n}-j1", "--regions", "us", "--workloads", w, "--jobs", "1", "--timeout", "1800"])
print("done-12")
