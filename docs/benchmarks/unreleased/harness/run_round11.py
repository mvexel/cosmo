#!/usr/bin/env python3
import random, subprocess, time, pathlib
P = pathlib.Path.home() / "cosmo-perf"; R = P / "results" / "round11.jsonl"
while subprocess.run(["pgrep", "-f", "run_round10.py"], capture_output=True).returncode == 0: time.sleep(10)
subprocess.run(f"cp -r {P}/cand16/target {P}/cand19/target && cd {P}/cand19 && cargo build --release > {P}/results/build-cand19.log 2>&1", shell=True, check=True)
PREV = P / "cand16/target/release/cosmo"; FIN = P / "cand19/target/release/cosmo"
random.seed(11)
runs = [(lab, b, w, []) for rep in (1, 2) for (lab, b) in ((f"s-prev-r{rep}", PREV), (f"s-final-r{rep}", FIN)) for w in ("roads", "buildings", "areas")]
random.shuffle(runs)
runs += [("s-final-limits", FIN, w, ["--jobs", "4", "--memory-max", "16G", "--prlimit-data", "4294967296"]) for w in ("roads", "buildings", "areas")]
for lab, b, w, extra in runs:
    time.sleep(60)
    cmd = ["python3", str(P / "bench.py"), "--results", str(R), "--binary", str(b), "--label", lab, "--regions", "us", "--workloads", w, "--timeout", "1800"] + (extra or ["--jobs", "8"])
    subprocess.run(cmd)
print("done-11")
