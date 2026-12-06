#!/usr/bin/env python3
import random, subprocess, time, pathlib
P = pathlib.Path.home() / "cosmo-perf"; R = P / "results" / "round14.jsonl"
while subprocess.run(["pgrep", "-f", "run_round13.py"], capture_output=True).returncode == 0: time.sleep(10)
B = P / "cand20/target/release/cosmo"
random.seed(14)
for rep in (1, 2, 3):
    runs = [(f"v-{n}-r{rep}", x, w) for (n, x) in (("auto", ""), ("compact", "--node-cache-mode=compact")) for w in ("roads", "buildings", "areas")]
    random.shuffle(runs)
    for lab, x, w in runs:
        time.sleep(30)
        cmd = ["python3", str(P / "bench.py"), "--results", str(R), "--binary", str(B), "--label", lab, "--regions", "california", "--workloads", w, "--jobs", "8", "--timeout", "1800"]
        if x: cmd.append("--extra=" + x)
        subprocess.run(cmd)
print("done-14")
