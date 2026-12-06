#!/usr/bin/env python3
# Randomized-order rounds: each rep is a shuffled block of all configs, with a cool-down and a temperature note before each run.
import random, subprocess, time, pathlib, json, re
P = pathlib.Path.home() / "cosmo-perf"; R = P / "results" / "round10.jsonl"; NOTE = P / "results" / "round10-state.jsonl"
FIN = P / "cand16/target/release/cosmo"; SORT = P / "cand17/target/release/cosmo"; TWO = P / "cand18/target/release/cosmo"
configs = [("r-rg131k", FIN, ""), ("r-rg1m", FIN, "--parquet-row-group-rows=1048576"), ("r-sorted", SORT, ""), ("r-twopass", TWO, "")]
random.seed(20261205)
while subprocess.run(["pgrep", "-f", "run_round9.sh"], capture_output=True).returncode == 0: time.sleep(10)
def state():
    out = subprocess.run(["sensors"], capture_output=True, text=True).stdout
    m = re.search(r"Package id 0:\s+\+([\d.]+)", out)
    mhz = [float(l.split(":")[1]) for l in open("/proc/cpuinfo") if l.startswith("cpu MHz")]
    return {"pkg_c": float(m.group(1)) if m else None, "mhz_max": max(mhz), "t": time.time()}
for rep in range(1, 5):
    block = [(lab, b, x, w) for (lab, b, x) in configs for w in ("roads", "buildings")]
    random.shuffle(block)
    for lab, b, x, w in block:
        time.sleep(60)
        s = state(); s.update(label=f"{lab}-r{rep}", workload=w)
        with open(NOTE, "a") as f: f.write(json.dumps(s) + "\n")
        cmd = ["python3", str(P / "bench.py"), "--results", str(R), "--binary", str(b), "--label", f"{lab}-r{rep}", "--regions", "us", "--workloads", w, "--jobs", "8", "--timeout", "1800"]
        if x: cmd.append("--extra=" + x)
        subprocess.run(cmd)
print("done-10")
