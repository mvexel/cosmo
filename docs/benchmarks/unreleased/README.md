# Raw results for the Unreleased section of `docs/performance.md`

The measurements summarised in [docs/performance.md](../../performance.md#unreleased). Rename this directory to the version number when the release is tagged.

## Contents

- `results/`: one JSON line per run. Fields include `label` (which build and repeat), `region`, `workload`, `jobs`, `wall_s`, `user_s` and `sys_s` (CPU-seconds; recorded from round 9 on, `cpu_s` from round 5), `anon_kb` (peak own memory), `rss_kb`, `file_kb`, `scratch_bytes` (node cache on disk), `phases` (seconds per phase) and `exit`.
- `harness/bench.py`: runs one binary over inputs and workloads, each run in its own systemd scope with a memory limit, sampling `/proc` once a second.
- `harness/run_round*`: the script of each round. They name build directories by number (`cand16`, ...); the commit each one was built from is in the table below for the rounds the document cites.
- `workloads/`: the four filter configurations.

The inputs are Geofabrik extracts of 2026-11-30 (United States, California, Utah and others) and are not included.

## Which rounds to trust

On the machine used, a run's speed depends on what ran just before it. Rounds 1 to 9 ran builds in a fixed order with 20 s pauses; differences under about 25% between builds in those rounds are not evidence. From round 10 on, order is shuffled and pauses are 60 s for whole-US runs.

| Round | What it compares | Builds |
|---|---|---|
| 16 | 0.3.0 against `main`: the tables in the document | `f5b90bd` (0.3.0 plus reporting), `67f31e0` |
| 15 | End-to-end figures for `37c12ad` | `37c12ad` |
| 14 | Sparse against compact cache on California | `f50e460` |
| 13 | Row columns by position | `f50e460`, `f642e2c` |
| 12 | Way blocks indexed in place | `de838c1`, `f50e460` |
| 11 | Column encodings | `8b5f04f`, `de838c1` |
| 10 | Row group size; two lookup-batching variants (not merged) | `8b5f04f`, `9199a03`, `771ef02` |
| 1 to 9 | Earlier candidates, fixed order | various |

Sub-second runs (Utah) have no CPU or memory figures: the sampling interval is one second.
