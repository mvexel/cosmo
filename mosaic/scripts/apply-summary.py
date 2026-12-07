#!/usr/bin/env python3
"""Summarize the per-diff statistics that `mosaic apply --stats` writes.

    apply-summary.py <apply.tsv>...

One line per file of statistics: how large the diffs were, how long a commit
took and how much it read and wrote. A commit is one diff.
"""
import sys

COLS = [
    "name",
    "chg_n", "chg_w", "chg_r",
    "app_n", "app_w", "app_r",
    "skip_n", "skip_w", "skip_r",
    "moved_nodes", "ways_patched", "rels_patched",
    "blocks_loaded", "bytes_loaded", "blocks_scanned", "bytes_scanned",
    "blocks_written", "splits",
    "block_bytes", "idmap_bytes", "table_bytes",
    "t_parse", "t_nodes", "t_ways", "t_rels", "t_flush", "t_commit",
    "wall", "cpu",
    "file_len", "free_bytes", "free_extents",
    "writes", "t_filter",
]


def read(path):
    rows = []
    with open(path) as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) != len(COLS):
                continue
            row = {"name": parts[0]}
            for key, value in zip(COLS[1:], parts[1:]):
                row[key] = float(value)
            row["changes"] = row["chg_n"] + row["chg_w"] + row["chg_r"]
            row["written"] = row["block_bytes"] + row["idmap_bytes"] + row["table_bytes"]
            rows.append(row)
    return rows


def pick(values, q):
    values = sorted(values)
    return values[min(len(values) - 1, int(q * (len(values) - 1) + 0.5))] if values else 0.0


def line(label, rows, key, scale=1.0, unit=""):
    v = [r[key] * scale for r in rows]
    print(f"  {label:<34} median {pick(v, 0.5):>10.3f}  95% {pick(v, 0.95):>10.3f}  max {max(v):>10.3f}  sum {sum(v):>12.2f} {unit}")


def main():
    for path in sys.argv[1:]:
        rows = read(path)
        if not rows:
            print(f"{path}: no rows")
            continue
        print(f"{path}: {len(rows)} commits")
        line("element versions in the diff", rows, "changes")
        line("nodes moved", rows, "moved_nodes")
        line("ways patched", rows, "ways_patched")
        line("relations patched", rows, "rels_patched")
        line("wall time", rows, "wall", unit="s")
        line("CPU time", rows, "cpu", unit="s")
        for key in ("t_parse", "t_nodes", "t_ways", "t_rels", "t_flush", "t_commit"):
            line("  " + key[2:], rows, key, unit="s")
        line("blocks rewritten", rows, "blocks_written")
        line("blocks split", rows, "splits")
        line("blocks read whole", rows, "blocks_loaded")
        line("  MiB", rows, "bytes_loaded", 1 / 2**20, "MiB")
        line("blocks searched for references", rows, "blocks_scanned")
        line("  MiB", rows, "bytes_scanned", 1 / 2**20, "MiB")
        line("written, MiB", rows, "written", 1 / 2**20, "MiB")
        line("  blocks", rows, "block_bytes", 1 / 2**20, "MiB")
        line("  ID map pages and tables", rows, "idmap_bytes", 1 / 2**20, "MiB")
        line("  other tables", rows, "table_bytes", 1 / 2**20, "MiB")
        line("write calls", rows, "writes")
        changes = sum(r["changes"] for r in rows)
        wall = sum(r["wall"] for r in rows)
        cpu = sum(r["cpu"] for r in rows)
        print(f"  per 1000 element versions: {1000 * wall / max(changes, 1):.4f} s wall, {1000 * cpu / max(changes, 1):.4f} s cpu")
        # Commits about as large as one minute of planet changes.
        near = [r for r in rows if 2500 <= r["changes"] <= 6000]
        if near:
            w = [r["wall"] for r in near]
            c = [r["cpu"] for r in near]
            print(f"  commits of 2500 to 6000 element versions: {len(near)}; wall median {pick(w, 0.5):.3f} s, max {max(w):.3f} s; cpu median {pick(c, 0.5):.3f} s, max {max(c):.3f} s")
        big = max(rows, key=lambda r: r["wall"])
        print(f"  slowest commit: {big['name']}, {int(big['changes'])} element versions, {big['wall']:.3f} s wall, {big['cpu']:.3f} s cpu, {int(big['blocks_written'])} blocks rewritten")
        last = rows[-1]
        print(f"  after the last: file {int(last['file_len'])} bytes, free {last['free_bytes'] / 2**20:.1f} MiB in {int(last['free_extents'])} extents")


if __name__ == "__main__":
    main()
