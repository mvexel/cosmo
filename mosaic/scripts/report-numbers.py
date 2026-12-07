#!/usr/bin/env python3
"""The numbers of docs/report.md that are computed rather than copied.

    report-numbers.py <evidence dir>

Reads the stage logs of evidence.sh (as copied to docs/evidence) and prints
the medians of the benchmark rounds, the ratios between tools, the bytes of
each part of the files that were built, and the projection to the planet.
A stage whose log is missing is left out.
"""
import os
import re
import statistics
import sys

MIB = 1048576.0


def load(root, name):
    path = os.path.join(root, name)
    return open(path, encoding="utf-8", errors="replace").read() if os.path.exists(path) else None


def timed(text, label):
    """A line of GNU time as evidence.sh writes it."""
    m = re.search(
        r"^%s: ([\d.]+) s wall, ([\d.]+)\+([\d.]+) s cpu, (\d+) KiB RSS" % re.escape(label), text, re.M
    )
    if not m:
        return None
    return dict(wall=float(m[1]), cpu=float(m[2]) + float(m[3]), mib=int(m[4]) / 1024)


def fmt_t(t):
    return "%.2f s wall, %.1f CPU-s, %.0f MiB" % (t["wall"], t["cpu"], t["mib"]) if t else "missing"


FRAMES = [
    "strings", "tagged nodes", "tagged node tags", "tagged node meta", "untagged nodes",
    "untagged node meta", "way ids", "way node refs", "way coords", "way tags", "way meta",
    "relation members", "relation geometry", "relation tags", "relation meta", "relation boxes",
]


def build(text):
    """What `mosaic build` and `mosaic stats` say about one file."""
    b = {}
    m = re.search(
        r"^elements: (\d+) nodes \((\d+) tagged\), (\d+) ways \((\d+) refs, \d+ missing nodes\), "
        r"(\d+) relations \((\d+) members, (\d+) inline vertices", text, re.M)
    if not m:
        return None
    b["nodes"], b["tagged"], b["ways"], b["refs"], b["rels"], b["members"], b["rverts"] = map(int, m.groups())
    m = re.search(r"^blocks: (\d+) holding ([\d.]+) MiB", text, re.M)
    b["nblocks"], b["blocks"] = int(m[1]), float(m[2])
    b["frames"] = {}
    for name in FRAMES:
        m = re.search(r"^  %s +([\d.]+) +[\d.]+%% +([\d.]+)$" % re.escape(name), text, re.M)
        b["frames"][name] = float(m[1])
    b["idmap"] = {}
    for kind in ("node", "way", "relation"):
        m = re.search(r"^%s ID map: (\d+) pages, (\d+) runs \(\d+ by home tile\), ([\d.]+) MiB" % kind, text, re.M)
        b["idmap"][kind] = dict(pages=int(m[1]), runs=int(m[2]), mib=float(m[3]))
    m = re.search(
        r"^temporary: node coordinates ([\d.]+) MiB mapped and node IDs ([\d.]+) MiB in memory, spill ([\d.]+) MiB",
        text, re.M)
    b["coords"], b["ids"], b["spill"] = float(m[1]), float(m[2]), float(m[3])
    m = re.search(r"^file: ([\d.]+) MiB, ([\d.]+)x the input \(([\d.]+) MiB\)", text, re.M)
    b["file"], b["pbf"] = float(m[1]), float(m[3])
    m = re.search(r"^file: (\d+) bytes, generation", text, re.M)
    if m:
        b["file"] = int(m[1]) / MIB
    m = re.search(r"^time: ([\d.]+) s wall, ([\d.]+) s cpu, peak RSS (\d+) MiB", text, re.M)
    b["time"] = dict(wall=float(m[1]), cpu=float(m[2]), mib=float(m[3]))
    b["phases"] = re.findall(r"^  ([A-Za-z ]+): ([\d.]+) s wall, ([\d.]+) s cpu", text, re.M)[:7]
    m = re.search(r"^  ID map page +\d+ +([\d.]+) +([\d.]+)$", text, re.M)
    b["idpages"] = float(m[2]) if m else sum(v["mib"] for v in b["idmap"].values())
    b["scan"] = timed(text, "mosaic scan all")
    b["scan_geometry"] = timed(text, "mosaic scan geometry")
    b["osmium_read"] = timed(text, "osmium fileinfo")
    b["osmpbf_read"] = timed(text, "osmpbf scan")
    m = re.search(r"memory of the reader itself, without the mapped file: (\d+) MiB", text)
    b["scan_own"] = int(m[1]) if m else None
    return b


def parts(b):
    """The file in the parts of the projection, in MiB."""
    f = b["frames"]
    way_geom, rel_geom = f["way coords"], f["relation geometry"]
    index = b["file"] - b["blocks"] - b["idmap"]["node"]["mib"]
    return dict(
        other=b["blocks"] - way_geom - rel_geom,  # what a PBF holds too, and block headers
        way_geom=way_geom,
        rel_geom=rel_geom,
        node_idmap=b["idmap"]["node"]["mib"],
        index=index,  # way and relation ID maps, directory, tables, slack
    )


def coefficients(b):
    p = parts(b)
    return dict(
        k=p["other"] / b["pbf"],
        way=p["way_geom"] * MIB / b["refs"],
        rel=p["rel_geom"] * MIB / b["rverts"],
        index=p["index"] * MIB / b["ways"],
    )


def predict(c, pbf, refs, rverts, ways, node_idmap):
    return (c["k"] * pbf + (c["way"] * refs + c["rel"] * rverts + c["index"] * ways) / MIB + node_idmap)


def rounds(text, start, stop=None):
    """Rows of bench.sh between two marker lines: name -> list of (wall, cpu, MiB)."""
    out = {}
    on = start is None
    for line in text.splitlines():
        if start is not None and line.startswith(start):
            on = True
            continue
        if stop is not None and on and line.startswith(stop):
            break
        p = line.split("\t")
        if on and len(p) == 7 and p[0].isdigit():
            out.setdefault(p[1], []).append((float(p[2]), float(p[3]) + float(p[4]), int(p[5]) / 1024))
    return out


def medians(rows):
    return {
        name: dict(
            wall=statistics.median(r[0] for r in v), lo=min(r[0] for r in v), hi=max(r[0] for r in v),
            cpu=statistics.median(r[1] for r in v), mib=statistics.median(r[2] for r in v), n=len(v))
        for name, v in rows.items()
    }


def show_rounds(title, med):
    print(title)
    for name, m in med.items():
        print("  %-24s %7.2f s (%.2f to %.2f), %7.1f CPU-s, %6.0f MiB, %d rounds" % (
            name, m["wall"], m["lo"], m["hi"], m["cpu"], m["mib"], m["n"]))


def ratios(med, a, b):
    if a in med and b in med:
        x, y = med[a], med[b]
        print("  %s against %s: %.2f of the wall time, %.2f of the CPU, %.2f of the memory" % (
            a, b, x["wall"] / y["wall"], x["cpu"] / y["cpu"], x["mib"] / y["mib"]))


def extracts(text):
    out = []
    for m in re.finditer(
            r"^== (\S+) +bbox \S+\nmosaic: ([\d.]+) s wall, ([\d.]+)\+([\d.]+) s cpu, (\d+) KiB RSS\n"
            r"wrote \[(\d+), (\d+), (\d+)\] elements\n"
            r"read ([\d.]+) MiB of ([\d.]+) MiB \(([\d.]+)%\), output ([\d.]+) MiB.*\n"
            r"extract: open ([\d.]+) s, select ([\d.]+) s, write ([\d.]+) s.*\n"
            r"osmium: ([\d.]+) s wall, ([\d.]+)\+([\d.]+) s cpu, (\d+) KiB RSS\n"
            r"osmium diff: (\w+)", text, re.M):
        g = m.groups()
        out.append(dict(
            name=g[0], wall=float(g[1]), cpu=float(g[2]) + float(g[3]), mib=int(g[4]) / 1024,
            elements=int(g[5]) + int(g[6]) + int(g[7]), read=float(g[8]), file=float(g[9]), share=float(g[10]),
            out=float(g[11]), select=float(g[13]), write=float(g[14]),
            o_wall=float(g[15]), o_cpu=float(g[16]) + float(g[17]), o_mib=int(g[18]) / 1024, diff=g[19]))
    return out


def show_extracts(title, rows):
    print(title)
    for e in rows:
        print("  %-7s output %7.1f MiB, read %7.1f MiB = %5.2f%% of the file = %.2f x the output; %d elements; %s" % (
            e["name"], e["out"], e["read"], e["share"], e["read"] / e["out"], e["elements"], e["diff"]))
        print("          mosaic %6.2f s, %6.1f CPU-s, %5.0f MiB (select %.2f s, write %.2f s); osmium %6.2f s, %6.1f CPU-s, %5.0f MiB" % (
            e["wall"], e["cpu"], e["mib"], e["select"], e["write"], e["o_wall"], e["o_cpu"], e["o_mib"]))


def main():
    root = sys.argv[1]
    builds = {}
    for key, name in (("California", "ca.log"), ("United States", "us.log"), ("sample", "sample.log")):
        text = load(root, name)
        if text and build(text):
            builds[key] = build(text)
            builds[key]["text"] = text

    print("== files built")
    for key, b in builds.items():
        p = parts(b)
        f = b["frames"]
        print("%s: PBF %.1f MiB, file %.1f MiB = %.3f x; %d blocks of %.1f KiB on average" % (
            key, b["pbf"], b["file"], b["file"] / b["pbf"], b["nblocks"], b["blocks"] * 1024 / b["nblocks"]))
        rows = [
            ("untagged nodes: ID and coordinates", f["untagged nodes"]),
            ("untagged nodes: metadata", f["untagged node meta"]),
            ("tagged nodes", f["tagged nodes"] + f["tagged node tags"] + f["tagged node meta"]),
            ("ways: IDs, node refs, tags, metadata", f["way ids"] + f["way node refs"] + f["way tags"] + f["way meta"]),
            ("ways: coordinates", f["way coords"]),
            ("relations: members, tags, metadata", f["relation members"] + f["relation tags"] + f["relation meta"]),
            ("relations: geometry, bounding boxes", f["relation geometry"] + f["relation boxes"]),
            ("strings", f["strings"]),
            ("ID maps", sum(v["mib"] for v in b["idmap"].values())),
        ]
        rest = b["file"] - sum(v for _, v in rows)
        for name, v in rows + [("directory, tables, block headers, slack", rest)]:
            print("  %-42s %9.1f MiB %5.1f%%" % (name, v, 100 * v / b["file"]))
        geom = p["way_geom"] + p["rel_geom"]
        print("  inline geometry %.1f MiB = %.3f x the PBF; without it the file is %.3f x; relation geometry is %.1f%% of the file" % (
            geom, geom / b["pbf"], (b["file"] - geom) / b["pbf"], 100 * p["rel_geom"] / b["file"]))
        print("  relation vertices are %.1f%% of way node refs; node ID map %.3f bytes per node in %d pages" % (
            100 * b["rverts"] / b["refs"], b["idmap"]["node"]["mib"] * MIB / b["nodes"], b["idmap"]["node"]["pages"]))
        t = timed(b["text"], "mosaic build") or b["time"]
        print("  build: %s; temporary: %.1f MiB coordinates mapped, %.1f MiB node IDs, %.1f MiB spill (%.2f x the file)" % (
            fmt_t(t), b["coords"], b["ids"], b["spill"], b["spill"] / b["file"]))
        print("  build per MiB of PBF: %.4f s wall, %.4f CPU-s; peak memory %.2f x the PBF" % (
            t["wall"] / b["pbf"], t["cpu"] / b["pbf"], t["mib"] / b["pbf"]))
        print("  phases: " + "; ".join("%s %s s, %s CPU-s" % ph for ph in b["phases"]))
        for label in ("osmium add-locations-to-ways", "mosaic check", "mosaic scan all", "mosaic scan geometry",
                      "osmpbf scan", "osmium fileinfo", "mosaic export", "osmium extract"):
            if timed(b["text"], label):
                print("  %s: %s" % (label, fmt_t(timed(b["text"], label))))
        if b["scan"]:
            fastest = min((x for x in (b["osmium_read"], b["osmpbf_read"]) if x), key=lambda x: x["cpu"], default=None)
            print("  scan per MiB of file: %.5f CPU-s; reader's own memory %s MiB" % (b["scan"]["cpu"] / b["file"], b["scan_own"]))
            if fastest:
                quick = min((x for x in (b["osmium_read"], b["osmpbf_read"]) if x), key=lambda x: x["wall"])
                print("  scan against the faster PBF reader: %.2f of the wall time, %.2f of the CPU; PBF reader per MiB of PBF: %.5f CPU-s" % (
                    b["scan"]["wall"] / quick["wall"], b["scan"]["cpu"] / fastest["cpu"], fastest["cpu"] / b["pbf"]))

    text = load(root, "uswrite.log")
    if text and "United States" in builds:
        b = builds["United States"]
        mine = timed(b["text"], "mosaic build")
        for label, t in (("--keep-untagged-nodes", timed(b["text"], "osmium add-locations-to-ways")),
                         ("default", timed(text, "osmium add-locations-to-ways, default"))):
            if t:
                print("United States, osmium add-locations-to-ways %s: %s" % (label, fmt_t(t)))
                print("  mosaic build against it: %.2f of the wall time, %.2f of the CPU, %.2f of the memory" % (
                    mine["wall"] / t["wall"], mine["cpu"] / t["cpu"], mine["mib"] / t["mib"]))
        m = re.search(r" (\d{6,}) \w+ +\d+ +[\d:]+ \S*locations-default", text)
        if m:
            print("  output of the default command: %s bytes, %.3f x the PBF" % (m[1], int(m[1]) / MIB / b["pbf"]))

    text = load(root, "bench.log")
    if text:
        print("\n== benchmark rounds, California")
        med = medians(rounds(text, "== read", "== write"))
        show_rounds("read", med)
        for other in ("osmium-fileinfo", "osmpbf"):
            ratios(med, "mosaic-all", other)
        med = medians(rounds(text, "== write"))
        show_rounds("write", med)
        for other in ("osmium-altw-all-nodes", "osmium-altw"):
            ratios(med, "mosaic-build", other)
        for m in re.finditer(r" (\d{6,}) \w+ +\d+ +[\d:]+ \S*/([\w.-]+)$", text, re.M):
            print("  %s: %s bytes" % (m[2], m[1]))
    for name in ("pinned.log", "uspinned.log"):
        text = load(root, name)
        if text:
            print("\n== the conversion on the fast cores only (%s)" % text.splitlines()[0])
            med = medians(rounds(text, None))
            show_rounds("write", med)
            for other in ("osmium-altw-all-nodes", "osmium-altw"):
                ratios(med, "mosaic-build", other)

    text = load(root, "uslowmem.log")
    if text:
        print("\n== the United States build under a memory limit")
        m = re.search(r"^mosaic build within (\d+) GiB: ([\d.]+) s wall, ([\d.]+)\+([\d.]+) s cpu, (\d+) KiB RSS", text, re.M)
        if m:
            print("  limit %s GiB: %.2f s wall, %.1f CPU-s (%.1f user, %.1f system), %.0f MiB" % (
                m[1], float(m[2]), float(m[3]) + float(m[4]), float(m[3]), float(m[4]), int(m[5]) / 1024))
        for name, wall, cpu in re.findall(r"^  ([A-Za-z ]+): ([\d.]+) s wall, ([\d.]+) s cpu", text, re.M)[:7]:
            print("  %s: %s s wall, %s CPU-s" % (name, wall, cpu))
        m = re.search(r"^file: (\d+) bytes", text, re.M)
        if m:
            print("  file: %s bytes" % m[1])
        m = re.search(r"^exit status (\d+)", text, re.M)
        if m:
            print("  exit status %s" % m[1])

    for name, title in (("extracts.log", "California"), ("us.log", "United States"), ("usdiffs.log", "United States after the diffs")):
        text = load(root, name)
        if text and extracts(text):
            show_extracts("\n== extracts, %s" % title, extracts(text))

    text = load(root, "week.log")
    if text:
        print("\n== the week on California")
        runs = re.findall(
            r"^applied (\d+) diffs: \[(\d+), (\d+), (\d+)\] elements; ([\d.]+) s wall \(([\d.]+) s of it cutting "
            r"diffs to the region\), ([\d.]+) s cpu, peak RSS (\d+) MiB; file ([\d.]+) MiB, free ([\d.]+) MiB in (\d+) extents",
            text, re.M)
        n = sum(int(r[0]) for r in runs)
        wall = sum(float(r[4]) for r in runs)
        cut = sum(float(r[5]) for r in runs)
        print("  %d diffs in %d processes: %.1f s wall, %.1f s of it cutting the diffs to the region, %.1f s applying; %.1f CPU-s; peak RSS at most %d MiB" % (
            n, len(runs), wall, cut, wall - cut, sum(float(r[6]) for r in runs), max(int(r[7]) for r in runs)))
        print("  element versions applied: %d" % sum(int(r[1]) + int(r[2]) + int(r[3]) for r in runs))
        sizes = dict((m[2], int(m[1])) for m in re.finditer(r"^(\d+) \S*/([\w.-]+)$", text, re.M))
        pbf0 = builds["California"]["pbf"] * MIB if "California" in builds else None
        for k, v in sizes.items():
            print("  %s: %d bytes" % (k, v))
        if "week.mosaic" in sizes and "reference.osm.pbf" in sizes:
            print("  after the week: %.4f x the PBF of that day" % (sizes["week.mosaic"] / sizes["reference.osm.pbf"]))
            if pbf0:
                print("  after the week: %.4f x the source PBF" % (sizes["week.mosaic"] / pbf0))
        if "fresh.mosaic" in sizes and "week.mosaic" in sizes:
            print("  against a fresh build of the same data: %+d bytes, %+.2f%%" % (
                sizes["week.mosaic"] - sizes["fresh.mosaic"], 100.0 * sizes["week.mosaic"] / sizes["fresh.mosaic"] - 100))
        t = timed(text, "osmium apply-changes")
        print("  osmium apply-changes: %s" % fmt_t(t))

    sims = {}
    for name in ("sims.log", "planet.log"):
        text = load(root, name)
        if not text:
            continue
        chunks = re.split(r"^== (\S+)$", text, flags=re.M) if name == "sims.log" else ["", "planet", text]
        for path, body in zip(chunks[1::2], chunks[2::2]):
            key = "California" if "california" in path else "United States" if "us-" in path else "planet"
            found = [
                re.search(r"^ways: (\d+) with (\d+) node refs", body, re.M),
                re.search(r"^relations: (\d+) with (\d+) node, (\d+) way and (\d+) relation members", body, re.M),
                re.search(r"^relation vertices: (\d+)", body, re.M),
                re.search(r"^nodes: (\d+)", body, re.M),
                re.search(r"^node ID map: (\d+) pages, (\d+) runs, ([\d.]+) MiB, ([\d.]+) bytes per node, mean page (\d+) bytes", body, re.M),
            ]
            if not all(found):
                continue  # a stage that has not finished
            w, r, v, n, m = found
            sims[key] = dict(
                ways=int(w[1]), refs=int(w[2]), rels=int(r[1]), members=int(r[2]) + int(r[3]) + int(r[4]),
                rverts=int(v[1]), nodes=int(n[1]), pages=int(m[1]), runs=int(m[2]), idmap=float(m[3]), page=int(m[5]))
    if sims:
        print("\n== counted on the PBF, and the simulated node ID map")
        for key, s in sims.items():
            print("  %-14s %d nodes, %d ways, %d way node refs, %d relations, %d members, %d relation vertices (%.1f%% of refs)" % (
                key, s["nodes"], s["ways"], s["refs"], s["rels"], s["members"], s["rverts"], 100 * s["rverts"] / s["refs"]))
            built = builds.get(key)
            print("  %-14s simulated node ID map: %d runs, %.1f MiB, %.3f bytes per node, mean page %d bytes%s" % (
                "", s["runs"], s["idmap"], s["idmap"] * MIB / s["nodes"], s["page"],
                "; built: %d runs, %.1f MiB (simulation %+.1f%%)" % (
                    built["idmap"]["node"]["runs"], built["idmap"]["node"]["mib"],
                    100 * s["idmap"] / built["idmap"]["node"]["mib"] - 100) if built else ""))

    inputs = load(root, "inputs.log")
    planet_pbf = None
    if inputs:
        sizes = [int(m[1]) for m in re.finditer(r"^-\S+ +\d+ \S+ \S+ +(\d+) ", inputs, re.M)]
        if len(sizes) == 3:
            planet_pbf = sizes[2] / MIB
            print("\n== inputs: %s bytes" % ", ".join(str(s) for s in sizes))

    if len(builds) >= 2:
        print("\n== projection: file = k x PBF + way coordinates + relation geometry + node ID map + other indexes")
        coef = {key: coefficients(b) for key, b in builds.items()}
        for key, c in coef.items():
            print("  %-14s k %.4f; %.3f bytes per way node ref; %.3f bytes per relation vertex; %.3f index bytes per way" % (
                key, c["k"], c["way"], c["rel"], c["index"]))
        print("  each file from the coefficients of the others (its own node ID map):")
        for key, b in builds.items():
            others = [c for k2, c in coef.items() if k2 != key]
            got = [predict(c, b["pbf"], b["refs"], b["rverts"], b["ways"], b["idmap"]["node"]["mib"]) for c in others]
            print("    %-14s measured %.1f MiB; predicted %s" % (
                key, b["file"], ", ".join("%.1f MiB (%+.1f%%)" % (g, 100 * g / b["file"] - 100) for g in got)))
        if "planet" in sims and planet_pbf:
            s = sims["planet"]
            lo = {k: min(c[k] for c in coef.values()) for k in ("k", "way", "rel", "index")}
            hi = {k: max(c[k] for c in coef.values()) for k in ("k", "way", "rel", "index")}
            print("  planet: PBF %.1f MiB, simulated node ID map %.1f MiB" % (planet_pbf, s["idmap"]))
            for label, c in list(coef.items()) + [("lowest of each", lo), ("highest of each", hi)]:
                total = predict(c, planet_pbf, s["refs"], s["rverts"], s["ways"], s["idmap"])
                geom = (c["way"] * s["refs"] + c["rel"] * s["rverts"]) / MIB
                print("    with the coefficients of %-16s %9.0f MiB = %.1f GiB = %.3f x the PBF; other %.0f, way coordinates %.0f, relation geometry %.0f, indexes %.0f MiB; geometry %.3f x the PBF" % (
                    label + ":", total, total / 1024, total / planet_pbf, c["k"] * planet_pbf,
                    c["way"] * s["refs"] / MIB, c["rel"] * s["rverts"] / MIB, c["index"] * s["ways"] / MIB + s["idmap"], geom / planet_pbf))
            total = predict(hi, planet_pbf, s["refs"], s["rverts"], s["ways"], s["idmap"])
            print("    room to twice the PBF above the highest: %.0f MiB, %.1f%% of it" % (2 * planet_pbf - total, 100 * (2 * planet_pbf / total - 1)))
            us = builds.get("United States")
            if us:
                for name, b in builds.items():
                    t = timed(b["text"], "mosaic build")
                    print("    build at the rate of %-14s %.0f s wall, %.0f CPU-s; scratch %.0f GiB; node coordinates %.1f GiB" % (
                        name + ":", t["wall"] / b["pbf"] * planet_pbf, t["cpu"] / b["pbf"] * planet_pbf,
                        b["spill"] / b["file"] * predict(coef[name], planet_pbf, s["refs"], s["rverts"], s["ways"], s["idmap"]) / 1024,
                        s["nodes"] * 8 / 2**30))
                    if b["scan"]:
                        size = predict(coef[name], planet_pbf, s["refs"], s["rverts"], s["ways"], s["idmap"])
                        print("    scan at the rate of %-15s %.0f CPU-s, %.0f s on the threads of this run" % (
                            name + ":", b["scan"]["cpu"] / b["file"] * size, b["scan"]["wall"] / b["file"] * size))

    text = load(root, "planetread.log")
    if text:
        print("\n== PBF readers on the planet")
        for label in ("osmium fileinfo", "osmpbf scan"):
            t = timed(text, label)
            print("  %s: %s%s" % (label, fmt_t(t), "; %.5f CPU-s per MiB of PBF" % (t["cpu"] / planet_pbf) if t and planet_pbf else ""))

    text = load(root, "diffs.log")
    if text:
        print("\n== planet diffs")
        for kind, line in re.findall(r"^== (\w+)\n(.*)$", text, re.M):
            print("  %s: %s" % (kind, line))
            m = re.match(r"(\d+) diffs, (\d+) element versions", line)
            if m:
                per = {"hour": 60, "minute": 1}.get(kind)
                if per:
                    print("    %.0f element versions per minute" % (int(m[2]) / int(m[1]) / per))

    text = load(root, "run.log")
    if text:
        print("\n== stages")
        times = re.findall(r"^(\w+): (start|done) (\d\d):(\d\d):(\d\d)", text, re.M)
        start = {}
        total = 0
        for name, what, h, m_, s_ in times:
            t = int(h) * 3600 + int(m_) * 60 + int(s_)
            if what == "start":
                start[name] = t
            elif name in start:
                d = (t - start[name]) % 86400
                total += d
                print("  %-11s %5d s" % (name, d))
        print("  together %d s = %.1f hours" % (total, total / 3600))
    text = load(root, "disk.tsv")
    if text:
        rows = [line.split("\t") for line in text.splitlines()]
        rows = [r for r in rows if len(r) >= 2 and r[1].isdigit()]
        when, peak = max(((r[0], int(r[1])) for r in rows), key=lambda x: x[1])
        print("  most bytes in the scratch directory: %.1f GiB = %.1f GB, at %s" % (peak / 2**30, peak / 1e9, when))
        # Samples with a third column also give the used bytes of the
        # filesystem, which count temporary files that have no name.
        fs = [(r[0], int(r[1]), int(r[2])) for r in rows if len(r) >= 3 and r[2].isdigit()]
        if fs:
            base = min(u - d for _, d, u in fs)
            when, total = max(((t, u - base) for t, d, u in fs), key=lambda x: x[1])
            print("  from %s the filesystem was sampled too: most in use %.1f GiB = %.1f GB, at %s," % (
                fs[0][0], total / 2**30, total / 1e9, when))
            print("    files that the directory does not list held %.1f GB at most" % (
                max(u - base - d for _, d, u in fs) / 1e9))


if __name__ == "__main__":
    main()
