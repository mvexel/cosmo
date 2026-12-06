#!/usr/bin/env python3
"""Check every Cosmo example in this skill against a real cosmo binary.

Two kinds of examples are checked, in SKILL.md and references/*.md:

1. Fenced ```yaml blocks. Each must be a complete Cosmo config and pass
   `cosmo validate`. With --pbf, each is also run through `cosmo convert`
   and the number of features per table is printed.
2. Lines of the form `<overpass>  =>  filter: '<expr>'` inside fenced ```text
   blocks (the translation table). The filter is wrapped in a minimal config
   and validated.

Usage:
    validate_examples.py --cosmo path/to/cosmo [--pbf extract.osm.pbf]

Exits non-zero if any example fails validation. Zero-feature results are
reported but are not failures (a small extract may simply lack the tags).
"""
import argparse
import pathlib
import re
import subprocess
import sys
import tempfile

SKILL_DIR = pathlib.Path(__file__).resolve().parent.parent
FENCE = re.compile(r"^```(\w*)\s*$")
FILTER_ROW = re.compile(r"=>\s+filter:\s+'(.*)'\s*$")


def blocks(path):
    """Yield (language, first_line_number, text) for each fenced block."""
    lang, start, buf = None, 0, []
    for number, line in enumerate(path.read_text().splitlines(), 1):
        match = FENCE.match(line)
        if match and lang is None:
            lang, start, buf = match.group(1) or "plain", number + 1, []
        elif match:
            yield lang, start, "\n".join(buf) + "\n"
            lang = None
        elif lang is not None:
            buf.append(line)


def validate(cosmo, config_path):
    result = subprocess.run([cosmo, "validate", str(config_path)], capture_output=True, text=True)
    lines = (result.stdout + result.stderr).strip().splitlines()
    return result.returncode == 0, (lines[-1] if lines else "")


def count_features(cosmo, pbf, config_path, out_dir):
    """Run a conversion to GeoJSONL (one line per feature) and count lines per table."""
    multi = "\ntables:" in "\n" + config_path.read_text()
    out = out_dir / ("out" if multi else "out.geojsonl")
    cmd = [cosmo, "convert", "-i", str(pbf), "-f", str(config_path), "-o", str(out), "--format", "geojsonl"]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        return "convert FAILED: " + result.stderr.strip().splitlines()[-1]
    files = sorted(out.glob("*.geojsonl")) if multi else [out]
    return ", ".join(f"{f.stem if multi else 'features'}={sum(1 for _ in f.open())}" for f in files)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cosmo", required=True, help="path to the cosmo executable")
    parser.add_argument("--pbf", help="optional .osm.pbf to run each YAML example against")
    args = parser.parse_args()

    docs = [SKILL_DIR / "SKILL.md", *sorted((SKILL_DIR / "references").glob("*.md"))]
    failures = checked = 0
    with tempfile.TemporaryDirectory() as tmp:
        tmp = pathlib.Path(tmp)
        for doc in docs:
            for lang, line, text in blocks(doc):
                where = f"{doc.relative_to(SKILL_DIR)}:{line}"
                if lang == "yaml":
                    config = tmp / f"example_{checked}.yaml"
                    config.write_text(text)
                    ok, message = validate(args.cosmo, config)
                    extra = ""
                    if ok and args.pbf:
                        run_dir = tmp / f"run_{checked}"
                        run_dir.mkdir()
                        extra = "  " + count_features(args.cosmo, args.pbf, config, run_dir)
                    print(f"{'ok  ' if ok else 'FAIL'} {where}{extra}{'' if ok else '  ' + message}")
                    checked += 1
                    failures += not ok
                elif lang == "text":
                    for offset, row in enumerate(text.splitlines()):
                        match = FILTER_ROW.search(row)
                        if not match:
                            continue
                        config = tmp / f"filter_{checked}.yaml"
                        escaped = match.group(1).replace("'", "''")
                        config.write_text(f"table:\n  name: t\n  filter: '{escaped}'\n  columns: []\n")
                        ok, message = validate(args.cosmo, config)
                        if not ok:
                            print(f"FAIL {doc.relative_to(SKILL_DIR)}:{line + offset}  {match.group(1)}  {message}")
                        checked += 1
                        failures += not ok
    print(f"{checked} examples checked, {failures} failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
