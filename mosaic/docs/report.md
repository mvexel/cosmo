# Mosaic: what was measured

Mosaic is a prototype of an OpenStreetMap file format that is stored by
place, carries the geometry of ways and relations inline and is updated in
place from replication diffs. [format.md](format.md) describes it. This
report says how it did against seven criteria: on California, on the United
States, on a part of Europe and, for the quantities that do not grow in
step with the data, on the planet file.

## Summary

Criteria 1 to 5 pass on every file that was built, and so do two of the
three speed criteria. The third, the conversion from PBF, fails as it is
written: against osmium's default command the build takes more
CPU-seconds, and on the United States on equal cores more wall time. It
passes against the osmium command that writes the same elements.

No planet file was built: the prototype's builder needs about 115 GiB of
memory and x1 has 30. Criterion 7 is met by projection from three files
and by what could be measured on the planet PBF itself; the table says
which is which.

| | Criterion | Verdict | Measurement |
|-|-----------|---------|-------------|
| 1 | Lossless | Pass | California written back to a PBF: `osmium diff` finds no difference from the source in 168,320,229 nodes, 17,341,595 ways and 194,901 relations. The United States (1.78 billion elements) and a Europe sample (0.74 billion) are identical to their PBF by a digest over every field of every element. |
| 2 | Inline geometry | Pass | California: all 191,141,572 way vertices and 20,003,372 relation member vertices equal the node records, and all 215,849 rings of multipolygons and boundaries close from the relation's own record. United States: way geometry identical to osmium's for 163,679,025 ways; 2,946,503 rings, all closed. Relations in relations keep refs only. |
| 3 | Spatial index | Pass | City, county and state-sized boxes hold the same elements as `osmium extract`. The city box reads 39.1 MiB of a 2.1 GiB file and 40.6 MiB of a 20.7 GiB file. |
| 4 | Updates in place | Pass | Seven days of planet diffs applied to California as 1,576 commits: identical element by element to `osmium apply-changes`, and all inline geometry matches the node records. Killed in each of the 31 writes of a commit, the file held the old or the new state every time. |
| 5 | Size | Pass | 1.551 times the PBF for California, 1.619 for the United States, 1.507 for the Europe sample, every index included; 1.561 for California after the week of updates, without compaction. |
| 6 | Full decode at least as fast as the faster PBF reader | Pass | California: 1.41 s and 10.8 CPU-s against osmium's 4.10 s and 27.0 CPU-s. United States: 14.1 s and 108 CPU-s against 52.9 s and 347 CPU-s. The reader's own memory is 44 and 289 MiB; the mapped file comes on top. |
| 6 | PBF to Mosaic no slower than `osmium add-locations-to-ways` | **Fail** against the default command, pass against `--keep-untagged-nodes` | Against the default command, which drops 97% of the nodes: 4 to 60% more CPU-seconds; wall time 0.78 and 0.96 of osmium's on 8 threads, 1.00 and 1.21 when both are held to four equal cores; memory 0.71 to 0.80. Against the command that keeps every node: 0.65 to 0.90 of the wall time, 0.71 to 0.80 of the memory, and 0.77 to 0.93 of the CPU on equal cores. |
| 6 | A planet-minute of changes applies in well under 60 s | Pass on the files built | A commit of 22,180 element versions, six average planet-minutes' worth, takes 0.43 s on the 20.7 GiB United States file (0.91 s at most). For a planet file: 1 to 2 s, projected. |
| 7 | Extrapolation | Reported | Planet file: 144 to 150 GiB, 1.60 to 1.68 times the PBF, projected from three files that predict one another within 1.4%. Measured on the planet PBF: the node ID map (5.4 GiB by simulation), the geometry that relations would carry, the size of a minute's changes and the PBF decode time. Projected: decode, build and update. |

What costs what, and what would have to give, is in section 6 for the
conversion and in section 8 for everything else that does not hold.

## Setup

**Machine.** One laptop-class machine, called x1 below, for everything:
Intel Core Ultra 7 258V, 8 cores without hyperthreading, 4 of them fast and
4 slow, 30 GiB of memory, NVMe storage with ext4, Linux 6.17. Rust 1.99.0.
osmium 1.19.1 with libosmium 2.23.1. Every tool ran with its default of 8
threads unless a table says otherwise.

Two properties of this machine shape the timings, and neither is a
property of the tools:

- Its speed depends on what it did just before. Timings that are compared
  were taken in rounds, each round in a new random order with a pause
  before each run (`scripts/bench.sh`).
- Its cores differ in speed and share a power limit, so a program that
  keeps more cores busy is charged more CPU-seconds for the same work. CPU
  time is compared between tools at the same number of busy cores where
  that matters (section 6), and between input sizes only together with the
  same ratio for the other tools.

**Data.**

| Input | Bytes | Nodes | Ways | Relations |
|-------|------:|------:|-----:|----------:|
| `planet-261130.osm.pbf`, replication timestamp 2026-11-30 00:59:59 UTC | 96,205,223,744 | 11,028,404,992 | 1,237,889,029 | 15,377,535 |
| `us-261130.osm.pbf`, cut from it with osmium | 13,721,473,170 | 1,615,898,327 | 163,679,025 | 1,638,025 |
| `california-261130.osm.pbf`, cut from it with osmium | 1,474,395,022 | 168,320,229 | 17,341,595 | 194,901 |
| Europe sample: the box 5.8,47.2 to 15.1,55.1 (Germany and its surroundings), cut from the planet by the `sample` stage | 8,262,397,633 | 644,153,740 | 96,325,839 | 1,363,822 |

All four carry full metadata (version, timestamp, changeset, uid, user).

**Diffs.** Planet replication diffs: the 145 hourly diffs 124602 to 124746
and then the 1,431 minutely diffs 7402770 to 7404200. Their changes are
dated 2026-11-29 23:59:22 to 2026-12-07 01:04:03 UTC. The first hourly diff
holds only changes that the planet file already has, and the first twelve
minutely diffs repeat the end of the last hourly diff; applying a change
twice changes nothing. What they add to the planet file is seven days and
four minutes of changes.

A regional file takes regional diffs. `mosaic regional-apply` cuts each
planet diff down to the region and applies it, and writes the regional diff
it applied. `osmium apply-changes` was then given those same regional diffs,
so both sides saw the same input.

**Code and logs.** Every measurement was made with the binary of commit
`10e5696`, by `scripts/evidence.sh`, which executes the measurements in
stages. (The work was done on the branch `feat/mosaic-format` of the cosmo
repository, where that commit is `9aeaed8`, and moved to a repository of
its own afterwards.) Its logs are in [evidence/](evidence/),
one file per stage. Numbers that are computed from the logs (medians of
rounds, ratios, the projection of section 7) are printed by
`scripts/report-numbers.py` and `scripts/apply-summary.py`; their output is
in [evidence/numbers.txt](evidence/numbers.txt) and
[evidence/apply-summary.txt](evidence/apply-summary.txt).

Sizes are in MiB and GiB (2^20 and 2^30 bytes) unless bytes are written
out.

## 1. Lossless

California was converted, written back to a PBF and compared with the
source.

| Check | Result |
|-------|--------|
| California: `mosaic build`, `mosaic export`, then `osmium diff` of the source and the export | identical |
| California: `mosaic check`, a digest over every field of every element, file against source PBF | identical |
| California: the same two checks after the week of diffs, against the result of `osmium apply-changes` | identical |
| United States: `mosaic check` after the build, and after 24 hourly diffs against `osmium apply-changes` | identical both times: 1,615,898,327 nodes, 163,679,025 ways, 1,638,025 relations after the build |
| Europe sample: `mosaic check` after the build | identical: 644,153,740 nodes, 96,325,839 ways, 1,363,822 relations |

California has 168,320,229 nodes, of them 4,818,420 tagged, 17,341,595 ways
and 194,901 relations. The digest covers ID, version, timestamp, changeset,
uid, user, tags, coordinates, node refs and members with their roles and
order. One side of it is the PBF as the `osmpbf` crate reads it, the other
the Mosaic file as its own decoder reads it. `osmium diff` on the exported
PBF is the independent check that the criterion asks for.

Coordinates are stored as the PBF's own 1e-7 degree integers. Element
order is not kept in the file, which is ordered by place; the export sorts
by type and ID, the order of the source.

**Verdict: pass.**

## 2. Inline geometry

A way's block holds the coordinates of its nodes next to their IDs. A
relation's block holds the coordinates of every member way and member node,
and for `type=multipolygon` and `type=boundary` a recipe that says which
members, in which order and direction, close each ring. A member that is
itself a relation is an ID only.

| Check on California | Result |
|---------------------|--------|
| `mosaic verify`: every way vertex against the node record of that ID | 191,141,572 vertices, none different, none without a node |
| `mosaic verify`: every relation member vertex against the way or node record | 20,003,372 vertices, none different |
| `mosaic check` against the output of `osmium add-locations-to-ways` | way geometry identical, all 17,341,595 ways |
| `mosaic rings`: build every ring from the relation's own record | 77,462 relations, 215,849 rings (113,037 inner), 10,188,516 vertices, every ring closed |
| The same four after the week of diffs | consistent; identical; 215,953 rings, every ring closed |

| Check on the United States | Result |
|----------------------------|--------|
| `mosaic check` against the output of `osmium add-locations-to-ways` | way geometry identical, all 163,679,025 ways |
| `mosaic rings` | 900,417 relations, 2,946,503 rings (1,683,166 inner), 214,618,916 vertices, every ring closed |
| The same two after 24 hourly diffs | identical, all 163,710,500 ways; 2,947,417 rings, every ring closed |

On the Europe sample `mosaic rings` closes all 1,528,945 rings (929,807
inner, 106,640,890 vertices) of 536,941 relations.

`mosaic verify` holds every node coordinate in memory, 13.5 GiB for
California, and was not run on the larger files. There the coordinates of
ways were checked against osmium's and those of multipolygons by closing
every ring; the member coordinates of other relations were checked on
California only.

`mosaic rings` inflates only the member and geometry frames of each block,
0.12 s for California, and looks up nothing else. 77,352 of the 77,462
relations use every member way in a ring. The other 110 are cut by the
extract's border or are broken in OpenStreetMap: relation 1210879, for one,
lists three two-node ways over the same segment. Their complete rings are
stored and the relation is marked incomplete.

89,633 relation members refer to elements that the California extract does
not contain. They keep their reference and have no geometry; a planet file
has none of these.

What the rings are: member ways joined where their end points have the same
coordinates, at least four vertices, first equal to last. Nesting of inner
rings in outer ones and the validity of the polygon are left to the reader,
as they are with any OSM data.

**Verdict: pass.** Multipolygon geometry is complete in every file that
was built; nothing was dropped for size.

## 3. Spatial index

`mosaic extract --bbox` follows the rule of `osmium extract -s
complete_ways`: every node in the box, every way with a node in the box
together with all its nodes, every relation with such a member. Each
output was compared with osmium's on the same data.

California, a 2,180.7 MiB file:

| Box | Output PBF | Read | Share of the file | Elements | `osmium diff` |
|-----|-----------:|-----:|------------------:|---------:|---------------|
| City, San Francisco | 21.2 MiB | 39.1 MiB | 1.80% | 2,494,180 | identical |
| County, Los Angeles | 374.4 MiB | 559.0 MiB | 25.64% | 52,660,619 | identical |
| State-sized: California north of 37° | 576.0 MiB | 892.9 MiB | 40.95% | 73,841,174 | identical |

The same boxes cut from the United States file of 21,191.9 MiB:

| Box | Output PBF | Read | Share of the file | Elements | `osmium diff` |
|-----|-----------:|-----:|------------------:|---------:|---------------|
| City | 21.2 MiB | 40.6 MiB | 0.19% | 2,494,180 | identical |
| County | 374.4 MiB | 561.5 MiB | 2.65% | 52,660,619 | identical |
| State-sized | 612.3 MiB | 963.7 MiB | 4.55% | 79,860,100 | identical |

The file is ten times larger and the extracts read the same bytes: 40.6
against 39.1 MiB for the city, 561.5 against 559.0 MiB for the county. The
third box reaches into Nevada and Oregon here, so its output is larger.
After 24 hourly diffs had been applied to the United States file, the three
extracts were again identical to osmium's from the updated PBF.

The bytes read are 1.5 to 1.9 times the output PBF, in either file. A
Mosaic file as a whole is 1.55 to 1.62 times its PBF, so an extract reads
little more than the data it writes, and what it reads does not grow with
the file. Reading is by block: the blocks of the tiles over the box, and of
the tiles above them that can hold a way or relation reaching into it.
Relation frames are inflated only where a relation's bounding box meets
the query.

The third box is the size of a state: its output is larger than 48 of the
51 extracts of the states and the District of Columbia cut from the same
planet file, whose median is 179 MiB.

Time and memory of the extracts, which the criterion does not ask for:

| Box | File | mosaic: wall, CPU, peak memory | osmium on the PBF: wall, CPU, peak memory |
|-----|------|--------------------------------|-------------------------------------------|
| City | California | 0.91 s, 2.4 s, 388 MiB | 8.9 s, 52.8 s, 3,749 MiB |
| County | California | 15.7 s, 40.8 s, 2,916 MiB | 13.8 s, 79.1 s, 3,846 MiB |
| State-sized | California | 18.1 s, 53.4 s, 3,880 MiB | 17.0 s, 101.3 s, 3,874 MiB |
| City | United States | 1.22 s, 2.7 s, 559 MiB | 97.2 s, 635 s, 3,754 MiB |
| County | United States | 16.4 s, 42.8 s, 3,199 MiB | 97.0 s, 632 s, 3,833 MiB |
| State-sized | United States | 19.6 s, 59.7 s, 4,217 MiB | 100.8 s, 659 s, 3,888 MiB |

osmium reads the whole PBF for every extract, so its time grows with the
file; mosaic's does not. For the two large boxes mosaic's time is the
writing of the output: 14.4 of the 15.7 seconds of the county extract go
to sorting the elements by ID and encoding the PBF, on fewer threads than
osmium uses for the same job. Selecting the blocks takes 1.3 s.

**Verdict: pass.**

## 4. Updates in place

### A week of diffs

The 145 hourly and 1,431 minutely diffs were applied to the California file
one commit each: 1,576 commits, 638 of which changed something in
California. Hourly diffs ran 24 to a process and minutely diffs 360 to a
process, so the file was closed and reopened eleven times.

| Check after the last commit | Result |
|-----------------------------|--------|
| `mosaic check` against `osmium apply-changes` on the source PBF with the same diffs | identical: 168,449,652 nodes, 17,356,829 ways, 195,051 relations |
| `mosaic export`, then `osmium diff` against that reference | identical |
| `mosaic verify`: inline geometry against node records, rings, ID maps, tables, block placement, space | consistent; 191,253,085 way vertices and 20,016,683 member vertices, none different, none without a node |
| Way geometry against `osmium add-locations-to-ways` on the reference | identical |

A commit writes new copies of the blocks it changes into free space, then
the tables, then one of two superblocks. Nothing that the previous state
uses is overwritten.

| Per commit, California | Hourly diffs | Minutely diffs |
|------------------------|-------------:|---------------:|
| Element versions, median / largest | 983 / 4,560 | 0 / 1,168 |
| Wall time, median / 95% / largest | 0.052 / 0.097 / 0.304 s | 0.001 / 0.017 / 0.112 s |
| Blocks rewritten, median / largest | 61 / 196 | 0 / 36 |
| Bytes written, median / largest | 3.1 / 6.7 MiB | 0.01 / 2.4 MiB |

The 0.304 s is the first commit after the build, with nothing of the file
in memory yet. All 1,576 commits together took 14.9 s and wrote 880 MiB, to
a file of 2,195 MiB. Reading the planet diffs took another 44 s and
cutting them down to California 55 s; a planet file needs the first and
not the second. osmium needed 23.9 s and 123 CPU-seconds to apply the same
diffs in one go and write a new PBF.

The first 24 hourly diffs were also applied to the United States file, one
commit each, 478,373 element versions in all. The result is identical to
`osmium apply-changes` by digest, every ring closes, the way geometry is
identical to osmium's and the three extracts of section 3 are identical.
Section 6 has the times.

### Crashes

`scripts/crash-test.sh` aborts `mosaic apply` half way through write number
k, for every k. After each abort the file must open, hold exactly the
elements of the state before the diff or of the state after it, pass
`verify`, take the diff again and end in the state after it.

The test file is San Francisco (31.1 MiB) and the diff is the hourly diff
with the most changes for it out of the 145. Applying it makes 31 writes.

| Aborted in | Left the old state | Left the new state | Consistent | Recovered |
|-----------:|-------------------:|-------------------:|-----------:|----------:|
| each of 31 writes, and once after the last | 30 | 2 | 32 | 32 |

This is a process crash. After power loss the result also depends on the
two `fsync` calls of a commit, before and after the superblock, doing what
they promise; the test does not cover that.

**Verdict: pass**, for a week of real diffs on California and for a
process crash at every write of a commit.

## 5. Size

| California | Bytes | Times the source PBF |
|------------|------:|---------------------:|
| Source PBF | 1,474,395,022 | |
| Mosaic file after the build | 2,286,622,848 | 1.551 |
| Mosaic file after the week of updates, no compaction | 2,302,117,259 | 1.561 |
| PBF after the week (`osmium apply-changes`) | 1,475,775,605 | |
| Mosaic file built afresh from the PBF after the week | 2,288,579,296 | 1.552 |

The file includes everything needed to read, extract and update it: the
directory, the three ID maps, the two reference tables and the free list.
After the week it is 13.5 MB larger than a fresh build of the same data
(0.59%), and 12.8 MiB of it is free space in 3,649 pieces waiting to be
reused. A week does not show where that settles.

The other files:

| File | PBF | Mosaic file | Times the PBF |
|------|----:|------------:|--------------:|
| United States | 13,085.8 MiB | 21,191.9 MiB | 1.619 |
| United States after 24 hourly diffs | | 21,232.8 MiB | 1.623 of the source PBF |
| Europe sample | 7,879.6 MiB | 11,876.3 MiB | 1.507 |

A day of diffs left the United States file 37.1 MiB of free space in 7,158
pieces.

Where the bytes are in the California file, after the build:

| Part | MiB | Share |
|------|----:|------:|
| Untagged nodes: ID and coordinates | 656.6 | 30.1% |
| Untagged nodes: metadata | 159.6 | 7.3% |
| Tagged nodes | 66.2 | 3.0% |
| Ways: IDs, node refs, tags, metadata | 372.5 | 17.1% |
| Ways: coordinates | 574.6 | 26.3% |
| Relations: members, tags, metadata | 10.3 | 0.5% |
| Relations: geometry, bounding boxes | 68.5 | 3.1% |
| Strings | 147.8 | 6.8% |
| ID maps | 112.2 | 5.1% |
| Directory, tables, block headers, allocation slack | 12.4 | 0.6% |

Inline geometry is 641 MiB, 0.46 times the PBF. Without it the file would
be 1.09 times the PBF. Relation geometry, the part that includes every
multipolygon, is 3% of the file: nothing had to be dropped.

The size depends on how much goes into a block, because a block is the unit
of compression, of reading and of rewriting:

| Block bound (weight) | Blocks | Mean block | Times the PBF |
|---------------------:|-------:|-----------:|--------------:|
| 32,768 | 213,274 | 10.2 KiB | 1.597 |
| 65,536 (default) | 124,106 | 17.0 KiB | 1.551 |
| 131,072 | 69,515 | 29.7 KiB | 1.511 |
| 262,144 | 38,562 | 52.5 KiB | 1.480 |

For scale: the PBF that `osmium add-locations-to-ways
--keep-untagged-nodes` writes from the same input, which adds the way
coordinates and nothing else, is 2,254,926,218 bytes, 1.529
times the source.

**Verdict: pass**, with a quarter of the budget to spare. Section 7 has
the planet.

## 6. Speed

California, 8 threads, five rounds in shuffled order with 30 s pauses
(`scripts/bench-read-write.sh`). The tables give the median of the five
rounds and, for wall time, the range. CPU is user plus system time. Memory
is the peak resident set size.

### Full decode

| Reader, California | Wall | CPU | Memory |
|--------------------|-----:|----:|-------:|
| `mosaic scan`: every field of every element | 1.41 s (1.41 to 1.43) | 10.8 s | 2,111 MiB, 44 MiB of it its own |
| `mosaic scan --what geometry` | 0.61 s (0.61 to 0.66) | 4.5 s | 2,107 MiB, 39 MiB of it its own |
| `osmium fileinfo -e` on the PBF | 4.10 s (4.06 to 4.10) | 27.0 s | 69 MiB |
| `osmpbf` 0.3.8 on the PBF, every field read | 4.59 s (3.58 to 4.75) | 28.3 s | 78 MiB |

All inputs were in the page cache. `mosaic scan` inflates every frame of
every block and decodes every column: IDs, coordinates, metadata, tags,
node refs, members and the inline geometry, which the PBF readers do not
have to decode because a PBF does not hold it. It takes 0.34 times the wall
time and 0.40 times the CPU of osmium, the faster of the two PBF readers,
and 0.39 times the wall time of the fastest single round of either.

Mosaic maps its file, so the pages it has read count as its memory; the PBF
readers call `read` and the same pages sit in the page cache uncounted. The
memory mosaic allocates itself peaks at 44 MiB.

One run each on the two larger files:

| Reader | United States | Europe sample |
|--------|---------------|---------------|
| `mosaic scan` | 14.1 s, 107.8 CPU-s, 289 MiB of its own | 10.3 s, 77.0 CPU-s, 210 MiB of its own |
| `mosaic scan --what geometry` | 7.7 s, 55.5 CPU-s | not run |
| `osmium fileinfo -e` on the PBF | 52.9 s, 347.0 CPU-s, 86 MiB | 27.6 s, 179.9 CPU-s, 130 MiB |
| `osmpbf` on the PBF | 53.6 s, 351.8 CPU-s, 114 MiB | not run |

Against the faster PBF reader mosaic takes 0.27 times the wall time and
0.31 times the CPU on the United States, 0.37 and 0.43 on the sample.

**Verdict: pass.**

### PBF to Mosaic

`osmium add-locations-to-ways` is two different jobs. Left to itself it
drops every node without tags, 97% of all nodes, because their coordinates
are now in the ways. With `--keep-untagged-nodes` it writes every element,
which is what a lossless format has to do. Both were measured.

| California, 8 threads | Wall | CPU | Memory | Output |
|-----------------------|-----:|----:|-------:|-------:|
| `mosaic build` | 22.7 s (21.6 to 23.3) | 132.5 s | 3,364 MiB | 2,180.7 MiB |
| `osmium add-locations-to-ways --keep-untagged-nodes` | 34.9 s (34.8 to 35.0) | 154.6 s | 4,194 MiB | 2,150.5 MiB |
| `osmium add-locations-to-ways` | 29.2 s (29.2 to 29.5) | 114.2 s | 4,198 MiB | 1,339.1 MiB |

Every command ends with its output synced to disk. osmium kept its node
locations in memory (`flex_mem`, its default).

Against the command that writes the same elements, the build takes 0.65
times the wall time, 0.86 times the CPU and 0.80 times the memory, and it
also sorts by place, builds relation geometry and writes the ID maps.

Against the default command, which writes 3% of the nodes, it takes 0.78
times the wall time and 0.80 times the memory, and 1.16 times the CPU: 18
CPU-seconds more. Keeping the untagged nodes costs osmium itself 40
CPU-seconds, the difference between its two commands.

| United States, 8 threads, one run each | Wall | CPU | Memory | Output |
|----------------------------------------|-----:|----:|-------:|-------:|
| `mosaic build` | 307.3 s | 1,887 s | 18,311 MiB | 21,191.9 MiB |
| `osmium add-locations-to-ways --keep-untagged-nodes` | 398.7 s | 1,688 s | 24,887 MiB | not recorded |
| `osmium add-locations-to-ways` | 320.7 s | 1,177 s | 24,957 MiB | 12,537.0 MiB |

On the United States osmium kept its node locations in a file
(`sparse_file_array`); in memory they do not fit. Its memory figure
includes that file as far as it was mapped, as the build's includes its
table of node coordinates.

The build takes 0.77 times the wall time of the command that writes the
same elements and 0.73 times its memory. Against the default command it is
level in wall time, 0.96 times, and uses 0.73 times the memory. One run
each: a second run of the first osmium command, on the file of a day
later in the `usdiffs` stage, took 401.1 s, so these runs repeat within a
percent or so.

In CPU-seconds the build is charged more than both osmium commands here,
1.12 and 1.60 times, while it keeps 6.1 cores busy where osmium keeps 4.2
and 3.7.

**The same on equal cores.** x1's cores differ in speed, and a program that
keeps all eight busy does part of its work on the slow ones and is charged
more CPU-seconds for it. The three commands differ in how many cores they
keep busy, so their CPU times above are not like for like. The table below
repeats the conversion with every command held to the four fast cores
(`taskset`), mosaic with four threads: California in three rounds, of
which it gives the median, and the United States once.

| Four fast cores: wall, CPU, memory | California | United States |
|------------------------------------|------------|---------------|
| `mosaic build` | 31.41 s, 108.6 CPU-s, 2,980 MiB | 395.8 s, 1,385 CPU-s, 18,140 MiB |
| `osmium add-locations-to-ways --keep-untagged-nodes` | 40.95 s, 141.2 CPU-s, 4,200 MiB | 440.9 s, 1,491 CPU-s, 24,875 MiB |
| `osmium add-locations-to-ways` | 31.45 s, 104.2 CPU-s, 4,214 MiB | 326.8 s, 1,051 CPU-s, 24,939 MiB |

On equal cores the build does the job of the command that writes the same
elements in 0.77 times its wall time and CPU on California, and in 0.90
times its wall time and 0.93 times its CPU on the United States, with 0.71
and 0.73 times the memory.

Against the default command it is level on California, with the same wall
time and 4% more CPU, and behind on the United States: 1.21 times the wall
time and 1.32 times the CPU, 69 seconds and 334 CPU-seconds more. Keeping
the untagged nodes costs osmium itself more than that on the United
States: 114 seconds and 440 CPU-seconds, the difference between its two
commands.

The build's cost grows faster with the input than osmium's. On equal cores
its CPU per MiB of PBF is 37% higher on the United States than on
California; osmium's is 8% and 13% higher. On 8 threads, where the phases
were timed, the growth is largest in the ways phase: 88% per MiB of PBF,
against 26 to 43% for the phases that read the nodes, write the blocks and
write the ID maps. The ways phase looks up the coordinates of every node
ref in a table that is 1.2 GiB for California and 12 GiB for the United
States. (The relations phase, 1% of the build, doubles: relations carry
17% as many vertices as ways on the United States and 10% on California.)

| `mosaic build` as a multiple of | Wall | CPU | Memory |
|---------------------------------|-----:|----:|-------:|
| `--keep-untagged-nodes`, California, 8 threads | 0.65 | 0.86 | 0.80 |
| the same on four fast cores | 0.77 | 0.77 | 0.71 |
| `--keep-untagged-nodes`, United States, 8 threads | 0.77 | 1.12 | 0.74 |
| the same on four fast cores | 0.90 | 0.93 | 0.73 |
| default command, California, 8 threads | 0.78 | 1.16 | 0.80 |
| the same on four fast cores | 1.00 | 1.04 | 0.71 |
| default command, United States, 8 threads | 0.96 | 1.60 | 0.73 |
| the same on four fast cores | 1.21 | 1.32 | 0.73 |

**Verdict: fails against osmium's default command, passes against the
command that does the same job.**

Read as the criterion is written, with osmium's command as it runs by
default, the build is not within it. It takes more CPU-seconds in all four
measurements, from 4% more (4 CPU-seconds, California on equal cores) to
60% more (710 CPU-seconds, the United States on 8 threads), and on the
United States on equal cores it also takes 21% longer, 69 seconds. Its wall
time on 8 threads and its memory are within the criterion at both sizes.

The default command does a smaller job: it writes 3% of the nodes and
leaves the file in the order of the input. Against the command that keeps
every node the build is ahead in wall time and memory in all four
measurements and in CPU in three. The fourth is the United States on 8
threads, where the build keeps 6.1 cores of this machine busy and osmium
4.2.

What would have to give to meet the default command:

- the untagged nodes, which criterion 1 requires. On equal cores they cost
  osmium itself 37 CPU-seconds on California and 440 on the United States,
  more than the 4 and 334 by which the build is behind;
- or the order by place, which criterion 3 requires. The build's last
  phase, which reads the scratch partitions back and writes them as
  blocks, is 57 of its 135 CPU-seconds on California and 701 of its 1,887
  on the United States, on 8 threads.

### Applying a diff

What a planet diff holds, counted over the diffs of the week (stage
`diffs`):

| Diffs | Element versions | Per diff: mean | median | 95% | largest |
|-------|-----------------:|---------------:|-------:|----:|--------:|
| 145 hourly | 39,114,866 | 269,758 | 186,542 | 811,354 | 1,163,220 |
| 1,431 minutely | 5,326,843 | 3,722 | 1,563 | 12,697 | 102,394 |

A planet-minute's worth of changes is 1,563 element versions at the median
and 3,722 on average; the hourly diffs give 4,496 per minute over six
days. One minutely diff in twenty holds more than 12,697 and the largest
of the day 102,394.

Commit times are measured inside `mosaic`, from parsing the diff to the
second `fsync`. Cutting the planet diff down to the region comes before
that and is not counted; a planet file would not need it.

| Commits | File | Element versions per commit: median, largest | Wall: median, largest | CPU: median, largest |
|---------|-----:|---------------------------------------------:|----------------------:|---------------------:|
| California, 145 hourly diffs | 2.1 GiB | 983, 4,560 | 0.052 s, 0.304 s | 0.081 s, 0.222 s |
| of these, the 19 with 2,500 to 6,000 versions | | | 0.071 s, 0.097 s | 0.121 s, 0.160 s |
| California, 1,431 minutely diffs | 2.1 GiB | 0, 1,168 | 0.001 s, 0.112 s | 0.000 s, 0.126 s |
| United States, 24 hourly diffs | 20.7 GiB | 22,180, 30,635 | 0.427 s, 0.914 s | 0.792 s, 1.123 s |

The 0.304 s is the first commit after the build, into a file that is not
in memory yet. The update processes peaked at 473 MiB of resident memory on
California and 912 MiB on the United States, mapped file pages
included.

The 19 California commits with 2,500 to 6,000 element versions, an average
to busy planet-minute, took 0.10 s at most. A United States hourly commit
holds 22,180 element versions at the median, six average planet-minutes'
worth, all of them in a seventh of the planet's data, and takes 0.43 s.

What grows with the file rather than with the diff:

| Per commit, median | California, hourly | United States, hourly |
|--------------------|-------------------:|----------------------:|
| Element versions | 983 | 22,180 |
| Blocks rewritten | 61 | 617 |
| Blocks searched for ways and relations that use a changed node or way | 1,048 (33 MiB) | 11,823 (431 MiB) |
| Time in the relation step: median, largest | 0.005 s, 0.187 s | 0.056 s, 0.617 s |
| Written: blocks | 1.4 MiB | 13.5 MiB |
| Written: directory, free list, reference tables | 1.7 MiB | 9.7 MiB |
| Written: ID map pages and page tables | 0.002 MiB | 0.66 MiB |
| Time in the commit step, two `fsync` calls | 0.028 s | 0.100 s |

**Verdict: pass** on files of 2.1 and 20.7 GiB, by two orders of magnitude.
For a planet file the figure in section 7 is a projection.

## 7. Extrapolation to the planet

No planet file was built: the build needs more memory than x1 has (see
"Write" below). This section says what was measured on the planet PBF
itself, what is projected from the three files that were built, and how
far each projection can be trusted.

### What was measured on which input

| Quantity | California | United States | Europe sample | Planet |
|----------|-----------:|--------------:|--------------:|-------:|
| PBF, bytes | 1,474,395,022 | 13,721,473,170 | 8,262,397,633 | 96,205,223,744 |
| Nodes | 168,320,229 | 1,615,898,327 | 644,153,740 | 11,028,404,992 |
| Ways | 17,341,595 | 163,679,025 | 96,325,839 | 1,237,889,029 |
| Way node refs | 191,141,572 | 1,878,579,661 | 863,181,071 | 13,147,938,442 |
| Relations | 194,901 | 1,638,025 | 1,363,822 | 15,377,535 |
| Relation members | 1,914,912 | 14,799,648 | 28,285,025 | 177,767,005 |
| Vertices that relations carry inline | 20,003,372 | 318,843,088 | 263,804,703 | 3,213,644,238 |
| the same, as a share of way node refs | 10.5% | 17.0% | 30.6% | 24.4% |
| Mosaic file, MiB | 2,180.7 | 21,191.9 | 11,876.3 | projected below |
| Mosaic file, times the PBF | 1.551 | 1.619 | 1.507 | projected below |
| Node ID map, MiB | 91.6 | 787.1 | 366.4 | 5,443.4 (simulated) |
| Node ID map, bytes per node | 0.571 | 0.511 | 0.596 | 0.518 (simulated) |

The planet column was measured by reading the planet PBF: `mosaic
sim-relations` counts the nodes of every way and adds up, for every
relation, the vertices of its member ways and nodes; `mosaic sim-idmap`
builds the node ID map that a planet file would have.

### The ID index

The ID map says for every element ID which block holds the element. It is
stored as pages of 65,536 IDs, and a page lists the runs of consecutive IDs
that live in the same block. Its size depends on how node IDs are scattered
over blocks, which is a property of the data and not a multiple of
anything, so it was measured: `sim-idmap` places every node of the input in
the block tree a build would make and builds the pages, without writing a
file.

| Input | Simulated | Built |
|-------|-----------|-------|
| California | 44,400,567 runs, 91.6 MiB | 44,327,566 runs, 91.6 MiB |
| United States | 403,979,296 runs, 791.4 MiB | 402,269,734 runs, 787.1 MiB |
| Planet | 2,710,035,128 runs, 5,443.4 MiB, 0.518 bytes per node | not built |

The simulation is within 0.5% of the real map where both exist. On the
planet the map is 219,781 pages of 25,971 bytes on average (California:
534 bytes; United States: 3,822 bytes), which is what a commit rewrites
for every page in which a node changes block. The maps of ways and
relations are small, 1.3 bytes per way and 3.3 per relation on the United
States, and are projected with the other indexes below.

### Relations

On the planet relations carry 3.21 billion vertices, 24.4% as many as ways
have node refs: 2,298,822,595 in 9,650,555 multipolygon and boundary
relations, 702,473,817 in 1,283,735 routes and 212,347,826 in the rest.
9,711 relations are heavier than one block and hold 11.1% of these
vertices; 68 are heavier than sixteen blocks. The largest has 1,924,533
vertices. It lies in the United States, where its block is 6.6 MiB,
the largest block of that file.

### Size

A Mosaic file is what its PBF holds, the inline geometry and the indexes.
The three files that were built say what each of these costs:

| Cost | California | United States | Europe sample |
|------|-----------:|--------------:|--------------:|
| Blocks without the inline geometry, which is what a PBF holds too: times the PBF | 1.010 | 0.996 | 0.979 |
| Way coordinates: bytes per way node ref | 3.152 | 3.359 | 3.384 |
| Relation geometry: bytes per relation vertex | 3.486 | 3.647 | 3.382 |
| Way and relation ID maps, directory, tables, slack: bytes per way | 1.662 | 1.590 | 1.709 |
| Node ID map: bytes per node | 0.571 | 0.511 | 0.596 |

The first of these rows is why the projection starts from the PBF. Bytes
per element differ between regions by a quarter and more: the Europe
sample spends 7.1 bytes on a node where the United States
spends 5.4, because more of its nodes have tags and its
metadata compresses less. The PBF differs in the same way, so the ratio
holds where the per-element figures do not. Coordinates of ways and
relations cost 3.2 to 3.6 bytes per vertex everywhere.

For the planet the inputs are measured: the PBF is 91,748.5 MiB, ways have
13,147,938,442 node refs, relations carry 3,213,644,238 vertices, there are
1,237,889,029 ways, and the node ID map is the simulated 5,443.4 MiB.

| Coefficients of | Blocks without geometry | Way coordinates | Relation geometry | Indexes | Planet file | Times the PBF |
|-----------------|------------------------:|----------------:|------------------:|--------:|------------:|--------------:|
| California | 92,688 | 39,525 | 10,684 | 7,406 | 150,302 MiB | 1.638 |
| United States | 91,359 | 42,115 | 11,177 | 7,321 | 151,972 MiB | 1.656 |
| Europe sample | 89,844 | 42,436 | 10,366 | 7,461 | 150,106 MiB | 1.636 |
| The lowest of each | 89,844 | 39,525 | 10,366 | 7,321 | 147,054 MiB | 1.603 |
| The highest of each | 92,688 | 42,436 | 11,177 | 7,461 | 153,762 MiB | 1.676 |

Columns two to five are MiB. "Indexes" is the simulated node ID map plus
the per-way figure of the table above.

**Projected planet file: 144 to 150 GiB, 1.60 to 1.68 times the planet
PBF.**

How far to trust it:

- Each of the three files, predicted from the coefficients of either of
  the other two and its own node ID map, comes out within 1.4% of its
  measured size (from 1.1% under to 1.4% over).
- The planet differs most from the United States in how much its relations
  carry: 24.4% as many vertices as its ways have node refs, against 17.0%.
  The Europe sample is beyond the planet in that respect, at 30.6%, and
  its file is 1.507 times its PBF.
- The highest projection leaves 29.0 GiB to twice the PBF. The file would
  have to come out 19% above the highest projection to fail.
- What the three files do not cover: regions mapped very differently from
  North America and central Europe, and the low-zoom blocks of a whole
  planet, which hold more large relations than those of any extract.

Inline geometry is 0.54 to 0.58 times the planet PBF, and relation
geometry about 7% of the file.

### Read

| Full decode | California | United States | Europe sample | Planet |
|-------------|------------|---------------|---------------|--------|
| PBF, `osmium fileinfo -e` | 4.10 s, 27.0 CPU-s | 52.9 s, 347.0 CPU-s | 27.6 s, 179.9 CPU-s | **365.2 s, 2,383 CPU-s, measured** |
| PBF, `osmpbf` | 4.59 s, 28.3 CPU-s | 53.6 s, 351.8 CPU-s | not run | **353.5 s, 2,745 CPU-s, measured** |
| `mosaic scan` | 1.41 s, 10.8 CPU-s | 14.1 s, 107.8 CPU-s | 10.3 s, 77.0 CPU-s | projected: 770 to 970 CPU-s |
| its CPU per MiB of file | 0.0050 | 0.0051 | 0.0065 | |
| its CPU as a share of the faster PBF reader's | 0.40 | 0.31 | 0.43 | 0.32 to 0.41 |

The projection is the projected file size times the CPU per MiB of the
United States and of the sample. On 8 threads that is 100 to 130 s if the
file is in memory. A planet file of 147 GiB is not in the memory of this
machine, so here the disk would set the wall time.

The PBF readers were run on the planet to see how costs carry from the
extracts to the planet on this machine. osmium needs 0.019 CPU-seconds per
MiB of PBF on California, 0.027 on the United States, 0.023 on the sample
and 0.026 on the planet: the step is between an input that is read in
seconds and one that takes a minute, not between the United States and
the planet.

Mosaic's own memory while scanning was 44 MiB on California, 210 MiB on
the sample and 289 MiB on the United States. It is the directory, which
the prototype keeps whole in memory, and a buffer per thread. For a planet
that is about 2 GiB as the prototype is written, and the buffers plus a few
MiB if the directory is read chunk by chunk, as the format allows.

### Write

| `mosaic build` | California | United States | Europe sample | Planet, projected |
|----------------|-----------:|--------------:|--------------:|-------------------|
| Wall | 22.7 s | 307.3 s | 163.3 s | 32 to 36 min at these rates |
| CPU | 132.5 s | 1,887 s | 1,009 s | 3.3 to 3.7 hours at these rates |
| CPU per MiB of PBF | 0.094 s | 0.144 s | 0.128 s | |
| Peak memory | 3,364 MiB | 18,311 MiB | 8,903 MiB | about 115 GiB, 82 GiB of it mapped node coordinates |
| Scratch disk | 3.2 GiB | 31.6 GiB | 16.1 GiB | about 220 GiB, next to the file |

The projection is the planet PBF times the cost per MiB of PBF of the two
larger builds, for a machine like x1 with the memory the build needs.
California's rate is lower and is left out: CPU per MiB rises from
California to the United States for every tool measured here (osmium's
`add-locations-to-ways` with every node from 0.110 to 0.129 CPU-seconds),
and the PBF readers put the planet on the far side of that step (see
"Read").

The CPU figure is a floor more than a centre. The build's rate rises with
the size of its node table: 0.094 CPU-seconds per MiB of PBF with a table
of 1.2 GiB (California), 0.128 with 4.8 GiB (the sample), 0.144 with 12
GiB (the United States). A planet's table is 82 GiB. If the rate goes on
rising as it did over those three, a planet build takes about 5
CPU-hours, and about 45 minutes on 8 threads. That step was not measured.

A planet build was not run and cannot be run on x1. As the prototype is
written it needs:

- the coordinates of 11.03 billion nodes at 8 bytes each, 82 GiB, in a
  mapped temporary file. The part of it that is not in memory while the
  ways are read costs a disk read for a node (see "Memory" below);
- the IDs of those nodes in memory, about 1.7 GiB;
- the coordinates of all ways that are relation members, in memory: at
  most 8 bytes for each of the 3.21 billion relation vertices, 24 GiB;
- the finished ID map pages in memory until the commit, 7 GiB;
- on disk the file, the node coordinates and the scratch partitions,
  which are 0.91 to 0.97 times the file: about 370 GiB together.

The second to fourth of these are 33 GiB that cannot be paged out, more
than x1 has, and the disk is more than the budget of this work. With the
node coordinates in memory it is a machine with 128 GB. osmium's
`add-locations-to-ways` is in the same position on a planet: its node
location index is 8 bytes times the highest node ID in a dense file, or 16
bytes per node otherwise.

### Update

Projected, for a commit of one planet-minute on a planet file:

| Part | Basis | Projection |
|------|-------|-----------|
| Read the diff | 44 s for the 10,131 planet-minutes of diffs of the week | 0.005 s |
| Nodes, ways, encoding of blocks | 0.011 s per 1,000 element versions on the United States | 0.04 s for an average minute, 1.2 s for the largest of the day |
| Search for the relations that use a changed way or node | 0.056 s median and 0.62 s at most on the United States, where it reads the member lists of nearly every block of zoom 10 and above it; the planet has 12.0 times the relation members | 0.7 s typical, 7 s at most |
| Tables and two `fsync` calls | 0.10 s on the United States for 9.7 MiB of tables; a planet's directory is about 75 MiB, of which a commit rewrites the chunks it touches, on the order of 10 MiB; an ID map page is 26 KiB | under 1 s |
| **Commit** | | **1 to 2 s for an average minute, 9 s at most** |

This is the weakest of the projections, because the search does not scale
with the diff. It is bounded: all member lists of a planet file together
are about 600 MiB, and a commit cannot read more than that. A
way-to-relation index for the low-zoom tiles would remove the search
(section 8).

### Memory

What each operation held, and whether the need comes from the format or
from how the prototype is written:

| Operation | Measured peak | Planet | What sets it |
|-----------|---------------|--------|--------------|
| Full decode | 44, 210 and 289 MiB of the reader's own on California, the sample and the United States. The mapped file comes on top and the kernel can drop it. | about 2 GiB, projected | The prototype: it holds the directory whole, about 200 bytes per block. The format stores it in chunks that can be read as they are needed. |
| Extract of a box | 388 and 559 MiB for the city, 2,916 and 3,199 MiB for the county, 3,880 and 4,217 MiB for the state-sized box, from the California and the United States file, mapped pages included | the same for the same box, plus the directory | The prototype's PBF writer, which holds what was selected until it is sorted by ID. |
| Applying a diff | 473 MiB on California, 912 MiB on the United States, mapped pages included | 2 to 3 GiB, projected | The prototype for the directory. The format for the tables that are stored whole: the relation table, about 18 MiB for a planet, and the free list. |
| Build | 3.3, 8.7 and 17.9 GiB on California, the sample and the United States | about 115 GiB, projected | The prototype's builder, which looks node coordinates up by ID. |
| `export` | 5.6 GiB on California, 2.1 GiB of it the mapped file | not projected | The prototype. |
| `verify` | 13.5 GiB on California | about 450 GiB: not usable | The prototype: every node in memory. |

The format itself asks for little. To read by place: a superblock, the
root of the directory and the directory chunks over the area. To read by
ID: the page table of an ID map, under 3 MiB for the nodes of a planet,
one page of 26 KiB on average, and one block. To write: the free list and
the two reference tables, which are stored whole; the relation table of a
planet has 1,119,229 entries. A thread that reads a block holds it
inflated, and the largest block of a planet is the relation of 1,924,533
vertices, 6.6 MiB stored.

Nothing in the format asks a builder to look nodes up at random either. A
way has to carry its coordinates; how the builder finds them is its own
business. A builder that sorts way vertices by node ID on disk, merges
them with the nodes and sorts them back needs no node table: two external
sorts of 13 billion records in place of 82 GiB of memory. It was not
built.

One side measurement, outside the criteria (stage `uslowmem`): the United
States build inside a control group limited to 10 GiB, with its node table
of 12 GiB. It did not fail. Its nodes phase, which writes the table from
front to back, took 73 s, as it does without the limit. Its ways phase,
88 s without the limit, had not ended when the build was stopped by hand
after 46 minutes, with 17,431 CPU-seconds spent in the kernel and 13 TB
read back from disk. A table that does not fit in memory makes this
builder useless, not wrong.

### The planet figures

| Planet | Figure | Measured or projected |
|--------|--------|-----------------------|
| PBF | 96,205,223,744 bytes; 11,028,404,992 nodes, 1,237,889,029 ways, 15,377,535 relations | measured |
| Way node refs; vertices that relations carry | 13,147,938,442; 3,213,644,238 | measured on the planet PBF |
| Node ID map | 5,443 MiB in 219,781 pages, 0.518 bytes per node | measured on the planet PBF by simulation, which is within 0.5% of the built map on California and the United States |
| Largest block | one relation of 1,924,533 vertices, 6.6 MiB | measured: the relation on the planet PBF, its block in the United States file |
| Changes per minute | 3,722 element versions on average, 1,563 at the median, 102,394 in the largest of 1,431 minutely diffs | measured |
| Full decode of the PBF | 353 s and 2,745 CPU-s with `osmpbf`, 365 s and 2,383 CPU-s with osmium | measured |
| File size | 144 to 150 GiB, 1.60 to 1.68 times the PBF | projected from three files, each of which the other two predict within 1.4% |
| File size after a week of diffs, no compaction | 0.6% more: 1.61 to 1.69 times the PBF | projected from the week on California |
| Full decode of the file | 770 to 970 CPU-s, 0.32 to 0.41 of the faster PBF reader's; 100 to 130 s on 8 threads with the file in memory | projected from the United States and the sample |
| Build | 32 to 45 minutes and 3.3 to 5 CPU-hours on 8 threads; about 115 GiB of memory; 370 GiB of disk, the file included | projected; cannot be run on x1 |
| Commit of one planet-minute | 1 to 2 s for an average minute, 9 s for the largest | projected from the United States; the weakest of these |
| Extract of a box | reads what the box holds: the city box reads 39.1 MiB of the 2.1 GiB file and 40.6 MiB of the 20.7 GiB file, the county box 559.0 and 561.5 MiB | projected to hold for a planet file |

## 8. What does not hold, and what would have to give

- **The conversion against osmium's default command (criterion 6).** More
  CPU-seconds at both sizes, and on equal cores 21% more wall time on the
  United States: 69 seconds and 334 CPU-seconds. Section 6 says what would
  have to give. The build's CPU per MiB of PBF also rises with the input,
  by 37% from California to the United States on equal cores, most of it
  in the lookup of node coordinates; the next point is the way out of
  that.
- **A planet build on a 30 GiB machine.** Not possible with this builder:
  it allocates about 33 GiB, and its 82 GiB table of node coordinates has
  to be in memory for the ways phase to end in useful time (section 7,
  "Memory"). What would have to give is the lookup itself: a build that
  sorts way vertices by node ID on disk and merges them with the nodes
  needs no node table, at the price of sorting 13 billion records.
- **Update cost on a planet** is projected, not measured, and its largest
  part, the search through member lists, grows with the file. The fix is a
  way-to-relation index for the tiles of low zoom; it was not built.
- **Tables written by every commit.** An hourly commit on the United
  States writes 9.7 MiB of tables next to 13.5 MiB of blocks: nearly all
  of the directory, which is 10.4 MiB in 398 chunks, because an hour of
  changes touches most chunks. A minute of changes on a planet is spread
  over the world and would by the same arithmetic rewrite on the order of
  10 MiB of directory. A directory in smaller chunks, or a log of
  directory changes that is merged now and then, would have to replace it
  before a planet file is updated every minute for years.
- **Free space.** A week of updates left California 0.59% larger than a
  fresh build, with 12.8 MiB free in 3,649 pieces, and a day left the
  United States 37.1 MiB in 7,158 pieces. Blocks are never merged and the
  file is never compacted; a week does not show where that settles.
- **Crash safety** was tested by killing the process, not by cutting the
  power.
- **`verify` needs memory**: 13.5 GiB for California, so it cannot run on
  the United States here (section 2 says what was checked there instead).
- **Extract speed.** For boxes of a county and more, writing the output PBF
  takes nine tenths of the time and does not use all threads.
- **The build leaves cores idle in its last phase.** While blocks are
  encoded it keeps 5.5 of 8 cores busy on California and 5.7 on the United
  States. Each scratch partition is read back and divided into blocks by
  one thread, and the partition of everything homed above zoom 11 is 431
  MiB on the United States. This is the prototype's scheduling, not the
  format; with all cores busy that phase of the United States build would
  take at most 35 s less.
- **One writer**, and no tracking of readers: a reader that holds a file
  open across many commits can find its blocks reused.
- **Builds are not byte-reproducible.** Two builds of one input differ in
  size by a few kilobytes (California in this run: 2,286,622,848 and
  2,286,635,040 bytes). `mosaic check` compares content.
- **A bug found only at the larger size.** The first United States build
  stopped with an error. A sanity bound in the decoder compared the number
  of node refs of a way frame with the compressed size of the block, and
  very regular ways compress to less than half a byte per vertex. It is
  fixed and has a test (`regular_ways_decode`). California never triggered
  it, which is the argument for measuring more than one size.

## 9. Reproducing

```bash
cargo build --release

export MOSAIC=$PWD/target/release/mosaic WORK=/scratch/mosaic
export CA_PBF=california.osm.pbf CA_POLY=california.poly
export US_PBF=us.osm.pbf US_POLY=us.poly PLANET=planet.osm.pbf
export HOURS=diffs/hour MINUTES=diffs/minute   # from scripts/fetch-diffs.sh
scripts/evidence.sh inputs ca extracts crash week bench sims \
    us uswrite usdiffs planet planetread sample diffs pinned uspinned

scripts/report-numbers.py $WORK/logs
scripts/apply-summary.py $WORK/week/apply-hour.tsv \
    $WORK/week/apply-minute.tsv $WORK/us/apply-hour.tsv
```

The extracts must be cut from the planet file the diffs start from, with
full metadata. Each stage writes `$WORK/logs/<stage>.log`; the copies in
[evidence/](evidence/) are from the run this report describes, with home
directory paths shortened.

The stages from `ca` to `diffs` ran in one go and took 2.1 hours. `pinned`
and `uspinned` were added afterwards and ran with the same binary.
`uspinned` was started twice: its first attempt left osmium's output and
node index on disk while the build ran, and was stopped. `uslowmem` is the
side measurement of section 7 and is not needed for any criterion. The
lines `after: finished` in `run.log` are from the scripts that queued the
later stages.

The scratch directory held 89.4 GB at most, next to the inputs: during
`usdiffs`, when it had the United States file, osmium's reference PBF,
osmium's output with locations and its node index. It was sampled once a
minute (`disk.tsv`). A build's temporary files have no name and are not in
a sample of a directory, so from `uspinned` on the used bytes of the
filesystem were sampled too: a United States build has up to 32 GB in
such files, and they and everything in the directory came to 45 GB at
most.
