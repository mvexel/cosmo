# Mosaic file format

Version of this document: prototype 3 (`MOSAIC03`). The format is a research
prototype. It will change, and files are not compatible across changes.

A Mosaic file holds one OpenStreetMap dataset: every node, way and relation
with its tags and metadata. It differs from PBF in three ways:

- Ways carry the coordinates of their nodes, and relations carry the
  coordinates of their member ways and nodes. A multipolygon or boundary
  relation also carries its assembled rings.
- Elements are stored by place, in blocks of a quadtree, so a reader can
  take one area without reading the rest.
- The file is updated in place. A diff becomes one atomic commit that
  rewrites only the blocks it touches.

All integers are little-endian. A *varint* is unsigned LEB128. A *signed
varint* is a zigzag-coded varint.

## 1. Coordinates and tiles

Coordinates are the integers PBF and the OSM API use: longitude and latitude
in units of 10⁻⁷ degree. There is no projection and no floating point.

For tiling, a coordinate is shifted to an unsigned value:
`ux = lon + 1 800 000 000`, `uy = lat + 900 000 000`. Both fit in 32 bits.
The quadtree divides the square 2³² × 2³² of these values. The tile of a
point at zoom `z` is `(ux >> (32 − z), uy >> (32 − z))`. The deepest zoom is
16; a zoom-16 tile is 65 536 units on a side, about 730 m of latitude.

A tile is written as one 64-bit value, `z << 48 | part << 32 | x << 16 | y`.
`part` is zero for a tile; with a part number the value is the address of
one of the tile's blocks (section 2). Two zoom codes above 16 are not tiles:
31 marks a group of elements without geometry (the low 32 bits are the
element ID divided by 4096), and 30 means "no entry" in an ID map.

### Home tile

Every element has a home tile:

- a node: the zoom-16 tile that contains it;
- a way or relation: take the bounding box of its coordinates. The home zoom
  is the deepest `z ≤ 16` whose tile side, `2^(32−z)` units, is at least the
  longer side of the box. The home tile is the tile at that zoom that
  contains the south-west corner of the box;
- a way or relation without any coordinate: the group tile of its ID.

A feature therefore reaches at most one tile width east and north of its
home tile. Two properties follow, and the format depends on both:

1. *Bounded search for an area.* The features that can intersect a box are
   homed in tiles whose area, extended by one tile width east and north,
   meets the box.
2. *Bounded search for a point.* Every way or relation whose geometry
   contains a given point is homed, at each zoom, in one of four tiles: the
   tile of the point, its west neighbour, its south neighbour and its
   south-west neighbour. That is at most 68 tiles for all 17 zooms. This is
   how an update finds the ways that use a node and the relations that use a
   way, without a stored reverse index.

## 2. Blocks and the directory

A *block* holds elements. A tile that has at least one block is a *root*.
An element is stored in a block of the deepest root that is its home tile or
an ancestor of it. The world tile is the root of last resort. Group tiles
are their own roots. The *directory* lists the blocks by address: tile and
part number.

Each element has a weight that estimates its stored size (node: 8 + 6 per
tag; way: 12 + 6 per node + 4 per tag; relation: 16 + 4 per tag + 4 per
member + 4 per member vertex). The bound on a block is 65 536 by default.

The bulk build chooses roots top-down. For a tile, if the weight of
everything homed in its subtree is at most the bound, the subtree is one
block of that tile. Otherwise the elements homed exactly at the tile stay
with the tile and each child is treated in turn. The prototype's build
sorts its input into the tiles of zoom 11 first (`--part-zoom`). It applies
the rule to each of them, and once more from the world tile to the features
homed above zoom 11. A sparse area that would fit one block of a larger
tile therefore gets a block for each zoom-11 tile that has data.

The elements homed exactly at a tile cannot be divided by place: each is
larger than half the tile. If they exceed the bound they are divided by type
and ID into several blocks of the same tile, each within the bound. This is
what happens to the large relations of the low zooms (borders, long routes)
and to very dense zoom-16 tiles. Two rules keep it simple:

- A tile with several blocks holds only elements homed exactly at it. An
  element homed below such a tile, where no deeper root exists, opens a
  block for its quadrant.
- A new element of such a tile goes to the block with the highest part
  number.

So no block is heavier than twice the bound unless it is a single element,
and a relation of a million vertices is rewritten alone, not with its
neighbours.

An update that makes a block heavier than twice the bound splits it: the
only block of a tile by the tree rule above, one of several blocks into
pieces by ID. Blocks are not merged when they shrink; an empty block is
removed.

## 3. Block encoding

```
block   = version:u8 (1)  nframes:varint  frame-header*  frame-data*
header  = id:u8  raw_len:varint  comp_len:varint
```

Frame data follow in header order. `comp_len` is the stored length of a
zstd frame, or 0 when the frame is stored uncompressed with length
`raw_len`. Frames with no content are absent. A reader inflates only the
frames it wants.

Frame 15, the bounding boxes of the block's relations, is written first. A
reader that wants the relations of an area reads a block's header and this
frame, a few bytes per relation, and inflates the relation frames only if a
box meets the area. Every query lies under the large tiles of the low zooms;
this is what keeps it from reading their relations.

| id | Frame | Content |
|---:|-------|---------|
| 0 | strings | count; lengths; bytes. String 0 is the empty string and is not stored. Strings are ordered by use, most used first |
| 1 | tagged nodes | count; IDs; longitudes; latitudes |
| 2 | tagged node tags | tag count per node; keys; values (string numbers) |
| 3 | tagged node metadata | see below |
| 4 | untagged nodes | count; IDs; longitudes; latitudes |
| 5 | untagged node metadata | |
| 6 | ways | count; IDs; per way `node count << 1 | closed` |
| 7 | way node IDs | node IDs of all ways, concatenated |
| 8 | way coordinates | longitudes of all ways, then latitudes |
| 9 | way tags | |
| 10 | way metadata | |
| 11 | relations | count; IDs; member count per relation; member types (one byte each: 0 node, 1 way, 2 relation); member IDs; member roles (string numbers) |
| 12 | relation geometry | vertex count per member; longitudes; latitudes; per relation the ring recipe (word count, words) |
| 13 | relation tags | |
| 14 | relation metadata | |
| 15 | relation boxes | count; per relation its width plus one, or zero if it has no coordinates; then for the others height, west, south |

Within a frame each column is a run of varints. IDs, coordinates,
timestamps, changesets, user IDs and user-name string numbers are deltas
from the previous value in the column, as signed varints. Elements of one
type are in ascending ID order. Tagged nodes and untagged nodes are separate
lists.

A closed way (first node equals last, at least two nodes) stores its
repeated last node once: frames 7 and 8 hold `node count − 1` entries for it.

Metadata frames hold five columns: version, timestamp (seconds since 1970),
changeset, user ID, user name.

A coordinate of `−2³¹` in both columns means the node is not in the file.

### Relation geometry

Each member carries its coordinates: one vertex for a node member, the way's
vertices for a way member, nothing for a relation member or for a member
that is not in the file. Reading a relation's geometry needs no other
record. A relation that contains relations holds their IDs only.

A relation tagged `type=multipolygon` or `type=boundary` also holds a ring
recipe, so that a reader builds polygons without searching for matching way
ends:

```
recipe = rings << 1 | incomplete
         ( parts << 1 | inner   ( member << 1 | reversed ){parts} ){rings}
```

`member` is the position in the relation's member list. A ring is the
members' coordinates concatenated in the listed order, each reversed when
its flag is set, with the duplicate joining vertex dropped. `inner` is set
when every member of the ring has the role `inner`. `incomplete` is set when
some way member is in no ring. The recipe refers to members, not to
coordinates, so an update that moves a vertex rewrites the member's
coordinates and leaves the recipe valid unless the way's ends changed.

Ways are joined where their end points have the same coordinates. A ring
has at least four vertices and its first and last are equal. A shorter loop
(two ways over the same segment, a closed way of three nodes) is not a ring;
its ways are left out and `incomplete` is set. A way with a vertex whose
node is not in the file is left out as well. Nothing else is checked: rings
touch or cross if the member ways do, and which ring lies inside which is
left to the reader.

## 4. File layout

```
offset 0      superblock slot 0 (4096 bytes)
offset 4096   superblock slot 1 (4096 bytes)
offset 8192   extents
```

Everything after the superblocks is an *extent*: a run of 32-byte units
holding one block, one ID map page or one table. An extent is identified by
its byte offset and byte length.

### Superblock

| Bytes | Field |
|------:|-------|
| 8 | magic `MOSAIC03` |
| 8 | generation |
| 8 | end of file in bytes (end of the last extent in use) |
| 8 | replication sequence number of the source, if known |
| 8 | replication timestamp |
| 12 × 7 | extents (offset u64, length u32) of: directory root, node ID map table, way ID map table, relation ID map table, free list, relation table, dangling reference table |
| 8 × 3 | counts of nodes, ways, relations |
| 4 | block weight bound |
| 8 | XXH3-64 of all bytes before this field |

A reader takes the slot with a valid checksum and the higher generation.

### Tables

A table is stored as `raw length:varint  compressed length:varint  zstd
frame`. Its extent may be longer than these bytes.

- **Directory.** Blocks are grouped into chunks by the upper bits of their
  tile's position in the quadtree (Morton code of the tile, left-aligned to
  32 bits, shifted right by 18). A chunk lists `address, offset in units,
  length` for each block. The directory root lists the chunks. An update
  rewrites the chunks whose blocks moved.
- **ID maps**, one per element type. A map is divided into pages of 65 536
  IDs. A page is a list of runs `(first ID in page, block address)`: every
  ID from one run's start to the next maps to that block. An ID that is not
  in the file may map to any block; a reader confirms by looking in it. This
  lets a run continue across IDs that are absent, which keeps a regional
  file's maps small. Runs are delta coded (start; zoom when it changes; part
  number when not zero; x and y deltas) and the page is zstd compressed
  when that is smaller. The map's table lists the extent of each page.
- **Relation table.** Pairs (member relation, parent relation), for every
  relation that is a member of a relation.
- **Dangling reference table.** Entries (type and ID of an element, type and
  ID of a way or relation referring to it), for every reference that holds
  no coordinate: a way node that is not in the file, a relation member that
  is not in the file or has no located vertex. Empty when the data has full
  referential integrity, as a planet has. A regional extract has an entry
  for each relation member outside the extract.
- **Free list.** Free extents as (offset delta, length) in units.

The last two tables exist because the point search of section 1 follows
coordinates. A reference without coordinates cannot be found that way, so it
is recorded.

## 5. Commits

Nothing in use is overwritten. A commit:

1. writes each changed block, ID map page and table to free space or to the
   end of the file;
2. syncs the file;
3. writes the superblock, with the next generation, to the slot the current
   superblock does not occupy;
4. syncs again.

Extents released by a commit join the free list only after step 4, so a
crash at any point leaves the previous superblock and everything it refers
to intact. The free list written in step 1 already describes the state after
the commit. Free extents are coalesced and allocated best-fit.

A reader that opened the file before a commit keeps a consistent view for as
long as the extents of its generation are not reused. The prototype has one
writer and does not yet track readers; a reader table (oldest generation in
use) is the missing piece for concurrent use.

## 6. Applying a diff

Input is an osmChange file. For each element the newest version in the file
is used. A change is applied unless the Mosaic file holds a newer version of
the element (by version, then timestamp). This is the rule of `osmium
apply-changes`.

1. **Nodes.** Look the node up through the ID map. Remove, insert or
   replace it in the block of its home tile. Record the old position of
   every node that moved or was deleted.
2. **Ways in the diff.** Coordinates of the way's nodes come from the diff,
   else from the way's previous version, else from the node's record.
3. **Ways that use a moved node.** For each old position, the candidate
   blocks are those of the roots of the 68 home tiles of section 1. Only
   frames 6 and 7 of those blocks are inflated. A way that lists a moved
   node has that coordinate replaced, and moves to another block if its
   home changed.
4. **Relations in the diff.** Member coordinates come from the diff, else
   from the relation's previous version, else from the member's record.
5. **Relations that use a changed way or moved node.** Found the same way
   as in step 3, from one old vertex of each changed way, by inflating frame
   11 of the candidate blocks. Their member coordinates and ring recipes are
   rebuilt.
6. **Arrivals.** An element that is new to the file is looked up in the
   dangling reference table; ways and relations that were waiting for it are
   patched.
7. Changed blocks are re-encoded, split if needed, and the commit of
   section 5 is made.

## 7. Reading

- **Everything**: decode every block listed in the directory. Blocks are
  independent, so this is parallel. Order within the file is by place, not
  by ID.
- **Geometry only**: frames 1, 2, 6, 8, 9, 11, 12, 13 and 0. Untagged
  nodes, all metadata and the node IDs of ways are never inflated.
- **An area**: walk the directory from the world tile, descend into tiles
  whose extended area meets the box, and read their blocks: nodes and ways
  always, relations if a relation box meets the area.
- **One element by ID**: ID map page, then the block.

## 8. Limits of the prototype

- One writer, no reader tracking (section 5).
- Blocks are never merged. A region that loses most of its data keeps small
  blocks.
- An update scans the member lists (frame 11) of every block of the low-zoom
  tiles above a change. On a planet that is the member lists of all large
  relations, for every commit. A way-to-relation index for those tiles
  would replace the scan.
- The free list, the page table of each ID map and the two reference tables
  are rewritten whole when they change. Their size, not the size of the
  diff, sets a floor on the bytes written per commit.
- Element IDs must be non-negative. Node coordinates must be within
  ±180° and ±90°.
- The bulk build needs input sorted by type and ID, as planet files and
  osmium output are. It keeps the coordinates of every node, 8 bytes each,
  in a mapped temporary file, and is fast only while that file fits in
  memory: 82 GiB for a planet.
- Elements without geometry are grouped 4096 IDs to a tile and are found by
  ID only.
- A tile has at most 65 536 blocks.
