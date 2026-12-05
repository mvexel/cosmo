//! The persisted node cache layouts against real PBF files: exhaustive
//! equality with the sparse layout, and the lookup benchmark.
//!
//! The fixture test always runs. The others are ignored and take their input
//! from `COSMO_TEST_PBF` (one path, or several separated by `:`); run them in
//! release mode:
//!
//! ```sh
//! COSMO_TEST_PBF=utah-latest.osm.pbf cargo test --release -- --ignored --nocapture \
//!     real_extracts_match_the_sparse_layout
//! COSMO_TEST_PBF=utah-latest.osm.pbf cargo test --release -- --ignored --nocapture \
//!     bench_node_cache_lookups
//! ```
//!
//! `COSMO_BENCH_THREADS` (default 8) and `COSMO_BENCH_ROUNDS` (default 5)
//! tune the benchmark; `COSMO_BENCH_BLOCK_SIZES` (default `64`) adds block
//! sizes, e.g. `32:64:128`.

use osmpbf::{Element, ElementReader};
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::time::Instant;

use super::compressed::Codec;
use super::persisted::NodeCacheLayout;
use super::NodeStoreReader;
use crate::app::index_nodes;

fn layouts(block_sizes: &[u32]) -> Vec<(String, NodeCacheLayout)> {
    let mut layouts = vec![("sparse".to_owned(), NodeCacheLayout::Sparse)];
    for &block_size in block_sizes {
        for codec in [Codec::For, Codec::Delta] {
            layouts.push((
                format!("{}-{block_size}", codec.name()),
                NodeCacheLayout::Compressed { codec, block_size },
            ));
        }
    }
    layouts
}

fn env_paths() -> Vec<PathBuf> {
    let value = std::env::var("COSMO_TEST_PBF")
        .expect("set COSMO_TEST_PBF to one or more PBF paths separated by ':'");
    value.split(':').map(PathBuf::from).collect()
}

fn env_number(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn block_sizes() -> Vec<u32> {
    match std::env::var("COSMO_BENCH_BLOCK_SIZES") {
        Ok(value) => value.split(':').map(|size| size.parse().unwrap()).collect(),
        Err(_) => vec![64],
    }
}

/// Node IDs in file order and way refs in file order.
fn read_ids(path: &Path, want_refs: bool) -> (Vec<u64>, Vec<u64>) {
    let (mut nodes, mut refs) = (Vec::new(), Vec::new());
    ElementReader::from_path(path)
        .unwrap()
        .for_each(|element| match element {
            Element::Node(node) => nodes.push(node.id() as u64),
            Element::DenseNode(node) => nodes.push(node.id() as u64),
            Element::Way(way) if want_refs => refs.extend(way.refs().map(|id| id as u64)),
            _ => {}
        })
        .unwrap();
    (nodes, refs)
}

struct Built {
    name: String,
    reader: NodeStoreReader,
    bytes: u64,
    build_seconds: f64,
}

fn build_all(dir: &Path, input: &Path, layouts: &[(String, NodeCacheLayout)]) -> Vec<Built> {
    layouts
        .iter()
        .map(|(name, layout)| {
            let cache = dir.join(format!("{name}.nodecache"));
            let start = Instant::now();
            let info = index_nodes(input, &cache, false, *layout).unwrap();
            let build_seconds = start.elapsed().as_secs_f64();
            assert_eq!(info.layout, *layout);
            Built {
                name: name.clone(),
                reader: NodeStoreReader::open_persisted(&cache, input).unwrap(),
                bytes: info.file_len,
                build_seconds,
            }
        })
        .collect()
}

fn bits(found: Option<(f64, f64)>) -> Option<(u64, u64)> {
    found.map(|(lon, lat)| (lon.to_bits(), lat.to_bits()))
}

/// Every node ID, both neighbours of every node ID, and `absent` pseudo-random
/// IDs: each layout must answer exactly as the sparse layout does.
fn assert_all_match(built: &[Built], nodes: &[u64], absent: usize) {
    let sparse = &built[0].reader;
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    let max_id = nodes.iter().copied().max().unwrap_or(0);
    let random: Vec<u64> = (0..absent)
        .map(|k| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            // Mostly inside the ID range, some anywhere in u64.
            if k % 16 == 0 {
                state
            } else {
                state % (max_id + 1000)
            }
        })
        .collect();
    for other in &built[1..] {
        let mut present = 0u64;
        for &id in nodes {
            for probe in [id, id.wrapping_sub(1), id.wrapping_add(1)] {
                let expected = sparse.get(probe);
                assert_eq!(
                    bits(other.reader.get(probe)),
                    bits(expected),
                    "{} node {probe}",
                    other.name
                );
                present += (probe == id && expected.is_some()) as u64;
            }
        }
        assert_eq!(present, nodes.len() as u64, "{}", other.name);
        let mut hits = 0u64;
        for &probe in &random {
            let expected = sparse.get(probe);
            hits += expected.is_some() as u64;
            assert_eq!(
                bits(other.reader.get(probe)),
                bits(expected),
                "{} id {probe}",
                other.name
            );
        }
        other.reader.check_integrity().unwrap();
        println!(
            "  {}: {} node IDs with neighbours and {} random IDs ({hits} present) identical to sparse",
            other.name,
            nodes.len(),
            random.len()
        );
    }
}

fn print_sizes(built: &[Built], nodes: usize) {
    for b in built {
        println!(
            "  {:<10} {:>13} bytes  {:6.2} bits/node  {:5.2}x smaller than 16 B/node  built in {:.2}s",
            b.name,
            b.bytes,
            b.bytes as f64 * 8.0 / nodes as f64,
            nodes as f64 * 16.0 / b.bytes as f64,
            b.build_seconds
        );
    }
}

#[test]
fn fixture_matches_the_sparse_layout_in_every_codec() {
    let input = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf");
    let dir = tempfile::tempdir().unwrap();
    let built = build_all(dir.path(), &input, &layouts(&[1, 3, 32, 64, 256, 1024]));
    let (nodes, _) = read_ids(&input, false);
    assert_eq!(nodes.len(), 3119);
    assert_all_match(&built, &nodes, 100_000);
}

#[test]
#[ignore = "needs COSMO_TEST_PBF; run in release mode"]
fn real_extracts_match_the_sparse_layout() {
    for input in env_paths() {
        let dir = tempfile::tempdir().unwrap();
        let (nodes, _) = read_ids(&input, false);
        println!("{}: {} nodes", input.display(), nodes.len());
        let built = build_all(dir.path(), &input, &layouts(&block_sizes()));
        print_sizes(&built, nodes.len());
        assert_all_match(&built, &nodes, 20_000_000);
    }
}

fn time_lookups(reader: &NodeStoreReader, ids: &[u64], threads: usize) -> (f64, u64) {
    let run = |chunk: &[u64]| {
        let mut sum = 0u64;
        for &id in chunk {
            if let Some((lon, lat)) = reader.get(black_box(id)) {
                sum = sum.wrapping_add(lon.to_bits() ^ lat.to_bits().rotate_left(17));
            }
        }
        sum
    };
    let start = Instant::now();
    let sum = if threads <= 1 {
        run(ids)
    } else {
        // Contiguous slices, as pass 2 gives each worker whole blocks of ways.
        let chunk = ids.len().div_ceil(threads).max(1);
        std::thread::scope(|scope| {
            let handles: Vec<_> = ids
                .chunks(chunk)
                .map(|chunk| scope.spawn(move || run(chunk)))
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .fold(0u64, u64::wrapping_add)
        })
    };
    // Wall time per lookup; with threads, divide by `threads` for throughput.
    (
        start.elapsed().as_secs_f64() * 1e9 / ids.len().max(1) as f64,
        sum,
    )
}

/// Replays every way ref of the input, in file order, against each layout,
/// single-threaded and with `COSMO_BENCH_THREADS` threads, and the same IDs
/// in a shuffled order. Rounds are interleaved across layouts so that machine
/// noise hits them alike; the minimum and median per layout are printed.
#[test]
#[ignore = "benchmark; needs COSMO_TEST_PBF; run in release mode"]
fn bench_node_cache_lookups() {
    let threads = env_number("COSMO_BENCH_THREADS", 8);
    let rounds = env_number("COSMO_BENCH_ROUNDS", 5);
    for input in env_paths() {
        let dir = tempfile::tempdir().unwrap();
        let (nodes, refs) = read_ids(&input, true);
        println!(
            "{}: {} nodes, {} way refs",
            input.display(),
            nodes.len(),
            refs.len()
        );
        let built = build_all(dir.path(), &input, &layouts(&block_sizes()));
        print_sizes(&built, nodes.len());

        let mut shuffled: Vec<u64> = refs.iter().copied().step_by(4).collect();
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        for i in (1..shuffled.len()).rev() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            shuffled.swap(i, (state % (i as u64 + 1)) as usize);
        }

        let cases: [(&str, &[u64], usize); 4] = [
            ("way order, 1 thread", &refs, 1),
            ("way order, N threads", &refs, threads),
            ("shuffled, 1 thread", &shuffled, 1),
            ("shuffled, N threads", &shuffled, threads),
        ];
        for (label, ids, case_threads) in cases {
            let mut samples = vec![Vec::new(); built.len()];
            let mut sums = vec![0u64; built.len()];
            for _ in 0..rounds {
                for (k, b) in built.iter().enumerate() {
                    let (ns, sum) = time_lookups(&b.reader, ids, case_threads);
                    samples[k].push(ns);
                    sums[k] = sum;
                }
            }
            println!(
                "  {label} ({} lookups, threads={case_threads}): wall ns/lookup min / median, ratio of medians to sparse",
                ids.len()
            );
            let median = |values: &mut Vec<f64>| {
                values.sort_by(f64::total_cmp);
                values[values.len() / 2]
            };
            let base = median(&mut samples[0]);
            for (k, b) in built.iter().enumerate() {
                assert_eq!(
                    sums[k], sums[0],
                    "{} returned different coordinates",
                    b.name
                );
                let mid = median(&mut samples[k]);
                println!(
                    "    {:<10} {:8.2} / {:8.2}   {:5.2}x",
                    b.name,
                    samples[k][0],
                    mid,
                    mid / base
                );
            }
        }
        // Locality of the workload: how often a lookup hits the previous
        // lookup's block of 64 consecutive stored nodes.
        let mut same = 0u64;
        let mut previous = usize::MAX;
        for &id in &refs {
            let block = nodes.partition_point(|&node| node <= id).saturating_sub(1) / 64;
            same += (block == previous) as u64;
            previous = block;
        }
        println!(
            "  way-order lookups in the same 64-node block as the previous one: {:.1}%",
            same as f64 * 100.0 / refs.len().max(1) as f64
        );
    }
}

/// Not a test of cosmo: measures whether a coordinate that goes through the
/// node cache (`f64` from osmpbf, truncated to 1e-7 fixed point, back to
/// `f64`) equals the `f64` the same node gets when emitted as a point.
#[test]
#[ignore = "report; needs COSMO_TEST_PBF; run in release mode"]
fn report_coordinate_round_trip() {
    for input in env_paths() {
        let (mut nodes, mut wrong_fixed, mut different_f64) = (0u64, 0u64, 0u64);
        let mut worst = 0f64;
        let mut examples: Vec<String> = Vec::new();
        let mut off_grid = 0u64;
        let mut check = |id: i64, nano: i64, direct: f64, axis: &str| {
            // What pack_coords stores, and what unpack_coords returns.
            let stored = (direct * super::SCALE_FACTOR) as i32;
            let cached = stored as f64 / super::SCALE_FACTOR;
            off_grid += (nano % 100 != 0) as u64;
            let exact = nano.div_euclid(100);
            let fixed_differs = stored as i64 != exact;
            let f64_differs = cached.to_bits() != direct.to_bits();
            wrong_fixed += fixed_differs as u64;
            different_f64 += f64_differs as u64;
            worst = worst.max((cached - direct).abs());
            if (fixed_differs && examples.iter().filter(|e| e.contains("FIXED")).count() < 3)
                || (f64_differs && examples.len() < 3)
            {
                examples.push(format!(
                    "    node {id} {axis}: nanodegrees {nano}; as a point {direct:?}; cache stores {stored} (exact {exact}) and returns {cached:?}{}",
                    if fixed_differs { "  FIXED-POINT DIFFERS" } else { "" }
                ));
            }
        };
        ElementReader::from_path(&input)
            .unwrap()
            .for_each(|element| match element {
                Element::Node(node) => {
                    nodes += 1;
                    check(node.id(), node.nano_lat(), node.lat(), "lat");
                    check(node.id(), node.nano_lon(), node.lon(), "lon");
                }
                Element::DenseNode(node) => {
                    nodes += 1;
                    check(node.id(), node.nano_lat(), node.lat(), "lat");
                    check(node.id(), node.nano_lon(), node.lon(), "lon");
                }
                _ => {}
            })
            .unwrap();
        println!(
            "{}: {nodes} nodes, {} coordinates\n  off the 1e-7 grid in the PBF: {off_grid}\n  fixed-point value differs from the PBF integer (truncation): {wrong_fixed}\n  f64 from the cache differs in bits from the f64 of a point feature: {different_f64} ({:.2}%)\n  largest absolute difference: {worst:e} degrees",
            input.display(),
            nodes * 2,
            different_f64 as f64 * 100.0 / (nodes * 2) as f64
        );
        for example in &examples {
            println!("{example}");
        }
    }
}
