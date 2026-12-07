//! Mosaic: prototype of a spatially indexed, diff-updatable OSM file format
//! with inline geometry. See docs/mosaic/ in the repository.

mod apply;
mod batch;
mod block;
mod build;
mod extract;
mod nodeidx;
mod osc;
mod pbf;
mod pbfwrite;
mod rings;
mod scan;
mod spill;
mod store;
mod tile;
mod util;
mod varint;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser)]
#[command(name = "mosaic", about = "Prototype OSM tile store")]
struct Cli {
    /// Worker threads (default: all cores).
    #[arg(long, global = true)]
    jobs: Option<usize>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Convert a sorted PBF.
    Build {
        input: PathBuf,
        output: PathBuf,
        #[arg(long, default_value_t = 8)]
        part_zoom: u8,
        #[arg(long, default_value_t = 65536)]
        block_weight: u32,
        #[arg(long, default_value_t = 3)]
        level: i32,
        #[arg(long, default_value_t = 4)]
        spill_mib: usize,
        #[arg(long)]
        tmp: Option<PathBuf>,
        #[arg(long)]
        no_sync: bool,
    },
    /// Decode every block and count (read benchmark).
    Scan {
        file: PathBuf,
        /// all | geometry (tagged nodes, ways and relations with tags and coordinates, no IDs of way nodes, no metadata)
        #[arg(long, default_value = "all")]
        what: String,
    },
    /// The same count from a PBF through the osmpbf crate.
    ScanPbf { file: PathBuf },
    /// Write every element to a PBF sorted by type and ID.
    Export {
        file: PathBuf,
        output: PathBuf,
        #[arg(long)]
        tmp: Option<PathBuf>,
    },
    /// Extract a bounding box to a PBF (osmium's complete_ways rule).
    Extract {
        file: PathBuf,
        output: PathBuf,
        /// min_lon,min_lat,max_lon,max_lat in degrees
        #[arg(long, allow_hyphen_values = true)]
        bbox: String,
        #[arg(long)]
        tmp: Option<PathBuf>,
    },
    /// Apply osmChange files in place, one commit per file.
    Apply {
        file: PathBuf,
        diffs: Vec<PathBuf>,
        /// Apply node changes only inside min_lon,min_lat,max_lon,max_lat.
        #[arg(long, allow_hyphen_values = true)]
        region: Option<String>,
        /// The file is an extract, not a planet (implied by --region).
        #[arg(long)]
        extract: bool,
        /// Write the changes actually applied here, one .osc.gz per input.
        #[arg(long)]
        log_dir: Option<PathBuf>,
        /// Append one line of statistics per diff to this file.
        #[arg(long)]
        stats: Option<PathBuf>,
        #[arg(long)]
        no_sync: bool,
    },
    /// Compare two PBF files element by element.
    PbfDiff {
        a: PathBuf,
        b: PathBuf,
        #[arg(long, default_value_t = 20)]
        show: usize,
    },
    /// Compare a Mosaic file with a PBF element by element.
    Check {
        file: PathBuf,
        pbf: PathBuf,
        /// On a mismatch, list this many differing elements.
        #[arg(long, default_value_t = 20)]
        show: usize,
    },
}

fn tmp_dir(tmp: Option<PathBuf>, output: &std::path::Path) -> PathBuf {
    match tmp {
        Some(t) => t,
        None => output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from(".")),
    }
}

/// Degrees to 1e-7 degree integers without going through binary floats
/// more than once.
fn parse_bbox(s: &str) -> Result<tile::BBox> {
    let v: Vec<i32> = s
        .split(',')
        .map(|p| {
            p.trim()
                .parse::<f64>()
                .map(|d| (d * 1e7).round() as i32)
                .with_context(|| format!("bad bbox value {p:?}"))
        })
        .collect::<Result<_>>()?;
    if v.len() != 4 || v[0] > v[2] || v[1] > v[3] {
        bail!("--bbox is min_lon,min_lat,max_lon,max_lat");
    }
    Ok(tile::BBox {
        min_lon: v[0],
        min_lat: v[1],
        max_lon: v[2],
        max_lat: v[3],
    })
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    if let Some(j) = cli.jobs {
        rayon::ThreadPoolBuilder::new()
            .num_threads(j)
            .build_global()
            .context("thread pool")?;
    }
    match cli.cmd {
        Cmd::Build {
            input,
            output,
            part_zoom,
            block_weight,
            level,
            spill_mib,
            tmp,
            no_sync,
        } => {
            if part_zoom > tile::ZMAX {
                bail!("--part-zoom is at most {}", tile::ZMAX);
            }
            let tmp = match tmp {
                Some(t) => t,
                None => output
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .map(|p| p.to_path_buf())
                    .unwrap_or_else(|| PathBuf::from(".")),
            };
            let opts = build::BuildOpts {
                part_zoom,
                target_weight: block_weight,
                level,
                spill_batch: spill_mib << 20,
                tmp,
                sync: !no_sync,
            };
            let rep = build::build(&input, &output, &opts)?;
            let input_bytes = std::fs::metadata(&input)?.len();
            rep.print(input_bytes);
        }
        Cmd::Scan { file, what } => {
            let mask = match what.as_str() {
                "all" => block::M_ALL,
                "geometry" => block::M_NT | block::M_W | block::M_R | block::M_TAGS | block::M_GEOM,
                _ => bail!("--what is all or geometry"),
            };
            let cpu0 = util::cpu_seconds();
            let t0 = Instant::now();
            let store = store::Store::open(&file, false)?;
            let t = scan::scan(&store, mask)?;
            println!("{t:?}");
            println!(
                "scan: {:.2} s wall, {:.2} s cpu, peak RSS {:.0} MiB",
                t0.elapsed().as_secs_f64(),
                util::cpu_seconds() - cpu0,
                util::peak_rss_mib()
            );
        }
        Cmd::ScanPbf { file } => {
            let cpu0 = util::cpu_seconds();
            let t0 = Instant::now();
            let t = scan::scan_pbf(&file)?;
            println!("{t:?}");
            println!(
                "scan: {:.2} s wall, {:.2} s cpu, peak RSS {:.0} MiB",
                t0.elapsed().as_secs_f64(),
                util::cpu_seconds() - cpu0,
                util::peak_rss_mib()
            );
        }
        Cmd::Export { file, output, tmp } => {
            let cpu0 = util::cpu_seconds();
            let t0 = Instant::now();
            let store = store::Store::open(&file, false)?;
            let sink = pbfwrite::PbfSink::new(&tmp_dir(tmp, &output))?;
            extract::export(&store, &sink)?;
            let counts = sink.finish(&output)?;
            println!("exported {counts:?} elements");
            println!(
                "export: {:.2} s wall, {:.2} s cpu, peak RSS {:.0} MiB",
                t0.elapsed().as_secs_f64(),
                util::cpu_seconds() - cpu0,
                util::peak_rss_mib()
            );
        }
        Cmd::Extract {
            file,
            output,
            bbox,
            tmp,
        } => {
            let bbox = parse_bbox(&bbox)?;
            let cpu0 = util::cpu_seconds();
            let t0 = Instant::now();
            let mut store = store::Store::open(&file, false)?;
            let t_open = t0.elapsed().as_secs_f64();
            let sink = pbfwrite::PbfSink::new(&tmp_dir(tmp, &output))?;
            let st = extract::extract(&mut store, &bbox, &sink)?;
            let t_select = t0.elapsed().as_secs_f64();
            let counts = sink.finish(&output)?;
            println!("{st:#?}");
            println!("wrote {counts:?} elements");
            println!(
                "read {:.1} MiB of {:.1} MiB ({:.2}%), output {:.1} MiB",
                util::mib(st.bytes_read + st.node_bytes_read),
                util::mib(store.file_len()),
                100.0 * (st.bytes_read + st.node_bytes_read) as f64 / store.file_len() as f64,
                util::mib(std::fs::metadata(&output)?.len())
            );
            println!(
                "extract: open {t_open:.2} s, select {:.2} s, write {:.2} s; {:.2} s cpu, peak RSS {:.0} MiB",
                t_select - t_open,
                t0.elapsed().as_secs_f64() - t_select,
                util::cpu_seconds() - cpu0,
                util::peak_rss_mib()
            );
        }
        Cmd::Apply {
            file,
            diffs,
            region,
            extract,
            log_dir,
            stats,
            no_sync,
        } => {
            let region = region.as_deref().map(parse_bbox).transpose()?;
            let opts = apply::ApplyOpts {
                region,
                extract: extract || region.is_some(),
            };
            let mut store = store::Store::open(&file, true)?;
            store.sync = !no_sync;
            if let Some(d) = &log_dir {
                std::fs::create_dir_all(d)?;
            }
            let mut stats_out = match &stats {
                Some(p) => Some(
                    std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(p)
                        .with_context(|| format!("open {}", p.display()))?,
                ),
                None => None,
            };
            let cpu0 = util::cpu_seconds();
            let t0 = Instant::now();
            let mut total = [0u64; 3];
            for d in &diffs {
                let cpu1 = util::cpu_seconds();
                let t1 = Instant::now();
                let changes = osc::read(d)?;
                let t_parse = t1.elapsed().as_secs_f64();
                let mut ap = apply::Applier::new(&mut store, opts.clone(), log_dir.is_some())?;
                ap.apply(&changes)?;
                let st = ap.stats.clone();
                let log = std::mem::take(&mut ap.log);
                drop(ap);
                let name = d.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                if let Some(dir) = &log_dir {
                    use std::io::Write;
                    let p = dir.join(format!("{}.osc.gz", name.trim_end_matches(".gz").trim_end_matches(".osc")));
                    let mut gz = flate2::write::GzEncoder::new(
                        std::fs::File::create(&p).with_context(|| format!("create {}", p.display()))?,
                        flate2::Compression::new(1),
                    );
                    osc::write(&mut gz, &log)?;
                    gz.finish()?.flush()?;
                }
                for i in 0..3 {
                    total[i] += st.applied[i];
                }
                let wall = t1.elapsed().as_secs_f64();
                let line = format!(
                    "{name}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:.4}\t{:.4}\t{:.4}\t{:.4}\t{:.4}\t{:.4}\t{:.4}\t{:.4}\t{}\t{}\t{}",
                    st.changes[0], st.changes[1], st.changes[2],
                    st.applied[0], st.applied[1], st.applied[2],
                    st.skipped[0], st.skipped[1], st.skipped[2],
                    st.ways_dropped, st.moved_nodes, st.ways_patched, st.rels_patched,
                    st.blocks_loaded, st.blocks_scanned, st.bytes_loaded,
                    st.blocks_written, st.splits,
                    st.block_bytes_written, st.idmap_bytes_written, st.table_bytes_written,
                    t_parse, st.t_nodes, st.t_ways, st.t_rels, st.t_flush, st.t_commit,
                    wall, util::cpu_seconds() - cpu1,
                    store.file_len(), store.alloc.free_units() * store::UNIT, st.full_scans,
                );
                if let Some(f) = stats_out.as_mut() {
                    use std::io::Write;
                    writeln!(f, "{line}")?;
                } else {
                    println!("{line}");
                }
            }
            println!(
                "applied {} diffs: {:?} elements; {:.2} s wall, {:.2} s cpu, peak RSS {:.0} MiB; file {:.1} MiB, free {:.1} MiB in {} extents",
                diffs.len(),
                total,
                t0.elapsed().as_secs_f64(),
                util::cpu_seconds() - cpu0,
                util::peak_rss_mib(),
                util::mib(store.file_len()),
                util::mib(store.alloc.free_units() * store::UNIT),
                store.alloc.free_extents(),
            );
        }
        Cmd::PbfDiff { a, b, show } => {
            let (da, _) = scan::digest_pbf(&a, false)?;
            let (db, _) = scan::digest_pbf(&b, false)?;
            println!("first:  {:?} elements", da.count);
            println!("second: {:?} elements", db.count);
            if da.count == db.count && da.sum == db.sum && da.xor == db.xor {
                println!("elements: identical");
            } else {
                println!("elements: DIFFERENT");
                let (_, la) = scan::digest_pbf(&a, true)?;
                let (_, lb) = scan::digest_pbf(&b, true)?;
                let n = scan::diff_lists(la, lb, show);
                bail!("{n} elements differ");
            }
        }
        Cmd::Check { file, pbf, show } => {
            let store = store::Store::open(&file, false)?;
            let (dm, _) = scan::digest_mosaic(&store, false)?;
            let (dp, _) = scan::digest_pbf(&pbf, false)?;
            println!("mosaic: {:?} elements, {} ways with geometry", dm.count, dm.geom_ways);
            println!("pbf:    {:?} elements, {} ways with geometry", dp.count, dp.geom_ways);
            let same = dm.count == dp.count && dm.sum == dp.sum && dm.xor == dp.xor;
            if dp.geom_ways > 0 {
                let g = dm.geom_ways == dp.geom_ways && dm.geom_sum == dp.geom_sum;
                println!("way geometry: {}", if g { "identical" } else { "DIFFERENT" });
                if !g {
                    bail!("way geometry differs");
                }
            }
            if same {
                println!("elements: identical");
            } else {
                println!("elements: DIFFERENT");
                let (_, lm) = scan::digest_mosaic(&store, true)?;
                let (_, lp) = scan::digest_pbf(&pbf, true)?;
                let n = scan::diff_lists(lm, lp, show);
                bail!("{n} elements differ");
            }
        }
    }
    Ok(())
}
