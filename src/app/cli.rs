use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

use crate::config::{MissingNodePolicy, NodeCacheMode};
use crate::sinks::{parse_row_group_rows, GeoParquetVersion, OutputFormat, ParquetCompression};
use crate::storage::compressed::{Codec, DEFAULT_BLOCK_SIZE};
use crate::storage::persisted::NodeCacheLayout;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
pub struct Cli {
    /// Enable verbose output
    #[arg(short, long, env = "COSMO_VERBOSE", global = true)]
    pub verbose: bool,

    /// Emit versioned JSON events on stderr (stdout remains data-only)
    #[arg(long, global = true)]
    pub json_events: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand)]
pub enum Commands {
    /// Convert OpenStreetMap data from PBF or Mosaic
    Convert(ConvertArgs),
    /// Validate filter configuration
    Validate(ValidateArgs),
    /// Build a reusable node cache file for an input (see convert --node-cache-file)
    IndexNodes(IndexNodesArgs),
}

#[derive(Args)]
pub struct IndexNodesArgs {
    /// Input PBF file; its nodes must be sorted by ID
    #[arg(short, long, env = "COSMO_INPUT")]
    pub input: PathBuf,

    /// Node cache file to write (replaced atomically if it exists)
    #[arg(short, long, required_unless_present = "verify")]
    pub output: Option<PathBuf>,

    /// Instead of building, check that this node cache file is usable with the input:
    /// exactly the check `convert --node-cache-file` runs. Writes nothing
    #[arg(long, value_name = "FILE", conflicts_with_all = ["output", "input_sha256"])]
    pub verify: Option<PathBuf>,

    /// With --verify: also read the whole cache file, check every entry or block,
    /// and report the SHA-256 of the file. For ingest and after copying, not per job
    #[arg(long, requires = "verify", conflicts_with = "output")]
    pub full: bool,

    /// Number of parallel jobs (default: all cores)
    #[arg(short, long, env = "COSMO_JOBS")]
    pub jobs: Option<usize>,

    /// Also record the SHA-256 of the whole input in the cache file (reads the input once more)
    #[arg(long)]
    pub input_sha256: bool,

    /// File layout: `sparse` is 16 bytes per node; `compressed` packs nodes in blocks
    /// (about a third of the size, same lookup results)
    #[arg(long, value_enum, default_value = "sparse", conflicts_with = "verify")]
    pub layout: NodeCacheLayoutArg,

    /// Block codec of the compressed layout: `for` (frame of reference, direct access)
    /// or `delta` (smaller, slower lookups) [default: for]
    #[arg(long, value_enum, conflicts_with = "verify")]
    pub codec: Option<NodeCacheCodecArg>,

    /// Nodes per block of the compressed layout [default: 64]
    #[arg(long, value_name = "NODES", conflicts_with = "verify")]
    pub block_size: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum NodeCacheLayoutArg {
    Sparse,
    Compressed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum NodeCacheCodecArg {
    For,
    Delta,
}

impl IndexNodesArgs {
    /// The layout to build. `--codec` and `--block-size` describe the
    /// compressed layout only, so with `--layout sparse` they are refused
    /// rather than ignored.
    pub fn build_layout(&self) -> anyhow::Result<NodeCacheLayout> {
        match self.layout {
            NodeCacheLayoutArg::Sparse => {
                if self.codec.is_some() || self.block_size.is_some() {
                    return Err(crate::failure::input(anyhow::anyhow!(
                        "CLI: --codec and --block-size need --layout compressed"
                    )));
                }
                Ok(NodeCacheLayout::Sparse)
            }
            NodeCacheLayoutArg::Compressed => Ok(NodeCacheLayout::Compressed {
                codec: match self.codec {
                    Some(NodeCacheCodecArg::Delta) => Codec::Delta,
                    Some(NodeCacheCodecArg::For) | None => Codec::For,
                },
                block_size: self.block_size.unwrap_or(DEFAULT_BLOCK_SIZE),
            }),
        }
    }
}

#[derive(Args)]
pub struct ValidateArgs {
    /// Filter configuration file (YAML)
    #[arg(env = "COSMO_FILTERS")]
    pub filters: PathBuf,
}

#[derive(Args)]
pub struct ConvertArgs {
    /// Write a completion manifest after all outputs are finalized; must not exist
    #[arg(long)]
    pub manifest: Option<PathBuf>,

    /// Input OSM PBF or Mosaic file
    #[arg(short, long, env = "COSMO_INPUT")]
    pub input: PathBuf,

    /// Output file or directory; the extension selects the format unless
    /// --format is given (.geojson, .geojsonl, .jsonl, .json, .parquet, .csv,
    /// .pmtiles)
    #[arg(short, long, env = "COSMO_OUTPUT")]
    pub output: PathBuf,

    /// Filter configuration file (YAML)
    #[arg(short, long, env = "COSMO_FILTERS")]
    pub filters: PathBuf,

    /// Force specific node cache mode
    #[arg(long, value_enum, env = "COSMO_NODE_CACHE_MODE")]
    pub node_cache_mode: Option<NodeCacheMode>,

    /// Dense node cache file path
    #[arg(long, env = "COSMO_NODE_CACHE")]
    pub node_cache: Option<PathBuf>,

    /// Read-only node cache file built by `cosmo index-nodes` from this exact input;
    /// no node cache is built, and the other node cache options are ignored
    #[arg(long, env = "COSMO_NODE_CACHE_FILE")]
    pub node_cache_file: Option<PathBuf>,

    /// Exclusive upper bound on node IDs for the dense cache (default: 16B)
    #[arg(long, env = "COSMO_NODE_CACHE_MAX_NODES")]
    pub node_cache_max_nodes: Option<u64>,

    /// Number of parallel jobs (default: all cores)
    #[arg(short, long, env = "COSMO_JOBS")]
    pub jobs: Option<usize>,

    /// Output format (auto-detected if omitted)
    #[arg(long, value_enum, env = "COSMO_FORMAT")]
    pub format: Option<OutputFormat>,

    /// GeoParquet version (default: 2.0.0; use 1.1.0 for older readers)
    #[arg(long, value_enum, env = "COSMO_GEOPARQUET_VERSION")]
    pub geoparquet_version: Option<GeoParquetVersion>,

    /// GeoParquet page compression: none, snappy, zstd or zstd:LEVEL (1-22; bare zstd is level 3)
    /// [default: zstd:1]
    #[arg(long, value_name = "CODEC", env = "COSMO_PARQUET_COMPRESSION")]
    pub parquet_compression: Option<ParquetCompression>,

    /// Most rows in a GeoParquet row group (at least 1000) [default: 131072]
    #[arg(
        long,
        value_name = "ROWS",
        value_parser = parse_row_group_rows,
        env = "COSMO_PARQUET_ROW_GROUP_ROWS"
    )]
    pub parquet_row_group_rows: Option<usize>,

    /// Lowest zoom of PMTiles output [default: 0]
    #[arg(long, value_name = "ZOOM", env = "COSMO_MIN_ZOOM")]
    pub min_zoom: Option<u8>,

    /// Highest zoom of PMTiles output, at most 16; features are written in
    /// full detail at this zoom and generalized below it [default: 14]
    #[arg(long, value_name = "ZOOM", env = "COSMO_MAX_ZOOM")]
    pub max_zoom: Option<u8>,

    /// Include every tag of each feature: a 'tags' property in GeoJSON,
    /// GeoJSONL and MapRoulette output, a 'properties' JSON column in
    /// GeoParquet; CSV output ignores it
    #[arg(long, env = "COSMO_ALL_TAGS")]
    pub all_tags: bool,

    /// Bounding box filter: min_lon,min_lat,max_lon,max_lat
    #[arg(long, value_parser = parse_bbox, allow_hyphen_values = true, env = "COSMO_BBOX")]
    pub bbox: Option<[f64; 4]>,

    /// What to do with a way that references nodes the input does not
    /// contain (typical of a clipped extract): `drop` writes no feature for
    /// it, `shorten` builds it from the nodes that were found, `drop-areas`
    /// shortens lines and writes no feature for a closed way that a table
    /// would turn into a polygon or centroid
    #[arg(
        long,
        value_enum,
        value_name = "POLICY",
        default_value_t = MissingNodePolicy::Drop,
        env = "COSMO_MISSING_NODES"
    )]
    pub missing_nodes: MissingNodePolicy,

    /// Needed-nodes strategy for sorted inputs: read only the node
    /// coordinates the matched ways and relations use instead of caching
    /// every node. `auto` tries it and falls back to the node cache when
    /// --selective-memory-mb is exceeded; `on` never falls back; `off`
    /// always builds the node cache.
    #[arg(
        long,
        value_enum,
        default_value_t = SelectiveMode::Auto,
        env = "COSMO_SELECTIVE",
        hide = true
    )]
    pub selective: SelectiveMode,

    /// Memory budget in MiB for skipping the node cache on sorted inputs
    /// when the filters need few enough nodes to hold in RAM
    #[arg(
        long,
        default_value_t = DEFAULT_SELECTIVE_MEMORY_MB,
        env = "COSMO_SELECTIVE_MEMORY_MB"
    )]
    pub selective_memory_mb: u64,
}

/// Conservative: this is anonymous memory, which counts in full against a
/// container memory limit (unlike the page cache behind an mmap'd node cache).
pub const DEFAULT_SELECTIVE_MEMORY_MB: u64 = 256;

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectiveMode {
    Auto,
    On,
    Off,
}

/// Parse a bounding box from a comma-separated string: min_lon,min_lat,max_lon,max_lat
fn parse_bbox(s: &str) -> Result<[f64; 4], String> {
    let parts: Vec<&str> = s.split(',').collect();
    if parts.len() != 4 {
        return Err(format!(
            "bbox must have 4 values (min_lon,min_lat,max_lon,max_lat), got {}",
            parts.len()
        ));
    }
    let coords: Result<Vec<f64>, _> = parts.iter().map(|p| p.trim().parse::<f64>()).collect();
    let coords = coords.map_err(|e| format!("invalid bbox coordinate: {e}"))?;

    let [min_lon, min_lat, max_lon, max_lat] = [coords[0], coords[1], coords[2], coords[3]];

    if !coords.iter().all(|value| value.is_finite()) {
        return Err("bbox coordinates must be finite".to_string());
    }

    if min_lon > max_lon {
        return Err(format!(
            "bbox min_lon ({min_lon}) must be <= max_lon ({max_lon})"
        ));
    }
    if min_lat > max_lat {
        return Err(format!(
            "bbox min_lat ({min_lat}) must be <= max_lat ({max_lat})"
        ));
    }
    if min_lat < -90.0 || max_lat > 90.0 {
        return Err("bbox latitude must be between -90 and 90".to_string());
    }
    if min_lon < -180.0 || max_lon > 180.0 {
        return Err("bbox longitude must be between -180 and 180".to_string());
    }

    Ok([min_lon, min_lat, max_lon, max_lat])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_bbox_rejects_non_finite_values() {
        assert!(parse_bbox("NaN,0,1,1").is_err());
        assert!(parse_bbox("0,0,inf,1").is_err());
    }

    #[test]
    fn parse_bbox_valid_utah() {
        let result = parse_bbox("-114.0556,36.9963,-109.0394,42.00323");
        assert!(result.is_ok());
        let bbox = result.unwrap();
        assert!((bbox[0] - -114.0556).abs() < 1e-6);
        assert!((bbox[1] - 36.9963).abs() < 1e-6);
        assert!((bbox[2] - -109.0394).abs() < 1e-6);
        assert!((bbox[3] - 42.00323).abs() < 1e-6);
    }

    #[test]
    fn parse_bbox_with_spaces() {
        let result = parse_bbox("-114.05, 36.99, -109.03, 42.00");
        assert!(result.is_ok());
    }

    #[test]
    fn parse_bbox_wrong_count() {
        let result = parse_bbox("-114.05,36.99,-109.03");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("4 values"));
    }

    #[test]
    fn parse_bbox_invalid_number() {
        let result = parse_bbox("-114.05,foo,-109.03,42.00");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("invalid"));
    }

    #[test]
    fn parse_bbox_min_greater_than_max_lon() {
        let result = parse_bbox("-109.0,36.99,-114.0,42.00");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("min_lon"));
    }

    #[test]
    fn parse_bbox_min_greater_than_max_lat() {
        let result = parse_bbox("-114.0,42.00,-109.0,36.99");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("min_lat"));
    }

    #[test]
    fn parse_bbox_lat_out_of_range() {
        let result = parse_bbox("-114.0,-91.0,-109.0,42.0");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("latitude"));
    }

    #[test]
    fn parse_bbox_lon_out_of_range() {
        let result = parse_bbox("-181.0,36.99,-109.0,42.0");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("longitude"));
    }
}
