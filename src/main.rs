mod bulk_sync;
mod consensus;
mod core;
mod metrics;
mod uptime;

use std::num::NonZero;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::bulk_sync::{BulkSyncConfig, CatchUp, RetryPolicy};
use crate::core::{
    BlobSource, DbBlobSource, FinishCondition, RandomReadConfig, ReadingLoopConfig, ResultEvent,
    Stats, consensus_read_once, da_read_once, run_bulk_sync_reading_loop, run_random_read_loop,
    run_reading_loop, run_stats_collector, run_submission_loop,
};
use crate::uptime::Tracker;
use clap::{Args as ClapArgs, Parser, Subcommand, ValueEnum};
use sov_celestia_adapter::verifier::{CelestiaVerifier, RollupParams};
use sov_celestia_adapter::{
    BlockHeaderTrait, CelestiaConfig, CelestiaService, CompressOnSubmit, DaService, DaVerifier,
    MonitoringConfig, init_metrics_tracker,
};
use sov_shutdown::SecondaryShutdownController;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing_subscriber::EnvFilter;

const STATS_INTERVAL: Duration = Duration::from_secs(120);

/// How often to re-emit [`BuildInfoMeasurement`]. Must stay well under Telegraf's
/// `expiration_interval` (90s), or the single build-info series is expired from
/// the scrape endpoint between emits and flickers in Prometheus.
const BUILD_INFO_EMIT_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Parser, Debug)]
#[command(name = "celestia-adapter-evaluator", version = metrics::BUILD_VERSION)]
#[command(about = "Celestia Adapter Evaluator", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Submit random blobs and read them back, collecting throughput stats.
    SubmitAndRead(SubmitAndReadArgs),
    /// Read-only: sync blobs from a namespace starting at a given height.
    SyncAndRead(SyncAndReadArgs),
}

/// CLI selector mirroring [`CompressOnSubmit`]. Kept separate so we can derive
/// `ValueEnum` without touching the SDK type.
#[derive(Clone, Copy, Debug, ValueEnum)]
enum CompressionArg {
    /// Post batch blobs verbatim.
    Off,
    /// Wrap batch blobs in a chunked LZ4 envelope when it is smaller than raw.
    Lz4,
}

impl From<CompressionArg> for CompressOnSubmit {
    fn from(arg: CompressionArg) -> Self {
        match arg {
            CompressionArg::Off => CompressOnSubmit::Off,
            CompressionArg::Lz4 => CompressOnSubmit::Lz4,
        }
    }
}

#[derive(ClapArgs, Debug)]
#[command(group(
    clap::ArgGroup::new("signer")
        .required(true)
        .args(["signer_private_key", "signer_mnemonic"])
))]
struct SubmitAndReadArgs {
    /// 10-byte ASCII namespace for the rollup.
    #[arg(long, value_parser = validate_namespace)]
    namespace: String,

    /// Celestia node RPC endpoint URL.
    #[arg(long)]
    rpc_endpoint: String,

    /// Authentication token for the RPC endpoint.
    #[arg(long)]
    rpc_token: Option<String>,

    /// Celestia node gRPC endpoint URL.
    #[arg(long)]
    grpc_endpoint: String,

    /// Authentication token for the gRPC endpoint.
    #[arg(long)]
    grpc_token: Option<String>,

    /// Hex-encoded private key for signing submissions.
    #[arg(long, value_parser = validate_hex_string)]
    signer_private_key: Option<String>,

    /// BIP39 mnemonic (12 or 24 words). Derived via m/44'/118'/0'/0/0.
    #[arg(long)]
    signer_mnemonic: Option<String>,

    /// Duration to run the evaluation, in seconds.
    #[arg(long)]
    run_for_seconds: u64,

    /// Minimum submitted blob size in bytes.
    #[arg(long, default_value_t = 6 * 1024 * 1024)]
    blob_size_min: usize,

    /// Maximum submitted blob size in bytes.
    #[arg(long, default_value_t = 6 * 1024 * 1024)]
    blob_size_max: usize,

    /// Path to a celestia-blob-downloader SQLite DB. When set, replay the
    /// stored blobs sequentially (looping at the end) instead of submitting
    /// random data. The `--blob-size-*` flags are ignored in this mode.
    #[arg(long)]
    blobs_db: Option<std::path::PathBuf>,

    /// Batch-blob compression mode on submit. When omitted, the
    /// `CelestiaConfig` default (currently `off`) is used.
    #[arg(long, value_enum)]
    compression: Option<CompressionArg>,

    /// Target uncompressed chunk size (bytes) for the LZ4 compression envelope.
    /// Only has an effect together with `--compression lz4`. When omitted, the
    /// `CelestiaConfig` default (currently 482, one continuation share) is used.
    /// Out-of-range values (valid range is 1..=16384) are rejected by the adapter
    /// at startup.
    #[arg(long)]
    compression_chunk_size: Option<usize>,

    #[command(flatten)]
    random_reads: RandomReadArgs,

    #[command(flatten)]
    bulk_sync: BulkSyncArgs,
}

#[derive(ClapArgs, Debug)]
struct SyncAndReadArgs {
    /// 10-byte ASCII namespace for the rollup.
    #[arg(long, value_parser = validate_namespace)]
    namespace: String,

    /// Celestia node RPC endpoint URL.
    #[arg(long)]
    rpc_endpoint: String,

    /// Authentication token for the RPC endpoint.
    #[arg(long)]
    rpc_token: Option<String>,

    /// First block height to read.
    #[arg(long)]
    from_height: u64,

    /// Stop after successfully reading this height (inclusive).
    /// Mutually exclusive with --run-for-seconds.
    #[arg(long, conflicts_with = "run_for_seconds")]
    until_height: Option<u64>,

    /// Wall-clock deadline, in seconds. Mutually exclusive with --until-height.
    /// If neither is given, runs until Ctrl+C / SIGTERM.
    #[arg(long)]
    run_for_seconds: Option<u64>,

    #[command(flatten)]
    random_reads: RandomReadArgs,

    #[command(flatten)]
    bulk_sync: BulkSyncArgs,
}

/// Opt-in random historical / archival read loops that run concurrently
/// alongside the main workload (submit-and-read or sync-and-read). Both are off
/// by default, so omitting these flags preserves the original behavior exactly.
///
/// The height range and cadence are shared: consensus `block_results` and DA
/// `get_block_at` address the same Celestia block heights, so one range/rate
/// applies to whichever loops are enabled.
#[derive(ClapArgs, Debug)]
struct RandomReadArgs {
    /// Enable RPC archival reads: a loop doing random `block_results` reads
    /// against the CometBFT consensus RPC given by --consensus-rpc-endpoint.
    #[arg(long, requires = "consensus_rpc_endpoint")]
    rpc_archival_reads: bool,

    /// CometBFT consensus RPC endpoint (e.g. http://host:26657) for
    /// --rpc-archival-reads.
    #[arg(long)]
    consensus_rpc_endpoint: Option<String>,

    /// Auth token for the consensus RPC, spliced in as HTTP Basic auth.
    #[arg(long)]
    consensus_rpc_token: Option<String>,

    /// Enable DA archival reads: a loop doing random `get_block_at` reads on the
    /// DA (bridge) node, via the same adapter path (and --rpc-endpoint) as sync.
    #[arg(long)]
    da_archival_reads: bool,

    /// Lower bound (inclusive) for random reads. Defaults to 1. Heights below a
    /// node's pruning floor will fail — those count as failed archival reads.
    #[arg(long)]
    random_read_from_height: Option<u64>,

    /// Upper bound (inclusive) for random reads. Defaults to the current chain head.
    #[arg(long)]
    random_read_to_height: Option<u64>,

    /// Delay between successive reads, in milliseconds (applies to both loops).
    #[arg(long, default_value_t = 500)]
    random_read_interval_ms: u64,

    /// Max concurrent in-flight reads (applies to both loops).
    #[arg(long, default_value_t = 16)]
    random_read_max_in_flight: usize,
}

/// Opt-in bulk-sync read mode. Replaces the sequential tip reader with one that
/// reads like a Sovereign SDK full node (such as Relay) syncing through
/// da-proxy: concurrent rounds of block reads, a per-request timeout with
/// retries on the same client, and a scheduled catch-up from behind the tip.
/// Off by default, so omitting `--bulk-sync` keeps the original behavior.
#[derive(ClapArgs, Debug)]
struct BulkSyncArgs {
    /// Read blocks like a Sovereign SDK full node instead of one at a time.
    #[arg(long)]
    bulk_sync: bool,

    /// Blocks fetched concurrently per round. Each block read is one header
    /// and two namespace-data requests.
    #[arg(long, default_value_t = 43, value_parser = clap::value_parser!(u64).range(1..=1024))]
    bulk_size: u64,

    /// Timeout for one block-read attempt, in milliseconds. Also sets the
    /// adapter's per-request client timeout (rounded up to whole seconds).
    #[arg(long, default_value_t = 5_000, value_parser = clap::value_parser!(u64).range(1..))]
    read_timeout_ms: u64,

    /// Retries on the same client after a failed or timed-out attempt, before
    /// the block read counts as failed and the next round starts again from it.
    #[arg(long, default_value_t = 10)]
    read_max_retries: u32,

    /// Fetched blocks buffered ahead of verification. Defaults to twice
    /// --bulk-size; never less than --bulk-size.
    #[arg(long)]
    prefetch_capacity: Option<usize>,

    /// Every this many seconds, move back to --catch-up-depth blocks behind the
    /// tip and read forward again, like a backup node that starts up. 0 turns
    /// catch-up off.
    #[arg(long, default_value_t = 600)]
    catch_up_every_secs: u64,

    /// Blocks behind the tip (including the tip) to read again on each catch-up.
    #[arg(long, default_value_t = 13, value_parser = clap::value_parser!(u64).range(1..))]
    catch_up_depth: u64,
}

/// Pause between retries of a failed bulk-sync block read.
const BULK_SYNC_RETRY_BACKOFF: Duration = Duration::from_millis(500);
/// How often the bulk-sync reader polls the head while it is at the tip.
const BULK_SYNC_TIP_POLL_INTERVAL: Duration = Duration::from_secs(1);

impl BulkSyncArgs {
    fn to_config(&self, start_height: Option<u64>, finish: FinishCondition) -> BulkSyncConfig {
        let bulk_size = self.bulk_size as usize;
        BulkSyncConfig {
            start_height,
            finish,
            bulk_size,
            prefetch_capacity: self
                .prefetch_capacity
                .unwrap_or(bulk_size * 2)
                .max(bulk_size),
            retry: RetryPolicy {
                timeout: Duration::from_millis(self.read_timeout_ms),
                max_retries: self.read_max_retries,
                backoff: BULK_SYNC_RETRY_BACKOFF,
            },
            catch_up: (self.catch_up_every_secs > 0).then(|| CatchUp {
                every: Duration::from_secs(self.catch_up_every_secs),
                depth: self.catch_up_depth,
            }),
            tip_poll_interval: BULK_SYNC_TIP_POLL_INTERVAL,
        }
    }

    /// Apply the per-request timeout to the adapter's client, so each RPC is
    /// cut off at --read-timeout-ms as Relay's are (default 5s).
    fn apply_to(&self, celestia_config: &mut CelestiaConfig) {
        if self.bulk_sync {
            celestia_config.api_request_timeout_secs =
                api_request_timeout_secs(self.read_timeout_ms);
        }
    }
}

/// The adapter's client timeout has whole-second granularity: round up.
fn api_request_timeout_secs(read_timeout_ms: u64) -> NonZero<u64> {
    NonZero::new(read_timeout_ms.div_ceil(1_000).max(1)).expect("max(1) is non-zero")
}

fn validate_namespace(s: &str) -> Result<String, String> {
    if !s.is_ascii() {
        return Err("Namespace must be an ASCII string".to_string());
    }
    if s.len() != 10 {
        return Err(format!(
            "Namespace must be exactly 10 bytes long, got {} bytes",
            s.len()
        ));
    }
    Ok(s.to_string())
}

fn validate_hex_string(s: &str) -> Result<String, String> {
    hex::decode(s)
        .map(|_| s.to_string())
        .map_err(|e| format!("Invalid hex string: {}", e))
}

fn mnemonic_to_hex(phrase: &str) -> anyhow::Result<String> {
    let normalized = phrase.split_whitespace().collect::<Vec<_>>().join(" ");
    let mnemonic = bip39::Mnemonic::parse(&normalized)
        .map_err(|e| anyhow::anyhow!("invalid BIP39 mnemonic: {e}"))?;
    let seed = mnemonic.to_seed("");
    let path: bip32::DerivationPath = "m/44'/118'/0'/0/0"
        .parse()
        .expect("static HD path is valid");
    let xprv = bip32::XPrv::derive_from_path(seed, &path)
        .map_err(|e| anyhow::anyhow!("HD derivation failed: {e}"))?;
    Ok(hex::encode(xprv.private_key().to_bytes()))
}

fn build_rollup_params(namespace: &str) -> sov_celestia_adapter::verifier::RollupParams {
    let batch_namespace =
        sov_celestia_adapter::types::Namespace::new_v0(namespace.as_bytes()).unwrap();
    let proof_namespace = sov_celestia_adapter::types::Namespace::const_v0([1; 10]);
    sov_celestia_adapter::verifier::RollupParams {
        rollup_batch_namespace: batch_namespace,
        rollup_proof_namespace: proof_namespace,
    }
}

fn spawn_signal_listener(shutdown_controller: SecondaryShutdownController) {
    tokio::spawn(async move {
        let ctrl_c = async {
            if let Err(e) = tokio::signal::ctrl_c().await {
                tracing::error!(?e, "Failed to listen for Ctrl+C");
                std::future::pending::<()>().await;
            }
        };

        #[cfg(unix)]
        let terminate = async {
            use tokio::signal::unix::{SignalKind, signal};
            match signal(SignalKind::terminate()) {
                Ok(mut s) => {
                    s.recv().await;
                }
                Err(e) => {
                    tracing::error!(?e, "Failed to install SIGTERM handler");
                    std::future::pending::<()>().await;
                }
            }
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();

        tokio::select! {
            _ = ctrl_c => tracing::info!("Received Ctrl+C, initiating shutdown"),
            _ = terminate => tracing::info!("Received SIGTERM, initiating shutdown"),
        }
        shutdown_controller.shutdown();
    });
}

/// Emit [`BuildInfoMeasurement`] immediately, then re-emit every
/// [`BUILD_INFO_EMIT_INTERVAL`] until shutdown. Nothing else emits this series,
/// so without the periodic refresh Telegraf would expire it and the running
/// version would vanish from Prometheus.
fn spawn_build_info_emitter(shutdown_controller: SecondaryShutdownController) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(BUILD_INFO_EMIT_INTERVAL);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    metrics::emit(metrics::BuildInfoMeasurement {
                        version: metrics::BUILD_VERSION,
                    });
                }
                _ = shutdown_controller.wait_for_shutdown() => break,
            }
        }
    });
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::from_default_env()
                .add_directive("debug".parse().unwrap())
                .add_directive("h2=warn".parse().unwrap())
                .add_directive("tower=warn".parse().unwrap())
                .add_directive("rustls=warn".parse().unwrap())
                .add_directive("jsonrpsee=warn".parse().unwrap())
                .add_directive("hyper=warn".parse().unwrap())
                .add_directive("tendermint_rpc=warn".parse().unwrap()),
        )
        .init();

    let cli = Cli::parse();

    let shutdown_controller = SecondaryShutdownController::new();

    spawn_signal_listener(shutdown_controller.clone());

    let monitoring_config = MonitoringConfig::standard();
    // Keep publication alive while workload tasks drain and emit terminal
    // cancellation outcomes. The publisher drains its queue on shutdown.
    let metrics_shutdown = SecondaryShutdownController::new();
    let metrics_publisher = init_metrics_tracker(&monitoring_config, &metrics_shutdown);

    // Advertise the running build version as a metric, refreshed on an interval
    // so Telegraf never expires the series (see BUILD_INFO_EMIT_INTERVAL).
    tracing::info!(version = metrics::BUILD_VERSION, "Build version");
    spawn_build_info_emitter(shutdown_controller.clone());

    match cli.command {
        Commands::SubmitAndRead(args) => run_submit_and_read(args, &shutdown_controller).await,
        Commands::SyncAndRead(args) => run_sync_and_read(args, &shutdown_controller).await,
    }

    shutdown_controller.shutdown();
    metrics_shutdown.shutdown();
    if let Some(publisher) = metrics_publisher {
        publisher.await.expect("metrics publisher task failed");
    }
}

async fn run_submit_and_read(
    args: SubmitAndReadArgs,
    shutdown_controller: &SecondaryShutdownController,
) {
    let uptime = Tracker::new();
    uptime.spawn_publisher(shutdown_controller.clone());
    tracing::info!("Mode: submit-and-read");
    tracing::info!("Namespace: {}", args.namespace);
    tracing::info!("Run for seconds: {}", args.run_for_seconds);

    let signer_key_hex = match (args.signer_private_key, args.signer_mnemonic) {
        (Some(hex), None) => hex,
        (None, Some(m)) => match mnemonic_to_hex(&m) {
            Ok(hex) => hex,
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(2);
            }
        },
        _ => unreachable!("ArgGroup enforces exactly one signer flag"),
    };

    let mut celestia_config = CelestiaConfig::minimal(args.rpc_endpoint)
        .with_submission(args.grpc_endpoint, signer_key_hex);
    celestia_config.rpc_auth_token = args.rpc_token;
    celestia_config.grpc_auth_token = args.grpc_token;
    celestia_config.backoff_max_times = 3;
    celestia_config.backoff_min_delay_ms = 1_000;
    celestia_config.backoff_max_delay_ms = 4_000;
    if let Some(compression) = args.compression {
        celestia_config.compression = compression.into();
    }
    if let Some(chunk_size) = args.compression_chunk_size {
        celestia_config.compression_chunk_size = chunk_size;
    }
    args.bulk_sync.apply_to(&mut celestia_config);

    let params = build_rollup_params(&args.namespace);

    let celestia_service =
        sov_celestia_adapter::CelestiaService::new(celestia_config, params, shutdown_controller)
            .await;

    let signer_address = celestia_service
        .get_signer()
        .await
        .expect("Signer should be set from --signer-private-key or --signer-mnemonic");
    tracing::info!(%signer_address, "Used address");

    let celestia_service = Arc::new(celestia_service);
    let finish_time = Instant::now() + Duration::from_secs(args.run_for_seconds);
    let start = Instant::now();

    let (result_tx, result_rx) = mpsc::unbounded_channel();

    let max_in_flight = 64;
    let expected_worst_case_submission_time_secs = 153;
    let total_submission_timeout =
        Duration::from_secs(max_in_flight as u64 * expected_worst_case_submission_time_secs);

    let blob_source = match args.blobs_db {
        Some(path) => match DbBlobSource::open(&path) {
            Ok(db) => {
                tracing::info!(path = %path.display(), "Replaying blobs from downloaded DB");
                Arc::new(BlobSource::Database(db))
            }
            Err(e) => {
                eprintln!("Failed to open --blobs-db: {e:#}");
                std::process::exit(2);
            }
        },
        None => Arc::new(BlobSource::Random {
            min: args.blob_size_min,
            max: args.blob_size_max,
        }),
    };

    // Optional archival/historical read loops run concurrently, bounded by the
    // same wall-clock deadline as the submit/read workload.
    let random_handles = spawn_random_read_loops(
        &args.random_reads,
        &celestia_service,
        params,
        Some(finish_time),
        shutdown_controller,
        &result_tx,
    )
    .await;

    let submission_handle = tokio::spawn(run_submission_loop(
        celestia_service.clone(),
        finish_time,
        result_tx.clone(),
        blob_source,
        max_in_flight,
        total_submission_timeout,
        uptime,
        shutdown_controller.clone(),
    ));
    let verifier = CelestiaVerifier::new(params);
    let finish = FinishCondition::AfterInstant(finish_time);
    let reading_handle = if args.bulk_sync.bulk_sync {
        tokio::spawn(run_bulk_sync_reading_loop(
            celestia_service,
            args.bulk_sync.to_config(None, finish),
            shutdown_controller.clone(),
            result_tx.clone(),
            verifier,
        ))
    } else {
        tokio::spawn(run_reading_loop(
            celestia_service,
            ReadingLoopConfig {
                start_height: None,
                finish,
            },
            shutdown_controller.clone(),
            result_tx.clone(),
            verifier,
        ))
    };

    // Drop the original sender so the stats channel closes once every loop's
    // cloned sender is dropped.
    drop(result_tx);

    let stats_handle = tokio::spawn(run_stats_collector(result_rx, STATS_INTERVAL));

    submission_handle.await.unwrap();
    reading_handle.await.unwrap();
    join_random_read_loops(random_handles, shutdown_controller).await;
    let stats = stats_handle.await.unwrap();

    print_submit_report(&stats, start.elapsed());
}

async fn run_sync_and_read(
    args: SyncAndReadArgs,
    shutdown_controller: &SecondaryShutdownController,
) {
    if let Some(until) = args.until_height
        && args.from_height > until
    {
        eprintln!(
            "--from-height ({}) must be <= --until-height ({})",
            args.from_height, until
        );
        std::process::exit(2);
    }

    tracing::info!("Mode: sync-and-read");
    tracing::info!("Namespace: {}", args.namespace);

    let mut celestia_config = CelestiaConfig::minimal(args.rpc_endpoint);
    celestia_config.rpc_auth_token = args.rpc_token;
    args.bulk_sync.apply_to(&mut celestia_config);
    let params = build_rollup_params(&args.namespace);

    let celestia_service =
        sov_celestia_adapter::CelestiaService::new(celestia_config, params, shutdown_controller)
            .await;
    let celestia_service = Arc::new(celestia_service);

    let start = Instant::now();
    let finish = match (args.until_height, args.run_for_seconds) {
        (Some(uh), None) => FinishCondition::UntilHeight(uh),
        (None, Some(s)) => FinishCondition::AfterInstant(start + Duration::from_secs(s)),
        (None, None) => FinishCondition::Forever,
        (Some(_), Some(_)) => unreachable!("clap conflicts_with enforces mutual exclusion"),
    };
    tracing::info!(from_height = args.from_height, ?finish, "Sync parameters");

    // A wall-clock deadline (from --run-for-seconds) also bounds the random-read
    // loops; UntilHeight / Forever leave them running until the sync loop ends
    // (which then triggers shutdown) or Ctrl+C.
    let deadline = match finish {
        FinishCondition::AfterInstant(d) => Some(d),
        _ => None,
    };

    let (result_tx, result_rx) = mpsc::unbounded_channel();

    let random_handles = spawn_random_read_loops(
        &args.random_reads,
        &celestia_service,
        params,
        deadline,
        shutdown_controller,
        &result_tx,
    )
    .await;

    let verifier = CelestiaVerifier::new(params);
    let reading_handle = if args.bulk_sync.bulk_sync {
        tokio::spawn(run_bulk_sync_reading_loop(
            celestia_service,
            args.bulk_sync.to_config(Some(args.from_height), finish),
            shutdown_controller.clone(),
            result_tx.clone(),
            verifier,
        ))
    } else {
        tokio::spawn(run_reading_loop(
            celestia_service,
            ReadingLoopConfig {
                start_height: Some(args.from_height),
                finish,
            },
            shutdown_controller.clone(),
            result_tx.clone(),
            verifier,
        ))
    };

    // Drop the original sender so the stats channel closes once every loop's
    // cloned sender is dropped.
    drop(result_tx);

    let stats_handle = tokio::spawn(run_stats_collector(result_rx, STATS_INTERVAL));

    reading_handle.await.unwrap();
    join_random_read_loops(random_handles, shutdown_controller).await;
    let stats = stats_handle.await.unwrap();

    print_sync_report(&stats, start.elapsed());
}

/// Spawn whichever random-read loops the flags enable (consensus `block_results`
/// and/or DA archival `get_block_at`), returning their join handles. Both are
/// opt-in, so an empty vec means the workload runs exactly as before.
async fn spawn_random_read_loops(
    args: &RandomReadArgs,
    celestia_service: &Arc<CelestiaService>,
    params: RollupParams,
    deadline: Option<Instant>,
    shutdown_controller: &SecondaryShutdownController,
    result_tx: &mpsc::UnboundedSender<ResultEvent>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();

    let interval = Duration::from_millis(args.random_read_interval_ms);
    let max_in_flight = args.random_read_max_in_flight;

    if args.rpc_archival_reads {
        let endpoint = args
            .consensus_rpc_endpoint
            .as_deref()
            .expect("clap `requires` guarantees --consensus-rpc-endpoint is set");
        handles.push(
            spawn_consensus_read_loop(
                endpoint,
                args.consensus_rpc_token.as_deref(),
                args.random_read_from_height,
                args.random_read_to_height,
                interval,
                max_in_flight,
                deadline,
                shutdown_controller.clone(),
                result_tx.clone(),
            )
            .await,
        );
    }

    if args.da_archival_reads {
        handles.push(
            spawn_da_archival_read_loop(
                celestia_service.clone(),
                params,
                args.random_read_from_height,
                args.random_read_to_height,
                interval,
                max_in_flight,
                deadline,
                shutdown_controller.clone(),
                result_tx.clone(),
            )
            .await,
        );
    }

    handles
}

/// Await the random-read loops after the main workload has finished. If any are
/// running, trigger shutdown first so they stop promptly (relevant for the
/// UntilHeight / Forever sync modes, which have no wall-clock deadline).
async fn join_random_read_loops(
    handles: Vec<JoinHandle<()>>,
    shutdown_controller: &SecondaryShutdownController,
) {
    if handles.is_empty() {
        return;
    }
    shutdown_controller.shutdown();
    for handle in handles {
        handle.await.unwrap();
    }
}

/// Resolve the DA archival height range (defaulting `to` to the current chain
/// head) and spawn the archival read loop. Exits on a fatal head-query error.
#[allow(clippy::too_many_arguments)]
async fn spawn_da_archival_read_loop(
    celestia_service: Arc<CelestiaService>,
    params: RollupParams,
    from_override: Option<u64>,
    to_override: Option<u64>,
    interval: Duration,
    max_in_flight: usize,
    deadline: Option<Instant>,
    shutdown_controller: SecondaryShutdownController,
    result_tx: mpsc::UnboundedSender<ResultEvent>,
) -> JoinHandle<()> {
    let to_height = match to_override {
        Some(h) => h,
        None => match celestia_service.get_head_block_header().await {
            Ok(header) => header.height(),
            Err(e) => {
                eprintln!("Failed to query DA head for archival reads: {e:#}");
                std::process::exit(2);
            }
        },
    };
    let from_height = from_override.unwrap_or(1).max(1);
    tracing::info!(from_height, to_height, "DA archival random reads enabled");

    let verifier = Arc::new(CelestiaVerifier::new(params));
    let config = RandomReadConfig {
        from_height,
        to_height,
        interval,
        max_in_flight,
        deadline,
    };
    tokio::spawn(run_random_read_loop(
        "da-archival",
        config,
        shutdown_controller,
        result_tx,
        move |height| {
            let celestia_service = celestia_service.clone();
            let verifier = verifier.clone();
            async move { da_read_once(&celestia_service, &verifier, height).await }
        },
    ))
}

/// Build the consensus RPC client, resolve the height window, and spawn the
/// random historical `block_results` read loop. Exits the process on a fatal
/// setup error (bad token / URL / unreachable node), matching the other startup
/// error paths.
#[allow(clippy::too_many_arguments)]
async fn spawn_consensus_read_loop(
    endpoint: &str,
    token: Option<&str>,
    from_override: Option<u64>,
    to_override: Option<u64>,
    interval: Duration,
    max_in_flight: usize,
    deadline: Option<Instant>,
    shutdown_controller: SecondaryShutdownController,
    result_tx: mpsc::UnboundedSender<ResultEvent>,
) -> JoinHandle<()> {
    let token = match consensus::parse_token(token) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("{e:#}");
            std::process::exit(2);
        }
    };
    let http = match consensus::build_client(endpoint, token.as_ref()) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            eprintln!("Failed to build consensus RPC client: {e:#}");
            std::process::exit(2);
        }
    };
    let window = match consensus::fetch_height_window(&http).await {
        Ok(w) => w,
        Err(e) => {
            eprintln!(
                "Failed to query consensus node {}: {e:#}",
                consensus::redact_userinfo(endpoint)
            );
            std::process::exit(2);
        }
    };

    // Lower bound defaults to 1 (full history); reads below the node's pruning
    // floor are left to fail as legitimate archival-read failures. The upper
    // bound is clamped to the tip so we never request a not-yet-produced height.
    let from_height = from_override.unwrap_or(1).max(1);
    let to_height = to_override.unwrap_or(window.latest).min(window.latest);
    tracing::info!(
        endpoint = %consensus::redact_userinfo(endpoint),
        node_earliest = window.earliest,
        node_latest = window.latest,
        from_height,
        to_height,
        "Consensus random historical reads enabled"
    );

    let config = RandomReadConfig {
        from_height,
        to_height,
        interval,
        max_in_flight,
        deadline,
    };
    tokio::spawn(run_random_read_loop(
        "consensus",
        config,
        shutdown_controller,
        result_tx,
        move |height| {
            let http = http.clone();
            async move { consensus_read_once(&http, height).await }
        },
    ))
}

fn print_read_stats(stats: &Stats) {
    tracing::info!(
        "Blocks read: {} success, {} errors",
        stats.blocks_read_success,
        stats.block_read_error
    );
    tracing::info!("Blobs read: {}", stats.blobs_read);
    if stats.read_retries > 0 || stats.read_timeouts > 0 {
        tracing::info!(
            "Bulk-sync read retries: {}, timed-out attempts: {}",
            stats.read_retries,
            stats.read_timeouts
        );
    }
}

fn print_submit_report(stats: &Stats, elapsed: Duration) {
    tracing::info!("=== Final Stats (submit-and-read) ===");
    tracing::info!("Running time: {:.2?}", elapsed);
    let total = stats.success_count + stats.error_count;
    if total > 0 {
        let success_percent = (stats.success_count as f64 / total as f64) * 100.0;
        let error_percent = (stats.error_count as f64 / total as f64) * 100.0;
        tracing::info!(
            "Successful submission: {} ({success_percent:.2}%)",
            stats.success_count
        );
        tracing::info!(
            "Failed submission: {} ({error_percent:.2}%)",
            stats.error_count
        );
    } else {
        tracing::info!("No submissions completed");
    }
    let throughput_kib_s = stats.successful_bytes as f64 / elapsed.as_secs_f64() / 1024.0;
    tracing::info!("Throughput: {throughput_kib_s:.2} KiB/s");
    print_read_stats(stats);
    print_consensus_read_stats(stats);
    print_da_archival_read_stats(stats);
}

fn print_sync_report(stats: &Stats, elapsed: Duration) {
    tracing::info!("=== Final Stats (sync-and-read) ===");
    tracing::info!("Running time: {:.2?}", elapsed);
    print_read_stats(stats);
    print_consensus_read_stats(stats);
    print_da_archival_read_stats(stats);
}

fn print_consensus_read_stats(stats: &Stats) {
    let total = stats.consensus_reads_success + stats.consensus_reads_error;
    if total == 0 {
        return;
    }
    let success_percent = (stats.consensus_reads_success as f64 / total as f64) * 100.0;
    tracing::info!(
        "Consensus block_results reads: {} success ({success_percent:.2}%), {} errors",
        stats.consensus_reads_success,
        stats.consensus_reads_error
    );
}

fn print_da_archival_read_stats(stats: &Stats) {
    let total = stats.da_archival_reads_success + stats.da_archival_reads_error;
    if total == 0 {
        return;
    }
    let success_percent = (stats.da_archival_reads_success as f64 / total as f64) * 100.0;
    tracing::info!(
        "DA archival reads: {} success ({success_percent:.2}%), {} errors",
        stats.da_archival_reads_success,
        stats.da_archival_reads_error
    );
    tracing::info!("DA archival blobs read: {}", stats.da_archival_blobs_read);
}

#[cfg(test)]
mod tests {
    use super::{Cli, Commands, CompressionArg, api_request_timeout_secs, mnemonic_to_hex};
    use crate::core::FinishCondition;
    use clap::Parser;
    use std::time::Duration;

    const TEST_MNEMONIC_12: &str = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";

    #[test]
    fn mnemonic_to_hex_produces_32_byte_hex() {
        let hex = mnemonic_to_hex(TEST_MNEMONIC_12).unwrap();
        assert_eq!(hex.len(), 64, "expected 64-char hex (32 bytes)");
        assert!(hex.chars().all(|c| c.is_ascii_hexdigit()));
    }

    // Stability snapshot for the canonical BIP39 `abandon ... about` phrase at
    // Celestia's default path m/44'/118'/0'/0/0. If this ever changes, HD derivation
    // drifted — cross-check against `cel-key export --unarmored-hex --unsafe` before
    // updating.
    #[test]
    fn mnemonic_to_hex_stability_snapshot() {
        let hex = mnemonic_to_hex(TEST_MNEMONIC_12).unwrap();
        assert_eq!(
            hex,
            "c4a48e2fce1481cd3294b4490f6678090ea98d3d0e5cd984558ab0968741b104"
        );
    }

    // BIP39 spec test vector (Trezor python-mnemonic): the seed for the `abandon...about`
    // 12-word phrase with the canonical "TREZOR" passphrase. Verifies our bip39 crate
    // produces a spec-compliant seed, which in turn guarantees the downstream HD
    // derivation matches cel-key / cosmjs / Keplr for any path and any passphrase.
    #[test]
    fn mnemonic_seed_matches_bip39_spec_vector() {
        let mnemonic = bip39::Mnemonic::parse(TEST_MNEMONIC_12).unwrap();
        let seed = mnemonic.to_seed("TREZOR");
        assert_eq!(
            hex::encode(seed),
            "c55257c360c07c72029aebc1b53c05ed0362ada38ead3e3e9efa3708e53495531f09a6987599d18264c1e1c92f2cf141630c7a3c4ab7c81b2f001698e7463b04"
        );
    }

    #[test]
    fn mnemonic_to_hex_is_deterministic() {
        let a = mnemonic_to_hex(TEST_MNEMONIC_12).unwrap();
        let b = mnemonic_to_hex(TEST_MNEMONIC_12).unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn mnemonic_to_hex_normalizes_whitespace() {
        let padded = format!("  {}\n  ", TEST_MNEMONIC_12.replace(' ', "   "));
        let a = mnemonic_to_hex(TEST_MNEMONIC_12).unwrap();
        let b = mnemonic_to_hex(&padded).unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn mnemonic_to_hex_changes_with_phrase() {
        let other = "legal winner thank year wave sausage worth useful legal winner thank yellow";
        let a = mnemonic_to_hex(TEST_MNEMONIC_12).unwrap();
        let b = mnemonic_to_hex(other).unwrap();
        assert_ne!(a, b);
    }

    #[test]
    fn mnemonic_to_hex_rejects_wrong_word_count() {
        let eleven_words = TEST_MNEMONIC_12.rsplit_once(' ').unwrap().0;
        assert!(mnemonic_to_hex(eleven_words).is_err());
    }

    #[test]
    fn mnemonic_to_hex_rejects_bad_checksum() {
        let bad = TEST_MNEMONIC_12.replace("about", "abandon");
        assert!(mnemonic_to_hex(&bad).is_err());
    }

    #[test]
    fn mnemonic_to_hex_rejects_unknown_word() {
        let bad = TEST_MNEMONIC_12.replace("about", "notaword");
        assert!(mnemonic_to_hex(&bad).is_err());
    }

    #[test]
    fn submit_and_read_accepts_rpc_token() {
        let cli = Cli::parse_from([
            "celestia-adapter-evaluator",
            "submit-and-read",
            "--namespace",
            "myrollup00",
            "--rpc-endpoint",
            "http://localhost:26657",
            "--rpc-token",
            "rpc-secret",
            "--grpc-endpoint",
            "http://localhost:9090",
            "--signer-private-key",
            "0000000000000000000000000000000000000000000000000000000000000000",
            "--run-for-seconds",
            "60",
        ]);

        let Commands::SubmitAndRead(args) = cli.command else {
            panic!("expected submit-and-read command");
        };
        assert_eq!(args.rpc_token.as_deref(), Some("rpc-secret"));
    }

    fn submit_and_read_args(extra: &[&str]) -> super::SubmitAndReadArgs {
        let base = [
            "celestia-adapter-evaluator",
            "submit-and-read",
            "--namespace",
            "myrollup00",
            "--rpc-endpoint",
            "http://localhost:26657",
            "--grpc-endpoint",
            "http://localhost:9090",
            "--signer-private-key",
            "0000000000000000000000000000000000000000000000000000000000000000",
            "--run-for-seconds",
            "60",
        ];
        let cli = Cli::parse_from(base.iter().chain(extra).copied());
        let Commands::SubmitAndRead(args) = cli.command else {
            panic!("expected submit-and-read command");
        };
        args
    }

    #[test]
    fn compression_defaults_to_none() {
        // Omitting the flag leaves the config default untouched.
        assert!(submit_and_read_args(&[]).compression.is_none());
    }

    #[test]
    fn compression_parses_lz4() {
        let args = submit_and_read_args(&["--compression", "lz4"]);
        assert!(matches!(args.compression, Some(CompressionArg::Lz4)));
    }

    #[test]
    fn compression_parses_off() {
        let args = submit_and_read_args(&["--compression", "off"]);
        assert!(matches!(args.compression, Some(CompressionArg::Off)));
    }

    #[test]
    fn compression_rejects_unknown_value() {
        let result = Cli::try_parse_from([
            "celestia-adapter-evaluator",
            "submit-and-read",
            "--namespace",
            "myrollup00",
            "--rpc-endpoint",
            "http://localhost:26657",
            "--grpc-endpoint",
            "http://localhost:9090",
            "--signer-private-key",
            "0000000000000000000000000000000000000000000000000000000000000000",
            "--run-for-seconds",
            "60",
            "--compression",
            "gzip",
        ]);
        assert!(result.is_err());
    }

    #[test]
    fn compression_chunk_size_defaults_to_none() {
        // Omitting the flag leaves the config default untouched.
        assert!(submit_and_read_args(&[]).compression_chunk_size.is_none());
    }

    #[test]
    fn compression_chunk_size_parses_value() {
        let args = submit_and_read_args(&["--compression-chunk-size", "1024"]);
        assert_eq!(args.compression_chunk_size, Some(1024));
    }

    #[test]
    fn compression_chunk_size_rejects_non_numeric() {
        let result = Cli::try_parse_from([
            "celestia-adapter-evaluator",
            "submit-and-read",
            "--namespace",
            "myrollup00",
            "--rpc-endpoint",
            "http://localhost:26657",
            "--grpc-endpoint",
            "http://localhost:9090",
            "--signer-private-key",
            "0000000000000000000000000000000000000000000000000000000000000000",
            "--run-for-seconds",
            "60",
            "--compression-chunk-size",
            "abc",
        ]);
        assert!(result.is_err());
    }

    #[test]
    fn sync_and_read_accepts_rpc_token() {
        let cli = Cli::parse_from([
            "celestia-adapter-evaluator",
            "sync-and-read",
            "--namespace",
            "myrollup00",
            "--rpc-endpoint",
            "http://localhost:26657",
            "--rpc-token",
            "rpc-secret",
            "--from-height",
            "123",
        ]);

        let Commands::SyncAndRead(args) = cli.command else {
            panic!("expected sync-and-read command");
        };
        assert_eq!(args.rpc_token.as_deref(), Some("rpc-secret"));
    }

    fn sync_and_read_args(extra: &[&str]) -> super::SyncAndReadArgs {
        let base = [
            "celestia-adapter-evaluator",
            "sync-and-read",
            "--namespace",
            "myrollup00",
            "--rpc-endpoint",
            "http://localhost:26657",
            "--from-height",
            "123",
        ];
        let cli = Cli::parse_from(base.iter().chain(extra).copied());
        let Commands::SyncAndRead(args) = cli.command else {
            panic!("expected sync-and-read command");
        };
        args
    }

    #[test]
    fn bulk_sync_is_off_by_default_with_relay_like_defaults() {
        for bulk in [
            submit_and_read_args(&[]).bulk_sync,
            sync_and_read_args(&[]).bulk_sync,
        ] {
            assert!(!bulk.bulk_sync);
            assert_eq!(bulk.bulk_size, 43);
            assert_eq!(bulk.read_timeout_ms, 5_000);
            assert_eq!(bulk.read_max_retries, 10);
            assert_eq!(bulk.catch_up_every_secs, 600);
            assert_eq!(bulk.catch_up_depth, 13);
            assert_eq!(bulk.prefetch_capacity, None);
        }
    }

    #[test]
    fn bulk_sync_flags_parse_on_both_subcommands() {
        let flags = [
            "--bulk-sync",
            "--bulk-size",
            "18",
            "--read-timeout-ms",
            "2500",
            "--read-max-retries",
            "4",
            "--prefetch-capacity",
            "100",
            "--catch-up-every-secs",
            "60",
            "--catch-up-depth",
            "50",
        ];
        for bulk in [
            submit_and_read_args(&flags).bulk_sync,
            sync_and_read_args(&flags).bulk_sync,
        ] {
            assert!(bulk.bulk_sync);
            assert_eq!(bulk.bulk_size, 18);
            assert_eq!(bulk.read_timeout_ms, 2_500);
            assert_eq!(bulk.read_max_retries, 4);
            assert_eq!(bulk.prefetch_capacity, Some(100));
            assert_eq!(bulk.catch_up_every_secs, 60);
            assert_eq!(bulk.catch_up_depth, 50);
        }
    }

    #[test]
    fn bulk_sync_rejects_zero_bulk_size_and_zero_timeout() {
        for flag in ["--bulk-size", "--read-timeout-ms", "--catch-up-depth"] {
            let result = Cli::try_parse_from([
                "celestia-adapter-evaluator",
                "sync-and-read",
                "--namespace",
                "myrollup00",
                "--rpc-endpoint",
                "http://localhost:26657",
                "--from-height",
                "123",
                flag,
                "0",
            ]);
            assert!(result.is_err(), "{flag} 0 should be rejected");
        }
    }

    #[test]
    fn bulk_sync_config_uses_flags_and_derives_prefetch_capacity() {
        let args = sync_and_read_args(&["--bulk-sync"]).bulk_sync;
        let config = args.to_config(Some(7), FinishCondition::Forever);

        assert_eq!(config.start_height, Some(7));
        assert_eq!(config.bulk_size, 43);
        assert_eq!(config.prefetch_capacity, 86);
        assert_eq!(config.retry.timeout, Duration::from_millis(5_000));
        assert_eq!(config.retry.max_retries, 10);
        let catch_up = config.catch_up.expect("catch-up on by default");
        assert_eq!(catch_up.every, Duration::from_secs(600));
        assert_eq!(catch_up.depth, 13);
    }

    #[test]
    fn bulk_sync_config_disables_catch_up_at_zero_seconds() {
        let args = sync_and_read_args(&["--bulk-sync", "--catch-up-every-secs", "0"]).bulk_sync;
        assert!(
            args.to_config(None, FinishCondition::Forever)
                .catch_up
                .is_none()
        );
    }

    #[test]
    fn api_request_timeout_rounds_read_timeout_up_to_whole_seconds() {
        assert_eq!(api_request_timeout_secs(5_000).get(), 5);
        assert_eq!(api_request_timeout_secs(5_001).get(), 6);
        assert_eq!(api_request_timeout_secs(1).get(), 1);
    }
}
