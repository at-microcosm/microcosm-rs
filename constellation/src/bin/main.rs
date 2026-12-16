use anyhow::Result;
use clap::{Parser, ValueEnum};
use metrics::{describe_counter, describe_gauge, describe_histogram, Unit};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use std::net::SocketAddr;
use std::num::{NonZero, NonZeroUsize};
use std::path::PathBuf;
use std::sync::{atomic::AtomicU32, Arc};
use std::thread;
use std::time;
use tokio::runtime;
use tokio_util::sync::CancellationToken;

use constellation::consumer::{consume, Exclusion};
use constellation::server::serve;
#[cfg(feature = "rocks")]
use constellation::storage::{rocks_backup, RocksStorage};
use constellation::storage::{LinkReader, LinkStorage, MemStorage, StorageStats};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const MONITOR_INTERVAL: time::Duration = time::Duration::from_secs(15);

/// Aggregate links in the at-mosphere
#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// constellation server's listen address
    #[arg(long)]
    #[clap(default_value = "0.0.0.0:6789")]
    bind: SocketAddr,
    /// enable metrics collection and serving
    #[arg(long, action)]
    collect_metrics: bool,
    /// metrics server's listen address
    #[arg(long, requires("collect_metrics"))]
    #[clap(default_value = "0.0.0.0:8765")]
    bind_metrics: SocketAddr,
    /// Jetstream server to connect to (exclusive with --fixture). Provide either a wss:// URL, or a shorhand value:
    /// 'us-east-1', 'us-east-2', 'us-west-1', or 'us-west-2'
    #[arg(short, long)]
    jetstream: String,
    // TODO: make this part of rocks' own sub-config?
    /// Where to store data on disk, for backends that use disk storage
    #[arg(short, long)]
    data: Option<PathBuf>,
    /// Storage backend to use
    #[arg(short, long)]
    #[clap(value_enum, default_value_t = StorageBackend::Memory)]
    backend: StorageBackend,
    /// Serve a did:web document for this domain
    #[arg(long)]
    did_web_domain: Option<String>,
    /// Enable backups, pushing to this s3-compatible endpoint
    ///
    /// for virtual-hosted style buckets like tigris, include the bucket in the
    /// hostname: `--backup-endpoint https://constellation.t3.storage.dev`
    #[arg(long)]
    backup_endpoint: Option<String>,
    /// Bucket name for backups
    ///
    /// only for path-style buckets (minio, localstack). see --backup-endpoint.
    #[arg(long, requires = "backup_endpoint")]
    backup_bucket: Option<String>,
    /// Prefix within the bucket
    #[arg(long, requires = "backup_endpoint", default_value = "")]
    backup_prefix: String,
    /// How often to push a backup, eg. `6h`
    ///
    /// waits from the end of the previous backup
    #[arg(
        long,
        requires = "backup_endpoint",
        default_value = "8h",
        value_parser = parse_human_duration
    )]
    backup_interval: humantime::Duration,
    /// Delay before first backup (default: one --backup-interval)
    #[arg(long, requires = "backup_endpoint")]
    backup_initial_delay: Option<humantime::Duration>,
    /// Retain N-most-recent backups after a successful new backup
    #[arg(long, requires = "backup_endpoint")]
    backup_retain: Option<NonZeroUsize>,
    /// Local checkpoint dir (default: `<data>/backup-checkpoint`)
    ///
    /// Checkpoints on the same filesystem are cheap hard-links. Costs minimal
    /// extra disk usage while a backup is in flight on unix (see eat-rocks).
    #[arg(long, requires = "backup_endpoint")]
    backup_checkpoint_dir: Option<PathBuf>,
    /// Object storage secret access key
    #[arg(
        long,
        env = "AWS_ACCESS_KEY_ID",
        hide_env_values = true,
        requires = "backup_secret_access_key"
    )]
    backup_access_key_id: Option<String>,
    /// Object storage access key id
    #[arg(
        long,
        env = "AWS_SECRET_ACCESS_KEY",
        hide_env_values = true,
        requires = "backup_access_key_id"
    )]
    backup_secret_access_key: Option<String>,
    /// Saved jsonl from jetstream to use instead of a live subscription
    #[arg(short, long)]
    fixture: Option<PathBuf>,
    /// Don't change the database jetstream cursor when using a fixture
    #[arg(long, requires("fixture"))]
    fixture_preserve_cursor: bool,
    /// fix the constellation start date (funny previous bug oops)
    #[arg(long, action)]
    reset_db_start: bool,
    /// debugging: print the current jetstream cursor and exit
    #[arg(long, action)]
    print_cursor: bool,
    /// Only request these Jetstream collections; supports 'foo.bar.*' wildcards
    #[arg(long, value_delimiter = ',')]
    link_from_collections: Vec<String>,
    /// Drop commit events in a collection from a DID, as `<collection>:<did>` (repeatable, or comma-separated)
    #[arg(long, value_delimiter = ',')]
    exclude: Vec<Exclusion>,
    /// Size of rocksdb's block cache in MiB, which holds index blocks as well as data
    #[arg(long, default_value_t = 4096)]
    rocksdb_cache_mb: usize,
    /// enable rocksdb statistics
    #[arg(long)]
    rocksdb_statistics: bool,
}

#[derive(Debug, Clone, ValueEnum)]
enum StorageBackend {
    Memory,
    #[cfg(feature = "rocks")]
    Rocks,
}

fn parse_human_duration(s: &str) -> Result<humantime::Duration, String> {
    s.parse()
        .map_err(|e: humantime::DurationError| e.to_string())
}

fn jetstream_url(provided: &str) -> String {
    match provided {
        "us-east-1" => "wss://jetstream1.us-east.bsky.network/subscribe".into(),
        "us-east-2" => "wss://jetstream2.us-east.bsky.network/subscribe".into(),
        "us-west-1" => "wss://jetstream1.us-west.bsky.network/subscribe".into(),
        "us-west-2" => "wss://jetstream2.us-west.bsky.network/subscribe".into(),
        custom => custom.into(),
    }
}

fn main() -> Result<()> {
    // TODO: most of constellation still just stdout/err-prints
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

    #[cfg(feature = "rocks")]
    if args.print_cursor {
        let storage_dir = args.data.clone().unwrap_or("rocks.test".into());
        let mut store = RocksStorage::open_readonly(storage_dir, args.rocksdb_cache_mb)?;
        if let Some(cursor) = store.get_cursor()? {
            println!("cursor: {cursor}");
        } else {
            println!("[no cursor]");
        }
        return Ok(());
    }

    println!("starting with storage backend: {:?}...", args.backend);

    let fixture = args.fixture;
    let fixture_preserve_cursor = args.fixture_preserve_cursor;
    if let Some(ref p) = fixture {
        println!("using fixture at {p:?}, preserving cursor? {fixture_preserve_cursor:?}...");
    }

    let stream = jetstream_url(&args.jetstream);
    println!("using jetstream server {stream:?}...",);

    let bind = args.bind;
    let metrics_bind = args.bind_metrics;

    let collect_metrics = args.collect_metrics;
    let stay_alive = CancellationToken::new();
    let link_from_collections = args.link_from_collections;
    let exclusions = args.exclude;

    match args.backend {
        StorageBackend::Memory => run(
            MemStorage::new(),
            fixture,
            fixture_preserve_cursor,
            None,
            args.did_web_domain,
            stream,
            bind,
            metrics_bind,
            collect_metrics,
            stay_alive,
            link_from_collections,
            exclusions,
        ),
        #[cfg(feature = "rocks")]
        StorageBackend::Rocks => {
            let storage_dir = args.data.clone().unwrap_or("rocks.test".into());
            println!("starting rocksdb...");
            let mut rocks =
                RocksStorage::new(&storage_dir, args.rocksdb_cache_mb, args.rocksdb_statistics)?;
            if let Some(ref endpoint) = args.backup_endpoint {
                let checkpoint_dir = args
                    .backup_checkpoint_dir
                    .clone()
                    .unwrap_or_else(|| rocks_backup::default_checkpoint_dir(&storage_dir));
                let keys = match (&args.backup_access_key_id, &args.backup_secret_access_key) {
                    (Some(key_id), Some(secret)) => Some((key_id.as_str(), secret.as_str())),
                    (None, None) => None,
                    _ => unreachable!("clap `requires` ensures both or neither"),
                };
                let config = rocks_backup::BackupConfig {
                    store: rocks_backup::s3_store(endpoint, args.backup_bucket.as_deref(), keys)?,
                    prefix: args.backup_prefix.clone(),
                    checkpoint_dir,
                    interval: args.backup_interval.into(),
                    initial_delay: args.backup_initial_delay.map(Into::into),
                    retain: args.backup_retain,
                };
                println!(
                    "backups on: {endpoint:?}, prefix {:?}, every {}, retaining {:?}, checkpoint dir {:?}",
                    config.prefix, args.backup_interval, config.retain, config.checkpoint_dir,
                );
                rocks.start_backup(config, stay_alive.clone())?;
            }
            println!("rocks ready.");
            std::thread::scope(|s| {
                if args.reset_db_start {
                    let res = rocks.reset_start();
                    eprintln!("reset start finished: {res:?}");
                }
                s.spawn(|| {
                    let r = run(
                        rocks,
                        fixture,
                        fixture_preserve_cursor,
                        args.data,
                        args.did_web_domain,
                        stream,
                        bind,
                        metrics_bind,
                        collect_metrics,
                        stay_alive,
                        link_from_collections,
                        exclusions,
                    );
                    eprintln!("run finished: {r:?}");
                    r
                });
            });
            Ok(())
        }
    }
}

#[allow(clippy::too_many_lines)]
#[allow(clippy::too_many_arguments)]
fn run(
    mut storage: impl LinkStorage,
    fixture: Option<PathBuf>,
    fixture_preserve_cursor: bool,
    data_dir: Option<PathBuf>,
    did_web_domain: Option<String>,
    stream: String,
    bind: SocketAddr,
    metrics_bind: SocketAddr,
    collect_metrics: bool,
    stay_alive: CancellationToken,
    link_from_collections: Vec<String>,
    exclusions: Vec<Exclusion>,
) -> Result<()> {
    ctrlc::set_handler({
        let mut desperation: u8 = 0;
        let stay_alive = stay_alive.clone();
        move || match desperation {
            0 => {
                println!("ok, shutting down...");
                stay_alive.cancel();
                desperation += 1;
            }
            1.. => panic!("fine, panicking!"),
        }
    })?;

    // Install metrics server only if requested
    if collect_metrics {
        install_metrics_server(metrics_bind)?;
    }

    let qsize = Arc::new(AtomicU32::new(0));

    thread::scope(|s| {
        let readable = storage.to_readable();

        s.spawn({
            let qsize = qsize.clone();
            let stay_alive = stay_alive.clone();
            let staying_alive = stay_alive.clone();
            move || {
                if let Err(e) = consume(
                    storage,
                    qsize,
                    fixture,
                    fixture_preserve_cursor,
                    stream,
                    staying_alive,
                    link_from_collections,
                    exclusions,
                ) {
                    eprintln!("jetstream finished with error: {e}");
                }
                stay_alive.drop_guard();
            }
        });

        s.spawn({
            let readable = readable.clone();
            let stay_alive = stay_alive.clone();
            let staying_alive = stay_alive.clone();
            || {
                runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .max_blocking_threads(2)
                    .enable_all()
                    .build()
                    .expect("axum startup")
                    .block_on(serve(readable, bind, did_web_domain, staying_alive))
                    .unwrap();
                stay_alive.drop_guard();
            }
        });

        // only spawn monitoring thread if the metrics server is running
        if collect_metrics {
            s.spawn(move || { // monitor thread
                let stay_alive = stay_alive.clone();
                let check_alive = stay_alive.clone();

                let process_collector = metrics_process::Collector::default();
                if let Some(ref p) = data_dir {
                    if let Err(e) = fs4::available_space(p) {
                        eprintln!("fs4 failed to get available space. may not be supported here? space metrics may be absent. e: {e:?}");
                    } else {
                        println!("disk space monitoring should work, watching at {p:?}");
                    }
                }

                'monitor: loop {
                    match readable.get_stats() {
                        Ok(StorageStats { dids, targetables, linking_records, .. }) => {
                            metrics::gauge!("storage.stats.dids").set(dids as f64);
                            metrics::gauge!("storage.stats.targetables").set(targetables as f64);
                            metrics::gauge!("storage.stats.linking_records").set(linking_records as f64);
                        }
                        Err(e) => eprintln!("failed to get stats: {e:?}"),
                    }

                    process_collector.collect();
                    if let Some(ref p) = data_dir {
                        if let Ok(avail) = fs4::available_space(p) {
                            metrics::gauge!("storage.available").set(avail as f64);
                        }
                        if let Ok(free) = fs4::free_space(p) {
                            metrics::gauge!("storage.free").set(free as f64);
                        }
                    }
                    let wait = time::Instant::now();
                    while wait.elapsed() < MONITOR_INTERVAL {
                        thread::sleep(time::Duration::from_millis(100));
                        if check_alive.is_cancelled() {
                            break 'monitor
                        }
                    }
                }
                stay_alive.drop_guard();
                });
        }
    });

    println!("byeeee");

    Ok(())
}

const SECONDS_BUCKETS: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
    5.0, 10.0, 30.0, 60.0,
];
const BYTES_BUCKETS: &[f64] = &[
    256.0, 1024.0, 4096.0, 16384.0, 65536.0, 262144.0, 1048576.0, 4194304.0,
];
const COUNT_BUCKETS: &[f64] = &[
    0.0,
    1.0,
    10.0,
    100.0,
    1_000.0,
    10_000.0,
    100_000.0,
    1_000_000.0,
    10_000_000.0,
];

/// real buckets (labels from collections, origin, ua get only summaries)
const BUCKETED_HISTOGRAMS: &[(&str, &[f64])] = &[
    ("storage_rocksdb_linkers_count_seconds", SECONDS_BUCKETS),
    ("storage_rocksdb_read_seconds", SECONDS_BUCKETS),
    ("storage_rocksdb_action_seconds", SECONDS_BUCKETS),
    ("storage_rocksdb_delete_account_ops", COUNT_BUCKETS),
    ("jetstream_read_bytes_decompressed", BYTES_BUCKETS),
    ("jetstream_events_queued", COUNT_BUCKETS),
];

fn install_metrics_server(metrics_bind: SocketAddr) -> Result<()> {
    println!("installing metrics server...");
    #[expect(
        deprecated,
        reason = "would change counters to _total suffix, needs dash updates"
    )]
    let mut builder = PrometheusBuilder::new()
        .idle_timeout(
            metrics_util::MetricKindMask::ALL,
            Some(time::Duration::from_secs(900)), // 15 min
        )
        .set_quantiles(&[0.5, 0.9, 0.99, 1.0])?
        .set_bucket_duration(time::Duration::from_secs(30))?
        .set_bucket_count(NonZero::new(10).unwrap()) // count * duration = 5 mins. stuff doesn't happen that fast here.
        .set_enable_unit_suffix(true);
    for (name, buckets) in BUCKETED_HISTOGRAMS {
        builder = builder.set_buckets_for_metric(Matcher::Full(name.to_string()), buckets)?;
    }
    builder.with_http_listener(metrics_bind).install()?;
    describe_metrics();
    println!("metrics server installed! listening at {metrics_bind:?}");
    Ok(())
}

fn describe_metrics() {
    metrics_process::Collector::default().describe();
    describe_gauge!(
        "storage_available",
        Unit::Bytes,
        "available to be allocated"
    );
    describe_gauge!("storage_free", Unit::Bytes, "unused bytes in filesystem");
    describe_counter!(
        "jetstream_connnect",
        Unit::Count,
        "attempts to connect to a jetstream server"
    );
    describe_counter!(
        "jetstream_read",
        Unit::Count,
        "attempts to read an event from jetstream"
    );
    describe_counter!(
        "jetstream_read_fail",
        Unit::Count,
        "failures to read events from jetstream"
    );
    describe_counter!(
        "jetstream_read_bytes",
        Unit::Bytes,
        "total received message bytes from jetstream"
    );
    describe_counter!(
        "jetstream_read_bytes_decompressed",
        Unit::Bytes,
        "total decompressed message bytes from jetstream"
    );
    describe_histogram!(
        "jetstream_read_bytes_decompressed",
        Unit::Bytes,
        "decompressed size of jetstream messages"
    );
    describe_counter!(
        "jetstream_events",
        Unit::Count,
        "valid json messages received"
    );
    describe_histogram!(
        "jetstream_events_queued",
        Unit::Count,
        "event messages waiting in queue"
    );
    describe_gauge!(
        "jetstream_cursor_age",
        Unit::Microseconds,
        "microseconds between our clock and the jetstream event's time_us"
    );
    describe_counter!(
        "consumer_events_non_actionable",
        Unit::Count,
        "count of non-actionable events"
    );
    describe_counter!(
        "consumer_events_excluded",
        Unit::Count,
        "commit events dropped by an --exclude (collection, did)"
    );
    describe_gauge!(
        "consumer_in_flight_seconds",
        Unit::Seconds,
        "how long the event being written right now has been running, sampled every second"
    );
    describe_counter!(
        "consumer_events_actionable",
        Unit::Count,
        "count of action by type. *all* atproto record delete events are included"
    );
    describe_counter!(
        "consumer_events_actionable_links",
        Unit::Count,
        "total links encountered"
    );
    describe_histogram!(
        "consumer_events_actionable_links",
        Unit::Count,
        "number of links per message"
    );
    #[cfg(feature = "rocks")]
    {
        describe_histogram!(
            "storage_rocksdb_read_seconds",
            Unit::Seconds,
            "duration of the read stage of actions"
        );
        describe_histogram!(
            "storage_rocksdb_action_seconds",
            Unit::Seconds,
            "duration of read + write of actions"
        );
        describe_counter!(
            "storage_rocksdb_batch_ops_total",
            Unit::Count,
            "total batched operations from actions"
        );
        describe_histogram!(
            "storage_rocksdb_delete_account_ops",
            Unit::Count,
            "total batched ops for account deletions"
        );
        describe_counter!(
            "storage_rocksdb_merge_decode_failures_total",
            Unit::Count,
            "target linker merges that hit undecodable values or operands"
        );
        describe_histogram!(
            "storage_rocksdb_linkers_count_seconds",
            Unit::Seconds,
            "duration of a count read of one target's linkers list (get + walk), by op"
        );
        describe_counter!(
            "storage_rocksdb_linkers_walk_errors_total",
            Unit::Count,
            "stored linkers lists that could not be walked, by kind"
        );
        describe_counter!(
            "backup_pushes_total",
            Unit::Count,
            "backup rounds (checkpoint + push), by result"
        );
        describe_counter!(
            "backup_uploaded_bytes_total",
            Unit::Bytes,
            "bytes uploaded by backup pushes (excludes files reused from earlier backups)"
        );
        describe_gauge!(
            "backup_last_success_unix",
            Unit::Seconds,
            "unix time of the last successful backup push"
        );
        describe_gauge!(
            "backup_last_push_seconds",
            Unit::Seconds,
            "duration of the last successful backup push"
        );
        describe_gauge!(
            "backup_last_peak_orphaned_bytes",
            Unit::Bytes,
            "most disk held by checkpoint ssts that rocks had already deleted, during the last successful push"
        );
    }
}

#[cfg(test)]
mod tests {
    use constellation::consumer::get_actionable;
    use constellation::storage::{LinkReader, LinkStorage, MemStorage};

    #[test]
    fn test_create_like_integrated() {
        let mut storage = MemStorage::new();

        let rec = r#"{
            "did":"did:plc:icprmty6ticzracr5urz4uum",
            "time_us":1736448492661668,
            "kind":"commit",
            "commit":{"rev":"3lfddpt5qa62c","operation":"create","collection":"app.bsky.feed.like","rkey":"3lfddpt5djw2c","record":{
                "$type":"app.bsky.feed.like",
                "createdAt":"2025-01-09T18:48:10.412Z",
                "subject":{"cid":"bafyreihazf62qvmusup55ojhkzwbmzee6rxtsug3e6eg33mnjrgthxvozu","uri":"at://did:plc:lphckw3dz4mnh3ogmfpdgt6z/app.bsky.feed.post/3lfdau5f7wk23"}
            },
            "cid":"bafyreidgcs2id7nsbp6co42ind2wcig3riwcvypwan6xdywyfqklovhdjq"}
        }"#.parse().unwrap();
        let (action, ts) = get_actionable(&rec).unwrap();
        storage.push(&action, ts).unwrap();
        assert_eq!(
            storage
                .get_count(
                    "at://did:plc:lphckw3dz4mnh3ogmfpdgt6z/app.bsky.feed.post/3lfdau5f7wk23",
                    "app.bsky.feed.like",
                    ".subject.uri"
                )
                .unwrap(),
            1
        );
    }
}
