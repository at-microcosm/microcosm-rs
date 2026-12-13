//! periodic rocksdb backups to object storage, via eat-rocks
//!
//! every `interval`: make a rocks [checkpoint] (cheap hard links when the
//! checkpoint dir is on the same filesystem as the db), push it as a new
//! BackupEngine-compatible backup with eat-rocks, and consume the checkpoint
//! dir as the upload completes.
//!
//! a failed round is logged + counted and retried after the next interval; the
//! loop only ends on shutdown. checkpoint leftovers from a failed round are
//! deleted at the start of the next one (a partly-consumed checkpoint can't
//! resume).
//!
//! [checkpoint]: https://github.com/facebook/rocksdb/wiki/Checkpoints

use object_store::ObjectStore;
use rocksdb::{DBWithThreadMode, MultiThreaded};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

type Db = DBWithThreadMode<MultiThreaded>;

#[derive(Debug, thiserror::Error)]
pub enum BackupError {
    #[error("{}: {source}", path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("rocksdb checkpoint: {0}")]
    Checkpoint(#[source] rocksdb::Error),

    #[error("checkpoint task: {0}")]
    Join(#[from] tokio::task::JoinError),

    #[error("eat-rocks push: {0}")]
    Push(#[from] eat_rocks::push::PushError),
}

#[derive(Debug, thiserror::Error)]
pub enum BackupSetupError {
    #[error("backup object store: {0}")]
    Store(#[source] object_store::Error),

    #[error("{}: {source}", path.display())]
    Stat {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error(
        "backup checkpoint dir {} is not on the same filesystem as the db at {}: \
        checkpoints would copy every sst instead of hard-linking it",
        checkpoint_dir.display(),
        db_dir.display()
    )]
    DifferentFilesystem {
        checkpoint_dir: PathBuf,
        db_dir: PathBuf,
    },
}

pub struct BackupConfig {
    pub store: Arc<dyn ObjectStore>,
    /// prefix within the bucket (path to the backup root)
    pub prefix: String,
    /// staging dir for the local checkpoint; must be on the same filesystem as
    /// the db so checkpointing can hard-link ssts instead of copying them
    pub checkpoint_dir: PathBuf,
    pub interval: Duration,
    /// delay before the first backup; default: one full `interval`
    pub initial_delay: Option<Duration>,
    /// keep only the newest N backups after a successful push
    pub retain: Option<NonZeroUsize>,
}

/// An s3-compatible object store for backups
///
/// With a `bucket`, requests are path-style. Without one, the bucket must be in
/// the endpoint's hostname (virtual-hosted style, eg. tigris). Without `keys`,
/// requests are unsigned.
pub fn s3_store(
    endpoint: &str,
    bucket: Option<&str>,
    keys: Option<(&str, &str)>,
) -> Result<Arc<dyn ObjectStore>, BackupSetupError> {
    use object_store::aws::AmazonS3Builder;

    // a placeholder bucket name is still required for virtual-hosted style
    let mut builder = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_bucket_name(bucket.unwrap_or("_"))
        .with_allow_http(true)
        .with_virtual_hosted_style_request(bucket.is_none());

    builder = match keys {
        Some((key_id, secret)) => builder
            .with_access_key_id(key_id)
            .with_secret_access_key(secret),
        None => builder.with_skip_signature(true),
    };

    Ok(Arc::new(builder.build().map_err(BackupSetupError::Store)?))
}

/// The default checkpoint staging dir: a sibling of the db dir
pub fn default_checkpoint_dir(db_dir: &Path) -> PathBuf {
    // `file_name` ignores a trailing slash, so `/mnt/x/index/` -> `index`
    let name = db_dir
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "db".to_string());
    db_dir.with_file_name(format!("{name}-backup-checkpoint"))
}

/// Refuse a checkpoint dir on a different filesystem from the db
///
/// rocks silently falls back to copying files when it can't hard-link them,
/// which for a big db means filling the disk with a full copy.
pub fn check_same_filesystem(db_dir: &Path, checkpoint_dir: &Path) -> Result<(), BackupSetupError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        // rocks creates the checkpoint dir itself, so check where it will go
        let parent = match checkpoint_dir.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let dev = |path: &Path| {
            std::fs::metadata(path)
                .map(|m| m.dev())
                .map_err(|source| BackupSetupError::Stat {
                    path: path.to_path_buf(),
                    source,
                })
        };
        if dev(db_dir)? != dev(parent)? {
            return Err(BackupSetupError::DifferentFilesystem {
                checkpoint_dir: checkpoint_dir.to_path_buf(),
                db_dir: db_dir.to_path_buf(),
            });
        }
    }
    Ok(())
}

/// backup task entry point: runs until `cancel`
///
/// blocking: builds its own current-thread runtime on the calling thread.
pub fn run_backup_loop(db: Arc<Db>, config: BackupConfig, cancel: CancellationToken) {
    // own runtime: keeps checkpoint + upload i/o off the server's runtime, and
    // eat-rocks' push future isn't easily spawnable as Send + 'static
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build backup runtime");
    rt.block_on(loop_until_cancelled(db, config, cancel));
}

async fn loop_until_cancelled(db: Arc<Db>, config: BackupConfig, cancel: CancellationToken) {
    // by default the first backup waits a full interval: startup is already
    // the db's heaviest moment, and a crash-looping process shouldn't push a
    // backup on every restart
    let first_delay = config.initial_delay.unwrap_or(config.interval);
    info!(?first_delay, interval = ?config.interval, "backups: first backup scheduled");
    if cancel
        .run_until_cancelled(tokio::time::sleep(first_delay))
        .await
        .is_none()
    {
        return;
    }

    loop {
        info!("backups: starting backup round");
        // abandoning a round mid-push on shutdown can orphan in-progress
        // multipart uploads (s3-side lifecycle cleanup) and leaves the
        // checkpoint dir behind for the next round to delete
        let Some(result) = cancel.run_until_cancelled(backup_once(&db, &config)).await else {
            info!("backups: shutdown during backup round; abandoning it");
            return;
        };

        match result {
            Ok(outcome) => {
                metrics::counter!("backup_pushes_total", "result" => "ok").increment(1);
                metrics::counter!("backup_uploaded_bytes_total").increment(outcome.uploaded_bytes);
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("system clock is set before the unix epoch")
                    .as_secs();
                metrics::gauge!("backup_last_success_unix").set(now as f64);
                metrics::gauge!("backup_last_push_seconds").set(outcome.elapsed.as_secs_f64());
                if let Some(peak) = outcome.peak_orphaned_bytes {
                    metrics::gauge!("backup_last_peak_orphaned_bytes").set(peak as f64);
                }
                info!(
                    backup_id = outcome.backup_id,
                    total_files = outcome.total_files,
                    uploaded_files = outcome.uploaded_files,
                    uploaded_bytes = outcome.uploaded_bytes,
                    reused_files = outcome.reused_files,
                    reused_bytes = outcome.reused_bytes,
                    removed = ?outcome.removed,
                    peak_orphaned_bytes = ?outcome.peak_orphaned_bytes,
                    elapsed = ?outcome.elapsed,
                    "backups: pushed backup"
                );
            }
            Err(e) => {
                metrics::counter!("backup_pushes_total", "result" => "fail").increment(1);
                error!(
                    error = %e,
                    interval = ?config.interval,
                    "backups: backup round failed; retrying next interval"
                );
            }
        }

        // the interval runs from the end of a round, so rounds never overlap
        // or run back-to-back, however long a push takes
        info!(next_in = ?config.interval, "backups: next backup scheduled");
        if cancel
            .run_until_cancelled(tokio::time::sleep(config.interval))
            .await
            .is_none()
        {
            return;
        }
    }
}

/// one checkpoint + push round
async fn backup_once(
    db: &Arc<Db>,
    config: &BackupConfig,
) -> Result<eat_rocks::PushOutcome, BackupError> {
    let io = |source: std::io::Error| BackupError::Io {
        path: config.checkpoint_dir.clone(),
        source,
    };

    // start clean: leftovers of a crashed/failed round are unusable. no
    // create_dir_all here: rocksdb creates the checkpoint dir itself and
    // refuses an existing one. its parent must exist, though.
    match tokio::fs::remove_dir_all(&config.checkpoint_dir).await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io(e)),
    }

    // checkpoint creation is sync rocksdb ffi
    let db = db.clone();
    let dir = config.checkpoint_dir.clone();
    tokio::task::spawn_blocking(move || {
        rocksdb::checkpoint::Checkpoint::new(&db)
            .and_then(|checkpoint| checkpoint.create_checkpoint(&dir))
    })
    .await?
    .map_err(BackupError::Checkpoint)?;

    // boxed with a local lifetime: eat-rocks' push future holds closures
    // returning async blocks across awaits, which rustc can infer as
    // not-general-enough when the enclosing future must be 'static
    let push = Box::pin(eat_rocks::push(
        config.store.clone(),
        &config.prefix,
        &config.checkpoint_dir,
        eat_rocks::PushOptions {
            consume_checkpoint: true,
            retain: config.retain,
            ..Default::default()
        },
    ));
    Ok(push.await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    /// a real checkpoint + push round against an in-memory store (rocksdb
    /// insists on creating the checkpoint dir itself -- this catches
    /// over-eager pre-creation)
    #[tokio::test]
    async fn backup_once_checkpoints_and_pushes() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open_default(dir.path().join("db")).unwrap());
        db.put(b"k", b"v").unwrap();

        let config = BackupConfig {
            store: Arc::new(InMemory::new()),
            prefix: "test".into(),
            checkpoint_dir: dir.path().join("checkpoint"),
            interval: Duration::from_secs(3600),
            initial_delay: None,
            retain: None,
        };

        let outcome = backup_once(&db, &config).await.unwrap();
        assert_eq!(outcome.backup_id, 1);
        assert!(!config.checkpoint_dir.exists(), "checkpoint dir consumed");

        // and a second round works against the same dirs (cleanup covers it)
        let second = backup_once(&db, &config).await.unwrap();
        assert_eq!(second.backup_id, 2);
    }

    #[test]
    fn default_checkpoint_dir_is_a_sibling() {
        assert_eq!(
            default_checkpoint_dir(Path::new("/mnt/constellation/constellation-index/")),
            PathBuf::from("/mnt/constellation/constellation-index-backup-checkpoint")
        );
        assert_eq!(
            default_checkpoint_dir(Path::new("rocks.test")),
            PathBuf::from("rocks.test-backup-checkpoint")
        );
    }

    #[test]
    fn same_filesystem_check_accepts_a_sibling() {
        let dir = tempfile::tempdir().unwrap();
        let db_dir = dir.path().join("db");
        std::fs::create_dir(&db_dir).unwrap();
        check_same_filesystem(&db_dir, &default_checkpoint_dir(&db_dir)).unwrap();
    }
}
