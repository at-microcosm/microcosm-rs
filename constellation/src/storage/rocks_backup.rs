//! back up rocksdb to object storage (eat-rocks)
//!
//! eat-rocks pushes a rocksdb [checkpoint](https://github.com/facebook/rocksdb/wiki/Checkpoints),
//! which we're responsible for creating.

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
    #[error("io: {0}")]
    Io(#[source] std::io::Error),

    #[error("rocksdb checkpoint: {0}")]
    Checkpoint(#[source] rocksdb::Error),

    #[error("checkpoint task: {0}")]
    Join(#[from] tokio::task::JoinError),

    #[error("eat-rocks push: {0}")]
    Push(#[from] eat_rocks::push::PushError),
}

#[derive(Debug, thiserror::Error)]
pub enum BackupSetupError {
    #[error(
        "checkpoint dir {} contains, and would delete, the db ({})",
        checkpoint_dir.display(),
        db_dir.display()
    )]
    CheckpointContainsDb {
        checkpoint_dir: PathBuf,
        db_dir: PathBuf,
    },

    #[error("backup object store: {0}")]
    Store(#[source] object_store::Error),

    #[error("{}: {source}", path.display())]
    Stat {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

pub struct BackupConfig {
    pub store: Arc<dyn ObjectStore>,
    /// prefix in bucket
    pub prefix: String,
    /// where to keep the rocksdb checkpoint
    ///
    /// generally you'll want this on the same filesystem as the database, so
    /// rocks can just mostly hard-link existing files instead of copying.
    pub checkpoint_dir: PathBuf,
    /// how often to make new backups
    pub interval: Duration,
    /// time until first backup (default: `interval`)
    pub initial_delay: Option<Duration>,
    /// retain N newest after successful new backup
    pub retain: Option<NonZeroUsize>,
}

/// helper for s3-compatible object storage
///
/// path-style requests if `bucket` is present, else bucket must be in the
/// endpoint's hostname. if `keys` are absent, requests are unsigned (which is
/// likely a dangerous misconfig for push)
pub fn s3_store(
    endpoint: &str,
    bucket: Option<&str>,
    keys: Option<(&str, &str)>,
) -> Result<Arc<dyn ObjectStore>, BackupSetupError> {
    use object_store::aws::AmazonS3Builder;

    let mut builder = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_bucket_name(bucket.unwrap_or("_")) // still required by object_store for hostname buckets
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

/// refuse a checkpoint dir that is the db dir or one of its parents
///
/// avoids accidentally deleting the whole db heh
///
/// we resolve symlinks in this check
pub fn check_checkpoint_dir(db_dir: &Path, checkpoint_dir: &Path) -> Result<(), BackupSetupError> {
    let canonical = |path: &Path| {
        path.canonicalize()
            .map_err(|source| BackupSetupError::Stat {
                path: path.to_path_buf(),
                source,
            })
    };
    let db_dir = canonical(db_dir)?;
    let checkpoint_dir = match checkpoint_dir.canonicalize() {
        Ok(existing) => existing,
        // usually not created yet but its parent must exist
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let (Some(parent), Some(name)) = (checkpoint_dir.parent(), checkpoint_dir.file_name())
            else {
                return Err(BackupSetupError::Stat {
                    path: checkpoint_dir.to_path_buf(),
                    source: e,
                });
            };
            let parent = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            canonical(parent)?.join(name)
        }
        Err(source) => {
            return Err(BackupSetupError::Stat {
                path: checkpoint_dir.to_path_buf(),
                source,
            })
        }
    };
    // checks component-wise (folder splits do the right thing)
    if db_dir.starts_with(&checkpoint_dir) {
        return Err(BackupSetupError::CheckpointContainsDb {
            checkpoint_dir,
            db_dir,
        });
    }
    Ok(())
}

/// checkpoint dir (inside the db by default)
pub fn default_checkpoint_dir(db_dir: &Path) -> PathBuf {
    db_dir.join("backup-checkpoint")
}

/// backup loop (blocks, run in a thread)
pub fn run_backup_loop(db: Arc<Db>, config: BackupConfig, cancel: CancellationToken) {
    // eat-rocks is async but we give it its own runtime, partly bc the push
    // future is annoying and current-thread makes that easier.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build backup runtime");
    let checkpoint_dir = config.checkpoint_dir.clone();
    rt.block_on(backup_loop(db, config, cancel));
    drop(rt); // to wait for blocking tasks
    clean_up_checkpoint_dir(&checkpoint_dir, "exit");
}

/// delete the checkpoint dir, if it exists
///
/// blocking
fn remove_checkpoint_dir(dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn clean_up_checkpoint_dir(dir: &Path, when: &str) {
    if let Err(e) = remove_checkpoint_dir(dir) {
        error!(error = %e, dir = %dir.display(), when, "backup: failed to clean up checkpoint dir");
    }
}

async fn backup_loop(db: Arc<Db>, config: BackupConfig, cancel: CancellationToken) {
    clean_up_checkpoint_dir(&config.checkpoint_dir, "startup");

    let first_delay = config.initial_delay.unwrap_or(config.interval);
    info!(?first_delay, interval = ?config.interval, "backup: first backup scheduled");
    if cancel
        .run_until_cancelled(tokio::time::sleep(first_delay))
        .await
        .is_none()
    {
        return;
    }

    loop {
        info!("backup: starting");

        let Some(result) = cancel.run_until_cancelled(backup_once(&db, &config)).await else {
            info!("backup: shutdown during backup, abandoning");
            return;
        };

        match result {
            Ok(outcome) => {
                metrics::counter!("backup_pushes_total", "result" => "ok").increment(1);
                metrics::counter!("backup_uploaded_bytes_total").increment(outcome.uploaded_bytes);
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("we are after unix epoch")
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
                    "backup: finished"
                );
            }
            Err(e) => {
                metrics::counter!("backup_pushes_total", "result" => "fail").increment(1);
                error!(
                    error = %e,
                    interval = ?config.interval,
                    "backup: failed. retrying next interval"
                );
                clean_up_checkpoint_dir(&config.checkpoint_dir, "failure");
            }
        }

        // actual freq is higher than interval, bc we don't schedule next until
        // the prev completes (prevents overlap)
        info!(next_in = ?config.interval, "backup: scheduled next");
        if cancel
            .run_until_cancelled(tokio::time::sleep(config.interval))
            .await
            .is_none()
        {
            return;
        }
    }
}

/// checkpoint and upload
async fn backup_once(
    db: &Arc<Db>,
    config: &BackupConfig,
) -> Result<eat_rocks::PushOutcome, BackupError> {
    // clean up from any possible previous failed backup

    // make sure the dir does not exist yet, rocks wants to make it itself
    remove_checkpoint_dir(&config.checkpoint_dir).map_err(BackupError::Io)?;

    let db = db.clone();
    let dir = config.checkpoint_dir.clone();
    tokio::task::spawn_blocking(move || {
        rocksdb::checkpoint::Checkpoint::new(&db)
            .and_then(|checkpoint| checkpoint.create_checkpoint(&dir))
    })
    .await?
    .map_err(BackupError::Checkpoint)?;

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

        backup_once(&db, &config).await.unwrap();
        assert!(!config.checkpoint_dir.exists(), "checkpoint dir consumed");

        // leftovers from a failed round get cleared before the next checkpoint
        std::fs::create_dir(&config.checkpoint_dir).unwrap();
        std::fs::write(config.checkpoint_dir.join("leftover"), b"x").unwrap();
        backup_once(&db, &config).await.unwrap();
    }

    /// leftovers from a killed run are gone at startup, before any delay
    #[test]
    fn backup_loop_cleans_up_leftovers_at_startup() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open_default(dir.path().join("db")).unwrap());
        let checkpoint_dir = dir.path().join("checkpoint");
        std::fs::create_dir(&checkpoint_dir).unwrap();
        std::fs::write(checkpoint_dir.join("leftover"), b"x").unwrap();

        let config = BackupConfig {
            store: Arc::new(InMemory::new()),
            prefix: "test".into(),
            checkpoint_dir: checkpoint_dir.clone(),
            interval: Duration::from_secs(3600),
            initial_delay: None,
            retain: None,
        };
        // already cancelled: the loop cleans up, then exits during the first delay
        let cancel = CancellationToken::new();
        cancel.cancel();
        run_backup_loop(db, config, cancel);
        assert!(!checkpoint_dir.exists());
    }

    #[test]
    fn checkpoint_dir_must_not_contain_the_db() {
        let dir = tempfile::tempdir().unwrap();
        let db_dir = dir.path().join("db");
        std::fs::create_dir(&db_dir).unwrap();

        // inside the db (the default) or beside it: fine
        check_checkpoint_dir(&db_dir, &default_checkpoint_dir(&db_dir)).unwrap();
        check_checkpoint_dir(&db_dir, &dir.path().join("checkpoint")).unwrap();
        check_checkpoint_dir(&db_dir, &dir.path().join("db-checkpoint")).unwrap();

        // the db itself, another spelling of it, or a parent: refused
        for bad in [db_dir.clone(), db_dir.join("."), dir.path().to_path_buf()] {
            assert!(
                matches!(
                    check_checkpoint_dir(&db_dir, &bad),
                    Err(BackupSetupError::CheckpointContainsDb { .. })
                ),
                "{bad:?} should be refused"
            );
        }
    }
}
