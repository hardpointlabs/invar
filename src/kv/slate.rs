//! kv: vendor-neutral abstraction over a transactional LSM-tree key/value
//! store, backed by [SlateDB](https://github.com/slatedb/slatedb).
//!
//! This is the Rust counterpart of the Go `kv` package's SlateDB backend
//! (`kv/slate.go`). SlateDB stores the metadata byte natively and supports
//! per-key TTLs, so values are encoded simply as `[meta][value]` (see
//! `encode_value`/`decode_value`), with the expiry managed by SlateDB
//! itself rather than an embedded timestamp (contrast the Fjall backend,
//! `src/fjall.rs`).
//!
//! Transactions use SlateDB's snapshot isolation; write-write conflicts
//! surface as [`Error::Conflict`].

use async_trait::async_trait;
use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCacheBuilder, HybridCachePolicy,
    PsyncIoEngineConfig,
};
use slatedb::compactor::Compactor;
use slatedb::config::{CompactorOptions, PutOptions, ScanOptions, Settings, Ttl};
use slatedb::db_cache::foyer_hybrid::FoyerHybridCache;
use slatedb::db_cache::{CachedEntry, DbCache};
use slatedb::object_store::aws;
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;
use slatedb::{
    CloseReason, CompactorBuilder, Db, DbIterator, DbReader, DbStatus, DbTransaction,
    Error as SlateError, ErrorKind, IsolationLevel, IterationOrder,
};
use slatedb_common::metrics::MetricsRecorder;
use std::collections::{Bound, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::kv::{
    write_handle, AckLevel, AckState, Entry, Error, Item, KeyValueIterator, KeyValueStore, Tx,
    TxIsolation, WriteHandle,
};
use crate::metrics::MetricsRsRecorder;
use crate::time::{Clock, SlateClock, SystemClock};
use crate::usage::UsageReporter;

/// How long a commit at [`AckLevel::Durable`] waits to be confirmed durable
/// before it fails with [`Error::Timeout`] (RFC 0004).
const DURABLE_COMMIT_TIMEOUT: Duration = Duration::from_secs(1);

/// How often the store flushes its WAL while the acknowledgement level is
/// [`AckLevel::Durable`] and commits are waiting, so a durable commit waits
/// tens of milliseconds rather than a whole `SLATEDB_FLUSH_INTERVAL`.
const DURABLE_FLUSH_INTERVAL: Duration = Duration::from_millis(50);

/// Maps a SlateDB error to the kv abstraction's error space, mirroring the
/// Go backend: transaction conflicts surface as [`Error::Conflict`], fencing
/// as [`Error::Fenced`], everything else as [`Error::Undefined`].
fn map_slate_error(err: SlateError) -> Error {
    match err.kind() {
        ErrorKind::Transaction => Error::Conflict,
        ErrorKind::Closed(CloseReason::Fenced) => Error::Fenced,
        _ => Error::Undefined,
    }
}

/// Keep ~20% of the cache disk free for external FS operations;
/// for example, ZFS' metaslab allocator perf can start to degrade
/// beyond this threshold
const FREE_SPACE_HIGH_WATERMARK: f64 = 0.8;

/// Returns 80% of the space the cache can use on the filesystem containing
/// `path`: the free bytes, plus the bytes the cache's own files already take
/// up there. Counting its own files keeps the capacity the same across
/// restarts. Counting only free space, a cache that had filled up would be
/// sized at 80% of the ~20% left on the next start, and Foyer only recovers
/// the blocks that fit the new capacity.
/// Calls `statvfs(2)` on the path itself, or its parent if the path doesn't exist yet.
fn disk_capacity_bytes(path: &Path) -> Result<usize, Error> {
    let stat_path = if path.exists() {
        path.to_path_buf()
    } else {
        path.parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("/"))
    };
    let free = rustix::fs::statvfs(&stat_path)
        .map(|stat| stat.f_bavail.saturating_mul(stat.f_frsize))
        .expect("unable to call statvfs");
    let usable = free.saturating_add(allocated_bytes(path));
    Ok((usable as f64 * FREE_SPACE_HIGH_WATERMARK) as usize)
}

/// Bytes allocated on disk to the files directly in `dir` (0 if it doesn't
/// exist). Foyer's partition files are sparse until written, so this counts
/// allocated blocks, not file lengths.
fn allocated_bytes(dir: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .filter_map(|e| e.ok()?.metadata().ok())
        .filter(|m| m.is_file())
        .map(|m| m.blocks().saturating_mul(512))
        .fold(0, u64::saturating_add)
}

async fn build_foyer_cache(
    cache_path: &Path,
    mem_limit_mb: usize,
) -> Result<Arc<dyn DbCache>, Error> {
    let disk_capacity = disk_capacity_bytes(cache_path).expect("couldn't probe disk capacity");
    let mem_capacity = if mem_limit_mb == 0 { 16 } else { mem_limit_mb } * 1024 * 1024;
    let device = FsDeviceBuilder::new(cache_path)
        .with_capacity(disk_capacity)
        .build()
        .expect("couldn't build FsDevice");
    let cache = HybridCacheBuilder::new()
        .with_policy(HybridCachePolicy::WriteOnInsertion)
        .with_name("slatedb_block_cache")
        .memory(mem_capacity)
        .with_weighter(|_, v: &CachedEntry| v.size())
        .storage()
        .with_io_engine_config(PsyncIoEngineConfig::new())
        .with_engine_config(BlockEngineConfig::new(device))
        .build()
        .await
        .inspect_err(|e| tracing::error!(error=?e, "error building Foyer block cache"))
        .expect("cache build failed");
    Ok(Arc::new(FoyerHybridCache::new_with_cache(cache)) as Arc<dyn DbCache>)
}

/// Runs SlateDB's compactor for the store at `path` in `bucket_name`, with
/// the settings a writer would use, until `shutdown` resolves. For a store
/// whose writers run with no compactor of their own. Only one compactor can
/// be in charge of a store: starting one fences any other, writers' included.
pub async fn run_compactor(
    path: String,
    bucket_name: String,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), Error> {
    run_compactor_on(path, s3_store(bucket_name), shutdown).await
}

async fn run_compactor_on(
    path: String,
    store: Arc<dyn ObjectStore>,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), Error> {
    let settings = Settings::from_env_with_default("SLATEDB_", Settings::default())
        .expect("couldn't read settings");
    let Some(options) = settings.compactor_options.clone() else {
        tracing::error!("compaction is disabled in SlateDB's settings; not starting a compactor");
        return Err(Error::Undefined);
    };
    let compactor = standalone_compactor(&path, &store, &settings, options, &None);
    tokio::select! {
        result = compactor.run() => result.map_err(map_slate_error),
        _ = shutdown => compactor.stop().await.map_err(map_slate_error),
    }
}

/// Builds the compactor that `Db::build` would otherwise start itself, set
/// up the same way: SlateDB builds its embedded compactor from the database's
/// settings, so the settings it would have inherited are carried over here.
/// One difference remains: SlateDB's standalone compactor can't be given a
/// block cache, so SSTs it writes are read from the object store until they
/// are cached on first read.
fn standalone_compactor(
    path: &str,
    store: &Arc<dyn ObjectStore>,
    settings: &Settings,
    mut options: CompactorOptions,
    clock: &Option<Arc<dyn Clock>>,
) -> Compactor {
    options.metric_level = options.metric_level.or(Some(settings.metric_level));
    options.object_store_max_retries = options
        .object_store_max_retries
        .or(settings.object_store_max_retries);
    if let Some(worker) = options.worker.as_mut() {
        // The embedded worker writes SSTs in the database's format.
        worker.compression_codec = settings.compression_codec;
        worker.min_filter_keys = settings.min_filter_keys;
        worker.metric_level = worker.metric_level.or(Some(settings.metric_level));
        worker.object_store_max_retries = worker
            .object_store_max_retries
            .or(settings.object_store_max_retries);
    }
    let mut builder = CompactorBuilder::new(path.to_string(), store.clone())
        .with_options(options)
        .with_metrics_recorder(Arc::new(MetricsRsRecorder) as Arc<dyn MetricsRecorder>);
    if let Some(clock) = clock {
        builder = builder.with_system_clock(Arc::new(SlateClock(clock.clone())));
    }
    builder.build()
}

/// Cache namespace for a database, derived from its path. It must be stable
/// across restarts so the persisted Foyer cache is recovered on reopen, so this
/// uses FNV-1a rather than `DefaultHasher`, whose output isn't guaranteed stable.
fn db_cache_id(path: &str) -> u64 {
    path.bytes().fold(0xcbf29ce484222325, |h, b| {
        (h ^ b as u64).wrapping_mul(0x100000001b3)
    })
}

/// Options for opening a SlateDB-backed [`KeyValueStore`].
#[derive(Debug, Clone, Default)]
pub struct SlateDbOpts {
    pub path: String,
    pub bucket_name: String,
    /// Path for the Foyer on-disk block cache tier. Cache is disabled when `None`.
    pub cache_path: Option<PathBuf>,
    /// Memory limit for the Foyer in-memory cache tier, in MB. Defaults to 16 when 0.
    pub cache_mem_limit: usize,
    /// How long after the store opens its compactor starts. A process that
    /// exits sooner (a Lambda invocation, a one-off job) never starts
    /// compaction. `None` never starts it, for a store compacted by a separate
    /// process (see [`run_compactor`]). See `DeferredCompactor`.
    pub compactor_start_delay: Option<Duration>,
}

fn s3_store(bucket_name: String) -> Arc<dyn ObjectStore> {
    Arc::new(
        aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket_name)
            .build()
            .expect("couldn't create s3 client"),
    )
}

async fn optional_cache(
    cache_path: Option<&Path>,
    cache_mem_limit: usize,
) -> Option<Arc<dyn DbCache>> {
    match cache_path {
        Some(cp) => Some(
            build_foyer_cache(cp, cache_mem_limit)
                .await
                .expect("couldn't build foyer cache"),
        ),
        None => None,
    }
}

/// Acknowledgement state shared between a store and its transactions.
#[derive(Default)]
struct Acks {
    level: AckState,
    /// Highest sequence number committed through this handle, so the durable
    /// flusher can tell whether any commit is still waiting to be durable.
    last_seq: AtomicU64,
}

/// Flushes the WAL every [`DURABLE_FLUSH_INTERVAL`] while the level is
/// [`AckLevel::Durable`] and a committed write is not yet durable. Stopped on
/// close/drop.
struct DurableFlusher(tokio::task::JoinHandle<()>);

impl DurableFlusher {
    fn spawn(db: Db, acks: Arc<Acks>) -> Self {
        let rx = db.subscribe();
        Self(tokio::spawn(async move {
            let mut tick = tokio::time::interval(DURABLE_FLUSH_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                if acks.level.get() != AckLevel::Durable {
                    continue;
                }
                let (durable, closed) = {
                    let s = rx.borrow();
                    (s.durable_seq, s.close_reason.is_some())
                };
                if closed {
                    return;
                }
                if acks.last_seq.load(Ordering::Acquire) > durable {
                    if let Err(e) = db.flush().await {
                        tracing::warn!(error = %e, "durable acknowledgement flush failed");
                    }
                }
            }
        }))
    }

    fn stop(&self) {
        self.0.abort();
    }
}

impl Drop for DurableFlusher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// SlateDB's compactor, run in this process but started `delay` after the
/// store opens instead of inside `Db::build`. Starting it claims the
/// compactor epoch and loads compaction state, a chain of object store round
/// trips that would otherwise hold up every open by hundreds of milliseconds
/// on S3. The writer is fenced by its own epoch, not the compactor's, so
/// starting the compactor later doesn't change what the store guarantees.
struct DeferredCompactor {
    stop: tokio::sync::watch::Sender<bool>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl DeferredCompactor {
    fn spawn(compactor: Compactor, delay: Duration) -> Self {
        let (stop, mut stopped) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            tokio::select! {
                _ = stopped.wait_for(|s| *s) => return,
                _ = tokio::time::sleep(delay) => {}
            }
            // If stopped while `run` is still claiming the epoch, dropping it
            // is safe: it registers its tasks with no await in between, so
            // they are either all registered or none are.
            tokio::select! {
                biased;
                _ = stopped.wait_for(|s| *s) => {}
                result = compactor.run() => {
                    if let Err(e) = result {
                        tracing::error!(error = %e, "compactor stopped; compaction is not running");
                    }
                    return;
                }
            }
            if let Err(e) = compactor.stop().await {
                tracing::warn!(error = %e, "error stopping compactor");
            }
        });
        Self {
            stop,
            task: Mutex::new(Some(task)),
        }
    }

    /// Stops the compactor, or keeps it from starting, and waits for it.
    async fn stop(&self) {
        let _ = self.stop.send(true);
        let task = self.task.lock().unwrap().take();
        if let Some(task) = task {
            if let Err(e) = task.await {
                tracing::warn!(error = %e, "compactor task failed");
            }
        }
    }
}

impl Drop for DeferredCompactor {
    fn drop(&mut self) {
        if let Some(task) = self.task.lock().unwrap().take() {
            task.abort();
        }
    }
}

/// SlateDB-backed [`KeyValueStore`].
#[derive(Clone)]
pub struct SlateDb {
    db: Db,
    cache: Option<Arc<dyn DbCache>>,
    /// Periodically samples the object store footprint; stopped on close/drop.
    usage: Arc<UsageReporter>,
    acks: Arc<Acks>,
    flusher: Arc<DurableFlusher>,
    /// `None` when compaction is disabled in SlateDB's settings, or left to
    /// a separate process.
    compactor: Option<Arc<DeferredCompactor>>,
    /// The wall clock that TTLs are stamped and checked against.
    clock: Arc<dyn Clock>,
}

impl SlateDb {
    pub async fn open(opts: SlateDbOpts) -> Result<SlateDb, Error> {
        let store = s3_store(opts.bucket_name);
        let cache = optional_cache(opts.cache_path.as_deref(), opts.cache_mem_limit).await;
        Self::build(opts.path, store, cache, None, opts.compactor_start_delay).await
    }

    /// Open a store backed by an in-memory object store (for tests).
    pub async fn in_memory() -> Result<SlateDb, Error> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        Self::build(
            "test-db".to_string(),
            store,
            None,
            None,
            Some(Duration::ZERO),
        )
        .await
    }

    /// Open a store kept in a local directory instead of S3 (for tests that
    /// must reopen a store after the process that wrote it died).
    pub async fn on_local_dir(dir: &Path) -> Result<SlateDb, Error> {
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir).map_err(|e| {
                tracing::error!(error = %e, "couldn't open local object store");
                Error::Undefined
            })?);
        Self::build(
            "db".to_string(),
            store,
            None,
            None,
            Some(Duration::ZERO),
        )
        .await
    }

    /// Like [`SlateDb::in_memory`], with TTLs stamped and checked against
    /// `clock` (e.g. a [`crate::time::ManualClock`] in tests), by SlateDB as
    /// well as by Invar.
    pub async fn in_memory_with_clock(clock: Arc<dyn Clock>) -> Result<SlateDb, Error> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        Self::build(
            "test-db".to_string(),
            store,
            None,
            Some(clock),
            Some(Duration::ZERO),
        )
        .await
    }

    /// Opens the store. Without a `clock`, SlateDB keeps its default clock,
    /// which never goes backwards (SlateDB refuses one that does), and Invar
    /// reads the system clock. With one, both use it.
    async fn build(
        path: String,
        store: Arc<dyn ObjectStore>,
        cache: Option<Arc<dyn DbCache>>,
        clock: Option<Arc<dyn Clock>>,
        compactor_start_delay: Option<Duration>,
    ) -> Result<SlateDb, Error> {
        let mut settings = Settings::from_env_with_default("SLATEDB_", Settings::default())
            .expect("couldn't read settings");
        // Run the compactor ourselves, after the open (see DeferredCompactor).
        let compactor_options = settings.compactor_options.take();
        let mut builder = Db::builder(path.clone(), store.clone());
        builder = builder.with_settings(settings.clone());
        builder =
            builder.with_metrics_recorder(Arc::new(MetricsRsRecorder) as Arc<dyn MetricsRecorder>);
        if let Some(c) = &cache {
            builder = builder.with_db_cache(c.clone(), db_cache_id(&path));
        }
        #[cfg(feature = "failpoints")]
        {
            builder = builder.with_fp_registry(crate::failpoints::slatedb_registry());
        }
        if let Some(clock) = &clock {
            builder = builder.with_system_clock(Arc::new(SlateClock(clock.clone())));
        }

        let db = builder.build().await.map_err(map_slate_error)?;
        let compactor = compactor_options
            .zip(compactor_start_delay)
            .map(|(options, delay)| {
                let compactor = standalone_compactor(&path, &store, &settings, options, &clock);
                Arc::new(DeferredCompactor::spawn(compactor, delay))
            });
        let clock = clock.unwrap_or_else(|| Arc::new(SystemClock));
        // Must match how SlateDB resolves its own `path`, so we count exactly its keys.
        let usage = Arc::new(UsageReporter::spawn(
            store,
            object_store::path::Path::from(path),
        ));
        let acks = Arc::new(Acks::default());
        let flusher = Arc::new(DurableFlusher::spawn(db.clone(), acks.clone()));
        Ok(SlateDb {
            db,
            cache,
            usage,
            acks,
            flusher,
            compactor,
            clock,
        })
    }

    /// Resolves once another process has opened the store as writer and
    /// fenced this one (RFC 0004). Never resolves for a store closed any
    /// other way.
    pub async fn fenced(&self) {
        let mut rx = self.db.subscribe();
        let fenced = rx
            .wait_for(|s| matches!(s.close_reason, Some(CloseReason::Fenced)))
            .await
            .is_ok();
        if !fenced {
            std::future::pending::<()>().await;
        }
    }

    async fn delete_scanned(&self, prefix: Option<&[u8]>) -> Result<(), Error> {
        let mut iter = match prefix {
            Some(p) => self.db.scan_prefix(p, ..).await,
            None => self.db.scan(..).await,
        }
        .map_err(map_slate_error)?;

        let mut keys = Vec::new();
        while let Some(kv) = iter.next().await.map_err(map_slate_error)? {
            keys.push(kv.key.to_vec());
        }
        if keys.is_empty() {
            return Ok(());
        }

        let tx = self
            .db
            .begin(IsolationLevel::Snapshot)
            .map_err(map_slate_error)?;
        for key in &keys {
            tx.delete(key).map_err(map_slate_error)?;
        }
        let handle = tx.commit().await.map_err(map_slate_error)?;
        acknowledge(&self.db, &self.acks, handle.map(|h| h.seqnum())).await?;
        Ok(())
    }
}

/// A read-only handle on a SlateDB store that can later become its writer
/// (RFC 0004). Opening it proves the store can be opened and read; it serves
/// no clients. [`SlateFollower::promote`] opens the store as writer in the
/// same process, reusing the same block cache.
pub struct SlateFollower {
    path: String,
    store: Arc<dyn ObjectStore>,
    cache: Option<Arc<dyn DbCache>>,
    /// `None` only while a promotion is in progress, or after a failed
    /// promotion could not reopen the reader.
    reader: Option<DbReader>,
    compactor_start_delay: Option<Duration>,
}

impl SlateFollower {
    pub async fn open(opts: SlateDbOpts) -> Result<SlateFollower, Error> {
        let store = s3_store(opts.bucket_name);
        let cache = optional_cache(opts.cache_path.as_deref(), opts.cache_mem_limit).await;
        Self::build(opts.path, store, cache, opts.compactor_start_delay).await
    }

    async fn build(
        path: String,
        store: Arc<dyn ObjectStore>,
        cache: Option<Arc<dyn DbCache>>,
        compactor_start_delay: Option<Duration>,
    ) -> Result<SlateFollower, Error> {
        let reader = Self::open_reader(&path, &store, &cache).await?;
        Ok(SlateFollower {
            path,
            store,
            cache,
            reader: Some(reader),
            compactor_start_delay,
        })
    }

    async fn open_reader(
        path: &str,
        store: &Arc<dyn ObjectStore>,
        cache: &Option<Arc<dyn DbCache>>,
    ) -> Result<DbReader, Error> {
        let mut builder = DbReader::builder(path.to_string(), store.clone());
        if let Some(c) = cache {
            builder = builder.with_db_cache(c.clone(), db_cache_id(path));
        }
        builder.build().await.map_err(map_slate_error)
    }

    /// Closes the reader and opens the store as writer, which fences any
    /// process still writing it. On failure the reader is reopened, so the
    /// follower can be promoted again.
    pub async fn promote(&mut self) -> Result<SlateDb, Error> {
        if let Some(reader) = self.reader.take() {
            if let Err(e) = reader.close().await {
                tracing::warn!(error = %e, "error closing follower reader");
            }
        }
        match SlateDb::build(
            self.path.clone(),
            self.store.clone(),
            self.cache.clone(),
            None,
            self.compactor_start_delay,
        )
        .await
        {
            Ok(db) => Ok(db),
            Err(e) => {
                match Self::open_reader(&self.path, &self.store, &self.cache).await {
                    Ok(reader) => self.reader = Some(reader),
                    Err(e) => tracing::error!(error = %e, "couldn't reopen follower reader"),
                }
                Err(e)
            }
        }
    }

    /// Closes the reader and the block cache, for a follower that is shutting
    /// down without being promoted.
    pub async fn close(&mut self) -> Result<(), Error> {
        if let Some(reader) = self.reader.take() {
            reader.close().await.map_err(map_slate_error)?;
        }
        if let Some(cache) = &self.cache {
            cache.close().await.map_err(map_slate_error)?;
        }
        Ok(())
    }
}

/// Waits until `sn` is durable. Returns `Ok(true)` once it is, `Ok(false)` if
/// `limit` elapses first (`None` waits indefinitely), and an error if the
/// store closes before then: [`Error::Fenced`] if another writer fenced it,
/// [`Error::DbClosed`] otherwise. Shared by `WAIT` and durable commits.
async fn wait_durable(db: &Db, sn: u64, limit: Option<Duration>) -> Result<bool, Error> {
    let mut rx = db.subscribe();
    let wait = async {
        let status = rx
            .wait_for(|s| s.durable_seq >= sn || s.close_reason.is_some())
            .await
            .map_err(|_| Error::DbClosed)?;
        settled(&status, sn)
    };
    match limit {
        None => wait.await,
        Some(limit) => tokio::time::timeout(limit, wait).await.unwrap_or(Ok(false)),
    }
}

/// Classifies a status in which `sn` is durable or the store has closed.
fn settled(status: &DbStatus, sn: u64) -> Result<bool, Error> {
    if status.durable_seq >= sn {
        return Ok(true);
    }
    match status.close_reason {
        Some(CloseReason::Fenced) => Err(Error::Fenced),
        _ => Err(Error::DbClosed),
    }
}

/// Completes a successful commit according to the acknowledgement level: at
/// [`AckLevel::Durable`], waits for the write to be durable, failing with
/// [`Error::Timeout`] after [`DURABLE_COMMIT_TIMEOUT`]. `seq` is `None` when
/// the transaction wrote nothing.
async fn acknowledge(db: &Db, acks: &Acks, seq: Option<u64>) -> Result<(), Error> {
    let Some(sn) = seq else {
        return Ok(());
    };
    acks.last_seq.fetch_max(sn, Ordering::AcqRel);
    // Read after the commit has been applied, so a switch to Durable covers
    // every commit that returns after it.
    if acks.level.get() != AckLevel::Durable {
        return Ok(());
    }
    match wait_durable(db, sn, Some(DURABLE_COMMIT_TIMEOUT)).await? {
        true => Ok(()),
        false => Err(Error::Timeout),
    }
}

#[async_trait]
impl KeyValueStore for SlateDb {
    fn new_entry(&self, key: Vec<u8>, value: Vec<u8>) -> Entry {
        Entry::new(key, value)
    }

    fn now_millis(&self) -> i64 {
        self.clock.now_millis()
    }

    async fn begin(&self, _mutating: bool, isolation: TxIsolation) -> Result<Box<dyn Tx>, Error> {
        let level = match isolation {
            TxIsolation::Snapshot => IsolationLevel::Snapshot,
            TxIsolation::SerializableSnapshot => IsolationLevel::SerializableSnapshot,
        };
        let tx = self.db.begin(level).map_err(map_slate_error)?;
        Ok(Box::new(SlateTx {
            tx,
            pending_expiry: Mutex::new(HashMap::new()),
            db: self.db.clone(),
            acks: self.acks.clone(),
            clock: self.clock.clone(),
        }))
    }

    async fn close(&self) -> Result<(), Error> {
        self.usage.stop();
        self.flusher.stop();
        // Close, and so flush, the store before stopping the compactor, so a
        // slow compactor shutdown can't eat into the time for the flush.
        let closed = self.db.close().await.map_err(map_slate_error);
        if let Some(compactor) = &self.compactor {
            compactor.stop().await;
        }
        closed?;
        if let Some(cache) = &self.cache {
            cache.close().await.map_err(map_slate_error)?;
        }
        Ok(())
    }

    async fn merge(&self, _key: &[u8], _operand: &[u8]) -> Result<Option<WriteHandle>, Error> {
        Ok(None)
    }

    async fn sync(&self) -> Result<(), Error> {
        self.db.flush().await.map_err(map_slate_error)
    }

    async fn destroy(&self) -> Result<(), Error> {
        self.delete_scanned(None).await
    }

    async fn drop_prefix(&self, prefix: &[u8]) -> Result<(), Error> {
        self.delete_scanned(Some(prefix)).await
    }

    async fn await_until(&self, handle: WriteHandle, duration: Duration) -> Result<bool, Error> {
        // Real WAIT/WAITAOF semantics: timeout == 0 means block forever, not
        // "return immediately". Either way, a store that closes or is fenced
        // first returns an error instead of waiting forever.
        let limit = (!duration.is_zero()).then_some(duration);
        wait_durable(&self.db, handle.sequence_number(), limit).await
    }

    fn set_ack_level(&self, level: AckLevel) {
        self.acks.level.set(level);
    }

    fn ack_level(&self) -> AckLevel {
        self.acks.level.get()
    }
}

struct SlateTx {
    tx: DbTransaction,
    /// Expiry (absolute Unix ms, `None` = never) of every key written in this
    /// transaction. SlateDB stamps `expire_ts` when a write lands, so an
    /// uncommitted write reads back without one; without this, updating a key
    /// twice in one transaction (MULTI, Lua scripts) would drop its TTL.
    pending_expiry: Mutex<HashMap<Vec<u8>, Option<i64>>>,
    /// The store's handle, for waiting on durability at commit.
    db: Db,
    acks: Arc<Acks>,
    clock: Arc<dyn Clock>,
}

impl SlateTx {
    /// Locks the pending-expiry map. A panic while it was held cannot leave
    /// the map half-updated (each critical section is a single insert, remove
    /// or lookup), so a poisoned lock is safe to keep using.
    fn pending_expiry(&self) -> std::sync::MutexGuard<'_, HashMap<Vec<u8>, Option<i64>>> {
        self.pending_expiry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[async_trait]
impl Tx for SlateTx {
    async fn get(&self, key: &[u8]) -> Result<Item, Error> {
        let kv = self.tx.get_key_value(key).await.map_err(map_slate_error)?;
        match kv {
            Some(kv) => {
                let (value, meta) = decode_value(&kv.value);
                let expire_ts = match self.pending_expiry().get(key) {
                    Some(pending) => *pending,
                    None => kv.expire_ts,
                };
                let item = Item::new(
                    kv.key.to_vec(),
                    value.to_vec(),
                    meta,
                    expire_ts,
                    self.clock.now_millis(),
                );
                if item.is_expired() {
                    Err(Error::KeyNotFound)
                } else {
                    Ok(item)
                }
            }
            None => Err(Error::KeyNotFound),
        }
    }

    fn set(&self, entry: Entry) -> Result<(), Error> {
        let stored = encode_value(entry.metadata_byte(), entry.value());
        let ttl = entry.ttl_value();
        self.pending_expiry().insert(
            entry.key().to_vec(),
            (!ttl.is_zero()).then(|| {
                let now = self.clock.now_millis();
                now.saturating_add(ttl.as_millis() as i64)
            }),
        );
        if !ttl.is_zero() {
            let ms = ttl.as_millis() as u64;
            self.tx
                .put_with_options(
                    entry.key(),
                    stored,
                    &PutOptions {
                        ttl: Ttl::ExpireAfterMillis(ms),
                    },
                )
                .map_err(map_slate_error)
        } else {
            self.tx.put(entry.key(), stored).map_err(map_slate_error)
        }
    }

    fn delete(&self, key: &[u8]) -> Result<(), Error> {
        self.pending_expiry().remove(key);
        self.tx.delete(key).map_err(map_slate_error)
    }

    async fn new_range_iterator(
        &self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Box<dyn KeyValueIterator>, Error> {
        let range = (start, end);
        let iter = self.tx.scan(range).await.map_err(map_slate_error)?;
        Ok(Box::new(SlateIterator {
            iter: Some(iter),
            err: None,
            cur: None,
            clock: self.clock.clone(),
        }))
    }

    async fn new_range_iterator_rev(
        &self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Box<dyn KeyValueIterator>, Error> {
        let options = ScanOptions::default().with_order(IterationOrder::Descending);
        let iter = self
            .tx
            .scan_with_options((start, end), &options)
            .await
            .map_err(map_slate_error)?;
        Ok(Box::new(SlateIterator {
            iter: Some(iter),
            err: None,
            cur: None,
            clock: self.clock.clone(),
        }))
    }

    async fn new_prefix_iterator(&self, prefix: &[u8]) -> Result<Box<dyn KeyValueIterator>, Error> {
        let iter = self
            .tx
            .scan_prefix(prefix, ..)
            .await
            .map_err(map_slate_error)?;
        Ok(Box::new(SlateIterator {
            iter: Some(iter),
            err: None,
            cur: None,
            clock: self.clock.clone(),
        }))
    }

    async fn commit(self: Box<Self>) -> Result<Option<WriteHandle>, Error> {
        crate::crash_point!("kv.commit.before");
        let seq = self
            .tx
            .commit()
            .await
            .map_err(map_slate_error)?
            .map(|h| h.seqnum());
        acknowledge(&self.db, &self.acks, seq).await?;
        crate::crash_point!("kv.commit.after");
        Ok(seq.map(write_handle))
    }

    fn discard(self: Box<Self>) {
        self.tx.rollback();
    }

    fn now_millis(&self) -> i64 {
        self.clock.now_millis()
    }
}

struct SlateIterator {
    iter: Option<DbIterator>,
    err: Option<Error>,
    cur: Option<Item>,
    clock: Arc<dyn Clock>,
}

#[async_trait]
impl KeyValueIterator for SlateIterator {
    async fn next(&mut self) -> bool {
        if self.err.is_some() {
            return false;
        }
        let Some(iter) = self.iter.as_mut() else {
            return false;
        };
        // SlateDB drops expired rows only when it compacts, so skip them
        // here, as the Fjall iterator does.
        loop {
            match iter.next().await {
                Ok(Some(kv)) => {
                    let (value, meta) = decode_value(&kv.value);
                    let item = Item::new(
                        kv.key.to_vec(),
                        value.to_vec(),
                        meta,
                        kv.expire_ts,
                        self.clock.now_millis(),
                    );
                    if item.is_expired() {
                        continue;
                    }
                    self.cur = Some(item);
                    return true;
                }
                Ok(None) => return false,
                Err(e) => {
                    self.err = Some(map_slate_error(e));
                    return false;
                }
            }
        }
    }

    fn item(&self) -> Option<&Item> {
        self.cur.as_ref()
    }

    fn err(&self) -> Option<&Error> {
        self.err.as_ref()
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.iter = None;
        Ok(())
    }
}

fn encode_value(meta: u8, val: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + val.len());
    out.push(meta);
    out.extend_from_slice(val);
    out
}

fn decode_value(stored: &[u8]) -> (&[u8], u8) {
    if stored.is_empty() {
        return (&[], 0);
    }
    (&stored[1..], stored[0])
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    async fn in_memory() -> SlateDb {
        SlateDb::in_memory().await.expect("open in-memory store")
    }

    async fn write(store: &SlateDb, key: &[u8], value: &[u8]) {
        let key = key.to_vec();
        let value = value.to_vec();
        store
            .update(move |tx: &dyn Tx| {
                Box::pin(async move {
                    tx.set(Entry::new(key, value))?;
                    Ok(())
                })
            })
            .await
            .expect("update failed");
    }

    async fn read_value(store: &SlateDb, key: &[u8]) -> Result<Vec<u8>, Error> {
        let key = key.to_vec();
        store
            .read(move |tx: &dyn Tx| {
                Box::pin(async move {
                    let item = tx.get(&key).await?;
                    Ok(item.value().to_vec())
                })
            })
            .await
    }

    /// `Tx::get` observes the transaction's own uncommitted sets and deletes
    /// (the guarantee model's read-your-writes row); the document crate's
    /// unique indexes rely on it.
    #[tokio::test]
    async fn get_reads_the_transactions_own_writes() {
        let store = in_memory().await;
        write(&store, b"gone", b"old").await;
        let tx = store
            .begin(true, TxIsolation::Snapshot)
            .await
            .expect("begin");
        tx.set(Entry::new(b"new".to_vec(), b"v".to_vec()))
            .expect("set");
        assert_eq!(tx.get(b"new").await.expect("own set").value(), b"v");
        tx.set(Entry::new(b"new".to_vec(), b"v2".to_vec()))
            .expect("set");
        assert_eq!(tx.get(b"new").await.expect("own overwrite").value(), b"v2");
        tx.delete(b"gone").expect("delete");
        assert!(matches!(tx.get(b"gone").await, Err(Error::KeyNotFound)));
        tx.discard();
        assert!(matches!(
            read_value(&store, b"new").await,
            Err(Error::KeyNotFound)
        ));
        assert_eq!(read_value(&store, b"gone").await.expect("kept"), b"old");
        store.close().await.expect("close");
    }

    /// Range and prefix iterators observe the transaction's own uncommitted
    /// sets, overwrites and deletes made before they were created, merged in
    /// key order with the snapshot, and none made after (the guarantee
    /// model's iterator row).
    #[tokio::test]
    async fn iterators_read_the_transactions_own_writes_as_of_their_creation() {
        let store = in_memory().await;
        for (k, v) in [
            ("p:a", "1"),
            ("p:b", "2"),
            ("p:c", "3"),
            ("p:d", "4"),
            ("q", "x"),
        ] {
            write(&store, k.as_bytes(), v.as_bytes()).await;
        }
        let tx = store
            .begin(true, TxIsolation::Snapshot)
            .await
            .expect("begin");
        tx.set(Entry::new(b"p:b".to_vec(), b"B".to_vec()))
            .expect("overwrite");
        tx.set(Entry::new(b"p:bb".to_vec(), b"new".to_vec()))
            .expect("insert between");
        tx.set(Entry::new(b"p:e".to_vec(), b"last".to_vec()))
            .expect("insert after");
        tx.delete(b"p:c").expect("delete");
        tx.delete(b"p:a").expect("delete first");

        async fn drain(mut it: Box<dyn KeyValueIterator>) -> Vec<(String, String)> {
            let mut out = vec![];
            while it.next().await {
                let item = it.item().expect("item after next");
                out.push((
                    String::from_utf8(item.key().to_vec()).unwrap(),
                    String::from_utf8(item.value().to_vec()).unwrap(),
                ));
            }
            assert!(it.err().is_none());
            it.close().await.expect("close iterator");
            out
        }
        let expected: Vec<(String, String)> =
            [("p:b", "B"), ("p:bb", "new"), ("p:d", "4"), ("p:e", "last")]
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
        let range = tx
            .new_range_iterator(Bound::Included(b"p:"), Bound::Excluded(b"p;"))
            .await
            .expect("range iterator");
        assert_eq!(drain(range).await, expected, "range");
        let prefix = tx
            .new_prefix_iterator(b"p:")
            .await
            .expect("prefix iterator");
        assert_eq!(drain(prefix).await, expected, "prefix");
        let reverse = tx
            .new_range_iterator_rev(Bound::Included(b"p:"), Bound::Excluded(b"p;"))
            .await
            .expect("reverse range iterator");
        let backwards: Vec<_> = expected.iter().rev().cloned().collect();
        assert_eq!(drain(reverse).await, backwards, "reverse range");

        // Writes made while an iterator is open aren't seen by it.
        let open = tx
            .new_prefix_iterator(b"p:")
            .await
            .expect("prefix iterator");
        tx.set(Entry::new(b"p:c".to_vec(), b"again".to_vec()))
            .expect("set while open");
        tx.delete(b"p:d").expect("delete while open");
        assert_eq!(drain(open).await, expected, "open while writing");

        // Nor are they seen by an open reverse iterator, which sees those
        // made before it.
        let expected: Vec<(String, String)> = [
            ("p:e", "last"),
            ("p:c", "again"),
            ("p:bb", "new"),
            ("p:b", "B"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let open = tx
            .new_range_iterator_rev(Bound::Included(b"p:"), Bound::Excluded(b"p;"))
            .await
            .expect("reverse range iterator");
        tx.delete(b"p:e").expect("delete while open");
        tx.set(Entry::new(b"p:a".to_vec(), b"back".to_vec()))
            .expect("set while open");
        assert_eq!(drain(open).await, expected, "reverse, open while writing");
        tx.discard();
        store.close().await.expect("close");
    }

    // --- KeyValueStore tests (SlateDB backend) ---

    #[tokio::test]
    async fn new_entry() {
        let store = in_memory().await;
        let entry = store.new_entry(b"mykey".to_vec(), b"myval".to_vec());
        assert_eq!(entry.key(), b"mykey");
        assert_eq!(entry.value(), b"myval");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn new_entry_isolation() {
        let store = in_memory().await;
        let e1 = store.new_entry(b"a".to_vec(), b"1".to_vec());
        let e2 = store.new_entry(b"b".to_vec(), b"2".to_vec());
        assert_eq!(e1.key(), b"a");
        assert_eq!(e2.key(), b"b");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn entry_metadata() {
        let store = in_memory().await;
        let entry = store.new_entry(b"k".to_vec(), b"v".to_vec());
        let chained = entry.clone().metadata(0x42);
        assert_eq!(chained.metadata_byte(), 0x42);
        assert_eq!(entry.metadata_byte(), 0);

        write(&store, b"k", b"v").await;
        store
            .update(|tx: &dyn Tx| {
                Box::pin(async move {
                    let item = tx.get(b"k").await?;
                    assert_eq!(item.value(), b"v");
                    assert_eq!(item.metadata(), 0);
                    Ok(())
                })
            })
            .await
            .expect("get failed");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn entry_ttl() {
        let store = in_memory().await;
        let entry = store
            .new_entry(b"k".to_vec(), b"v".to_vec())
            .ttl(Duration::from_secs(5));
        assert_eq!(entry.ttl_value(), Duration::from_secs(5));
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn entry_chaining() {
        let store = in_memory().await;
        let entry = store
            .new_entry(b"k".to_vec(), b"v".to_vec())
            .metadata(0x01)
            .ttl(Duration::from_secs(10));
        assert_eq!(entry.metadata_byte(), 0x01);
        assert_eq!(entry.ttl_value(), Duration::from_secs(10));

        store
            .update(move |tx: &dyn Tx| {
                let entry = entry.clone();
                Box::pin(async move {
                    tx.set(entry)?;
                    Ok(())
                })
            })
            .await
            .expect("set with chained entry failed");

        assert_eq!(read_value(&store, b"k").await.expect("read"), b"v");
        store.close().await.expect("close");
    }

    // --- Update / Read ---

    #[tokio::test]
    async fn update_and_read() {
        let store = in_memory().await;
        write(&store, b"hello", b"world").await;
        assert_eq!(read_value(&store, b"hello").await.expect("read"), b"world");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn update_rollback() {
        let store = in_memory().await;
        write(&store, b"k", b"v1").await;

        let boom = Error::Conflict;
        let err = store
            .update(move |tx: &dyn Tx| {
                let boom = boom.clone();
                Box::pin(async move {
                    tx.set(Entry::new(b"k".to_vec(), b"v2".to_vec()))?;
                    Err(boom)
                })
            })
            .await;
        assert!(err.is_err(), "expected error from Update, got none");

        assert_eq!(read_value(&store, b"k").await.expect("read"), b"v1");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn read_return_value() {
        let store = in_memory().await;
        write(&store, b"x", b"42").await;
        let result: String = store
            .read(|tx: &dyn Tx| {
                Box::pin(async move {
                    let item = tx.get(b"x").await?;
                    Ok(String::from_utf8(item.value().to_vec()).unwrap())
                })
            })
            .await
            .expect("read failed");
        assert_eq!(result, "42");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn read_error_propagation() {
        let store = in_memory().await;
        let boom = Error::Conflict;
        let err: Result<(), Error> = store
            .read(move |_tx: &dyn Tx| {
                let boom = boom.clone();
                Box::pin(async move { Err(boom) })
            })
            .await;
        assert_eq!(err.unwrap_err(), Error::Conflict);
        store.close().await.expect("close");
    }

    // --- Begin ---

    #[tokio::test]
    async fn begin_readonly() {
        let store = in_memory().await;
        write(&store, b"rkey", b"rval").await;

        let tx = store
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("begin");
        let item = tx.get(b"rkey").await.expect("get failed");
        assert_eq!(item.value(), b"rval");
        tx.discard();
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn begin_mutating() {
        let store = in_memory().await;
        let tx = store
            .begin(true, TxIsolation::Snapshot)
            .await
            .expect("begin");
        tx.set(Entry::new(b"mkey".to_vec(), b"mval".to_vec()))
            .expect("set failed");
        tx.commit().await.expect("commit failed");

        assert_eq!(read_value(&store, b"mkey").await.expect("read"), b"mval");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn begin_discard() {
        let store = in_memory().await;
        let tx = store
            .begin(true, TxIsolation::Snapshot)
            .await
            .expect("begin");
        tx.set(Entry::new(b"dkey".to_vec(), b"dval".to_vec()))
            .expect("set failed");
        tx.discard();

        let err = read_value(&store, b"dkey").await;
        assert_eq!(err.unwrap_err(), Error::KeyNotFound);
        store.close().await.expect("close");
    }

    // --- Tx Get/Set/Delete ---

    #[tokio::test]
    async fn tx_set_and_get() {
        let store = in_memory().await;
        write(&store, b"key1", b"val1").await;
        assert_eq!(read_value(&store, b"key1").await.expect("get"), b"val1");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn tx_get_not_found() {
        let store = in_memory().await;
        let err = read_value(&store, b"nonexistent").await;
        assert_eq!(err.unwrap_err(), Error::KeyNotFound);
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn tx_delete() {
        let store = in_memory().await;
        write(&store, b"delme", b"gone").await;

        store
            .update(|tx: &dyn Tx| {
                Box::pin(async move {
                    tx.delete(b"delme")?;
                    Ok(())
                })
            })
            .await
            .expect("delete failed");

        let err = read_value(&store, b"delme").await;
        assert_eq!(err.unwrap_err(), Error::KeyNotFound);
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn tx_overwrite() {
        let store = in_memory().await;
        write(&store, b"ow", b"v1").await;
        write(&store, b"ow", b"v2").await;
        assert_eq!(read_value(&store, b"ow").await.expect("read"), b"v2");
        store.close().await.expect("close");
    }

    // --- Item ---

    #[tokio::test]
    async fn item_key() {
        let store = in_memory().await;
        write(&store, b"itemkey", b"val").await;
        store
            .read(|tx: &dyn Tx| {
                Box::pin(async move {
                    let item = tx.get(b"itemkey").await?;
                    assert_eq!(item.key(), b"itemkey");
                    Ok(())
                })
            })
            .await
            .expect("get failed");
        store.close().await.expect("close");
    }

    /// SlateDB filters expired rows itself, so this also checks that it and
    /// Invar agree on the boundary.
    #[tokio::test]
    async fn expiry_boundary_matches_redis() {
        let clock = crate::time::ManualClock::new();
        let store = SlateDb::in_memory_with_clock(clock.clone())
            .await
            .expect("open");
        crate::kv::conformance::expiry_boundary(&store, &clock).await;
        store.close().await.expect("close");
    }

    /// SlateDB stamps `expire_ts` when a write lands, so an uncommitted write
    /// reads back without one. `get` must still report the TTL the
    /// transaction itself set, or a second update to the same key within the
    /// transaction (MULTI, Lua scripts) would lose it.
    #[tokio::test]
    async fn uncommitted_ttl_is_visible_to_reads_in_the_same_tx() {
        let store = in_memory().await;
        let tx = store
            .begin(true, TxIsolation::Snapshot)
            .await
            .expect("begin");

        tx.set(Entry::new(b"k".to_vec(), b"v".to_vec()).ttl(Duration::from_secs(60)))
            .expect("set");
        let remaining = tx
            .get(b"k")
            .await
            .expect("get")
            .ttl()
            .expect("pending write keeps its TTL");
        assert!(
            remaining > Duration::from_secs(55) && remaining <= Duration::from_secs(60),
            "remaining TTL was {remaining:?}"
        );

        // Rewriting without a TTL clears it, as a plain overwrite should.
        tx.set(Entry::new(b"k".to_vec(), b"v2".to_vec()))
            .expect("set");
        assert_eq!(tx.get(b"k").await.expect("get").ttl(), None);
        tx.discard();
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn item_ttl() {
        let store = in_memory().await;
        write(&store, b"notls", b"val").await;
        store
            .read(|tx: &dyn Tx| {
                Box::pin(async move {
                    let item = tx.get(b"notls").await?;
                    assert_eq!(item.ttl(), None);
                    Ok(())
                })
            })
            .await
            .expect("get failed");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn item_metadata_and_expiry() {
        let store = in_memory().await;
        store
            .update(|tx: &dyn Tx| {
                Box::pin(async move {
                    let entry = Entry::new(b"meta".to_vec(), b"val".to_vec())
                        .metadata(0x2A)
                        .ttl(Duration::from_secs(10));
                    tx.set(entry)?;
                    Ok(())
                })
            })
            .await
            .expect("set failed");

        store
            .read(|tx: &dyn Tx| {
                Box::pin(async move {
                    let item = tx.get(b"meta").await?;
                    assert_eq!(item.metadata(), 0x2A);
                    assert_ne!(item.ttl(), None, "expiry set by TTL(10s)");
                    assert!(item.ttl().unwrap() > Duration::ZERO);
                    Ok(())
                })
            })
            .await
            .expect("get failed");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn item_value_copy() {
        let store = in_memory().await;
        write(&store, b"copytest", b"original").await;
        let v1 = read_value(&store, b"copytest").await.expect("read");
        let v2 = read_value(&store, b"copytest").await.expect("read");
        assert_eq!(v1, b"original");
        assert_eq!(v2, b"original");
        store.close().await.expect("close");
    }

    // --- Multiple keys ---

    #[tokio::test]
    async fn multiple_keys() {
        let store = in_memory().await;
        let pairs = [("a", "1"), ("b", "2"), ("c", "3")];

        store
            .update(move |tx: &dyn Tx| {
                Box::pin(async move {
                    for (k, v) in pairs {
                        tx.set(Entry::new(k.as_bytes().to_vec(), v.as_bytes().to_vec()))?;
                    }
                    Ok(())
                })
            })
            .await
            .expect("batch set failed");

        for (k, want) in pairs {
            assert_eq!(
                read_value(&store, k.as_bytes()).await.expect("get"),
                want.as_bytes()
            );
        }
        store.close().await.expect("close");
    }

    // --- Close ---

    #[tokio::test]
    async fn close() {
        let store = in_memory().await;
        write(&store, b"closeme", b"val").await;
        store.close().await.expect("close returned error");
    }

    // --- Destroy / DropPrefix ---

    #[tokio::test]
    async fn destroy() {
        let store = in_memory().await;
        for k in ["a", "b", "c"] {
            write(&store, k.as_bytes(), b"v").await;
        }

        store.destroy().await.expect("destroy returned error");

        for k in ["a", "b", "c"] {
            assert_eq!(
                read_value(&store, k.as_bytes()).await.unwrap_err(),
                Error::KeyNotFound,
                "key {k} should be gone after Destroy"
            );
        }
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn destroy_leaves_store_usable() {
        let store = in_memory().await;
        write(&store, b"old", b"v").await;
        store.destroy().await.expect("destroy returned error");

        write(&store, b"new", b"v2").await;
        assert_eq!(read_value(&store, b"new").await.expect("read"), b"v2");
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn drop_prefix_drops_matching_keys() {
        let store = in_memory().await;
        for k in ["user:1", "user:2", "user:1:extra"] {
            write(&store, k.as_bytes(), b"v").await;
        }

        store
            .drop_prefix(b"user:")
            .await
            .expect("drop_prefix failed");

        for k in ["user:1", "user:2", "user:1:extra"] {
            assert_eq!(
                read_value(&store, k.as_bytes()).await.unwrap_err(),
                Error::KeyNotFound,
                "key {k} should be gone after DropPrefix"
            );
        }
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn drop_prefix_preserves_non_matching_keys() {
        let store = in_memory().await;
        let dropped = ["user:1", "user:2"];
        let preserved = ["other:1", "prefuser:1", "user"];
        for k in dropped.iter().chain(preserved.iter()) {
            write(&store, k.as_bytes(), b"v").await;
        }

        store
            .drop_prefix(b"user:")
            .await
            .expect("drop_prefix failed");

        for k in dropped {
            assert_eq!(
                read_value(&store, k.as_bytes()).await.unwrap_err(),
                Error::KeyNotFound,
                "key {k} should be dropped"
            );
        }
        for k in preserved {
            read_value(&store, k.as_bytes())
                .await
                .expect("preserved key should still exist");
        }
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn drop_prefix_no_match_is_noop() {
        let store = in_memory().await;
        write(&store, b"a", b"v").await;

        store
            .drop_prefix(b"missing:")
            .await
            .expect("drop_prefix returned error");

        assert_eq!(read_value(&store, b"a").await.expect("read"), b"v");
        store.close().await.expect("close");
    }

    // --- NewIterator ---

    #[tokio::test]
    async fn new_iterator_returns_items() {
        let store = in_memory().await;
        store
            .update(|tx: &dyn Tx| {
                Box::pin(async move {
                    tx.set(Entry::new(b"user:1".to_vec(), b"v1".to_vec()))?;
                    tx.set(Entry::new(b"user:2".to_vec(), b"v2".to_vec()))?;
                    tx.set(Entry::new(b"user:3".to_vec(), b"v3".to_vec()))?;
                    tx.set(Entry::new(b"other".to_vec(), b"x".to_vec()))?;
                    Ok(())
                })
            })
            .await
            .expect("set failed");

        let tx = store
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("begin");
        let mut it = tx.new_prefix_iterator(b"user:").await.expect("iterator");
        let mut keys = Vec::new();
        while it.next().await {
            keys.push(it.item().expect("item after next").key().to_vec());
        }
        assert!(it.err().is_none());
        assert_eq!(
            keys,
            vec![b"user:1".to_vec(), b"user:2".to_vec(), b"user:3".to_vec()]
        );
        tx.discard();
        store.close().await.expect("close");
    }

    /// A reverse range iterator yields the same keys as a forward one over
    /// the same bounds, last first.
    #[tokio::test]
    async fn new_range_iterator_rev_yields_the_range_backwards() {
        let store = in_memory().await;
        for (k, v) in [("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")] {
            write(&store, k.as_bytes(), v.as_bytes()).await;
        }
        let tx = store
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("begin");
        type Case<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>, &'a [&'a str]);
        let cases: [Case; 6] = [
            (Bound::Included(b"b"), Bound::Excluded(b"d"), &["c", "b"]),
            (Bound::Excluded(b"a"), Bound::Included(b"c"), &["c", "b"]),
            (Bound::Unbounded, Bound::Unbounded, &["d", "c", "b", "a"]),
            (Bound::Unbounded, Bound::Excluded(b"c"), &["b", "a"]),
            (Bound::Included(b"bb"), Bound::Unbounded, &["d", "c"]),
            (Bound::Included(b"x"), Bound::Unbounded, &[]),
        ];
        for (start, end, expected) in cases {
            let mut it = tx
                .new_range_iterator_rev(start, end)
                .await
                .expect("iterator");
            let mut keys = Vec::new();
            while it.next().await {
                keys.push(String::from_utf8(it.item().expect("item").key().to_vec()).unwrap());
            }
            assert!(it.err().is_none());
            assert_eq!(keys, expected, "{start:?}..{end:?}");
        }
        tx.discard();
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn new_range_iterator_inclusive_start_exclusive_end() {
        let store = in_memory().await;
        for (k, v) in [("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")] {
            write(&store, k.as_bytes(), v.as_bytes()).await;
        }

        let tx = store
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("begin");
        let mut it = tx
            .new_range_iterator(Bound::Included(b"b"), Bound::Excluded(b"d"))
            .await
            .expect("iterator");
        let mut keys = Vec::new();
        while it.next().await {
            keys.push(it.item().expect("item after next").key().to_vec());
        }
        assert!(it.err().is_none());
        assert_eq!(keys, vec![b"b".to_vec(), b"c".to_vec()]);
        tx.discard();
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn new_range_iterator_unbounded_bounds_yield_all_keys() {
        let store = in_memory().await;
        for (k, v) in [("a", "1"), ("b", "2"), ("c", "3")] {
            write(&store, k.as_bytes(), v.as_bytes()).await;
        }

        let tx = store
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("begin");
        let mut it = tx
            .new_range_iterator(Bound::Unbounded, Bound::Unbounded)
            .await
            .expect("iterator");
        let mut keys = Vec::new();
        while it.next().await {
            keys.push(it.item().expect("item after next").key().to_vec());
        }
        assert!(it.err().is_none());
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        tx.discard();
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn new_range_iterator_exclusive_start_resumes_after_cursor() {
        let store = in_memory().await;
        for (k, v) in [("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")] {
            write(&store, k.as_bytes(), v.as_bytes()).await;
        }

        let tx = store
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("begin");
        let mut it = tx
            .new_range_iterator(Bound::Excluded(b"b"), Bound::Unbounded)
            .await
            .expect("iterator");
        let mut keys = Vec::new();
        while it.next().await {
            keys.push(it.item().expect("item after next").key().to_vec());
        }
        assert!(it.err().is_none());
        assert_eq!(keys, vec![b"c".to_vec(), b"d".to_vec()]);
        tx.discard();
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn new_range_iterator_prefix_end_excludes_following_keys() {
        let store = in_memory().await;
        for (k, v) in [("user:1", "a"), ("user:2", "b"), ("other", "c")] {
            write(&store, k.as_bytes(), v.as_bytes()).await;
        }

        // The end bound must be exclusive: only user:* keys are in range.
        let tx = store
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("begin");
        let mut it = tx
            .new_range_iterator(Bound::Included(b"user:"), Bound::Excluded(b"user;"))
            .await
            .expect("iterator");
        let mut keys = Vec::new();
        while it.next().await {
            keys.push(it.item().expect("item after next").key().to_vec());
        }
        assert!(it.err().is_none());
        assert_eq!(keys, vec![b"user:1".to_vec(), b"user:2".to_vec()]);
        tx.discard();
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn new_range_iterator_no_matches_is_empty() {
        let store = in_memory().await;
        write(&store, b"a", b"1").await;
        write(&store, b"b", b"2").await;

        let tx = store
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("begin");
        let mut it = tx
            .new_range_iterator(Bound::Included(b"x"), Bound::Unbounded)
            .await
            .expect("iterator");
        assert!(!it.next().await);
        assert!(it.err().is_none());
        tx.discard();
        store.close().await.expect("close");
    }

    // --- Merge stub ---

    #[tokio::test]
    async fn merge_returns_none() {
        let store = in_memory().await;
        let handle = store.merge(b"key", b"delta").await.expect("merge error");
        assert!(
            handle.is_none(),
            "Merge should return no handle (not yet implemented)"
        );
        store.close().await.expect("close");
    }

    // --- Concurrency ---

    #[tokio::test]
    async fn concurrent_update() {
        let store = Arc::new(in_memory().await);
        write(&store, b"counter", b"0").await;

        let mut handles = Vec::new();
        for _ in 0..10 {
            let store = store.clone();
            handles.push(tokio::spawn(async move {
                let _ = store
                    .update(|tx: &dyn Tx| {
                        Box::pin(async move {
                            tx.set(Entry::new(b"counter".to_vec(), b"0".to_vec()))?;
                            Ok(())
                        })
                    })
                    .await;
            }));
        }
        for handle in handles {
            handle.await.expect("task panicked");
        }

        store
            .read(|tx: &dyn Tx| {
                Box::pin(async move { tx.get(b"counter").await.map(|item| item.value().to_vec()) })
            })
            .await
            .expect("store corrupted after concurrent updates");
        store.close().await.expect("close");
    }

    // --- Durable acknowledgements and followers (RFC 0004) ---

    /// Opens a writer on `store`, sharing it with other handles in the test.
    async fn writer_on(store: &Arc<dyn ObjectStore>) -> SlateDb {
        SlateDb::build(
            "shared-db".to_string(),
            store.clone(),
            None,
            None,
            Some(Duration::ZERO),
        )
        .await
        .expect("open writer")
    }

    async fn commit_one(store: &SlateDb, key: &[u8], value: &[u8]) -> Result<Option<u64>, Error> {
        let tx = store.begin(true, TxIsolation::Snapshot).await?;
        tx.set(Entry::new(key.to_vec(), value.to_vec()))?;
        Ok(tx.commit().await?.map(|h| h.sequence_number()))
    }

    #[tokio::test]
    async fn ack_level_defaults_to_buffered() {
        let store = in_memory().await;
        assert_eq!(store.ack_level(), AckLevel::Buffered);
        store.set_ack_level(AckLevel::Durable);
        assert_eq!(store.ack_level(), AckLevel::Durable);
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn durable_commit_is_durable_when_it_returns() {
        let store = in_memory().await;
        store.set_ack_level(AckLevel::Durable);
        for i in 0..5u8 {
            let seq = commit_one(&store, &[b'k', i], b"v")
                .await
                .expect("durable commit")
                .expect("a write returns a handle");
            assert!(
                store.db.subscribe().borrow().durable_seq >= seq,
                "commit returned before its write was durable"
            );
        }
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn durable_level_applies_to_transactions_already_open() {
        let store = in_memory().await;
        let tx = store
            .begin(true, TxIsolation::Snapshot)
            .await
            .expect("begin");
        tx.set(Entry::new(b"k".to_vec(), b"v".to_vec()))
            .expect("set");
        store.set_ack_level(AckLevel::Durable);
        let seq = tx
            .commit()
            .await
            .expect("commit")
            .expect("handle")
            .sequence_number();
        assert!(store.db.subscribe().borrow().durable_seq >= seq);
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn durable_drop_prefix_is_durable_when_it_returns() {
        let store = in_memory().await;
        write(&store, b"p:1", b"v").await;
        store.set_ack_level(AckLevel::Durable);
        store.drop_prefix(b"p:").await.expect("drop_prefix");
        let status = store.db.subscribe().borrow().clone();
        assert!(status.durable_seq >= store.acks.last_seq.load(Ordering::Acquire));
        store.close().await.expect("close");
    }

    #[tokio::test]
    async fn durable_commit_on_a_fenced_writer_is_never_acknowledged() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = writer_on(&objects).await;
        old.set_ack_level(AckLevel::Durable);
        commit_one(&old, b"before", b"v")
            .await
            .expect("commit before fencing");

        let new = writer_on(&objects).await; // fences `old`
        let result = commit_one(&old, b"after", b"v").await;
        assert!(
            result.is_err(),
            "a fenced writer acknowledged a durable commit: {result:?}"
        );
        new.close().await.expect("close new writer");
    }

    #[tokio::test]
    async fn fenced_resolves_and_wait_stops_waiting_once_fenced() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = writer_on(&objects).await;
        let new = writer_on(&objects).await; // fences `old`
                                             // A write makes the old writer try its WAL, which is where it notices.
        let _ = commit_one(&old, b"after", b"v").await;
        tokio::time::timeout(Duration::from_secs(10), old.fenced())
            .await
            .expect("fencing was never reported");

        // `WAIT 0` used to wait forever on a fenced writer.
        let waited = tokio::time::timeout(
            Duration::from_secs(5),
            old.await_until(write_handle(u64::MAX), Duration::ZERO),
        )
        .await
        .expect("WAIT 0 on a fenced writer should not block");
        assert_eq!(waited, Err(Error::Fenced));
        new.close().await.expect("close new writer");
    }

    /// Objects the compactor writes when it starts, under `shared-db/compactions`.
    async fn compactions_objects(objects: &Arc<dyn ObjectStore>) -> usize {
        use futures::TryStreamExt;
        let prefix = object_store::path::Path::from("shared-db/compactions");
        let listed: Vec<_> = objects.list(Some(&prefix)).try_collect().await.unwrap();
        listed.len()
    }

    #[tokio::test]
    async fn compactor_does_not_start_before_its_delay() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = SlateDb::build(
            "shared-db".to_string(),
            objects.clone(),
            None,
            None,
            Some(Duration::from_secs(3600)),
        )
        .await
        .expect("open writer");
        write(&db, b"k", b"v").await;
        assert_eq!(compactions_objects(&objects).await, 0);
        // Closing stops the compactor from starting at all.
        tokio::time::timeout(Duration::from_secs(10), db.close())
            .await
            .expect("close should not wait for the delay")
            .expect("close");
        assert_eq!(compactions_objects(&objects).await, 0);
    }

    #[tokio::test]
    async fn compactor_starts_after_its_delay_and_stops_on_close() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = writer_on(&objects).await;
        write(&db, b"k", b"v").await;
        tokio::time::timeout(Duration::from_secs(10), async {
            while compactions_objects(&objects).await == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("compactor never started");
        assert_eq!(read_value(&db, b"k").await.expect("read"), b"v");
        tokio::time::timeout(Duration::from_secs(10), db.close())
            .await
            .expect("close should stop the compactor")
            .expect("close");
    }

    #[test]
    fn cache_capacity_counts_the_caches_own_files_as_usable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let before = disk_capacity_bytes(dir.path()).expect("capacity");
        // Stand-in for a filled cache: 64 MiB actually written to disk.
        let mut file = std::fs::File::create(dir.path().join("foyer-storage-direct-fs-00000000"))
            .expect("create");
        let chunk = vec![1u8; 1 << 20];
        for _ in 0..64 {
            std::io::Write::write_all(&mut file, &chunk).expect("write");
        }
        file.sync_all().expect("sync");
        assert!(allocated_bytes(dir.path()) >= 64 << 20);
        let after = disk_capacity_bytes(dir.path()).expect("capacity");
        // Free space fell by 64 MiB but the capacity didn't: allow 8 MiB of
        // drift for whatever else is writing to this filesystem.
        let drift = before.abs_diff(after);
        assert!(drift < 8 << 20, "capacity moved by {drift} bytes");
    }

    #[tokio::test]
    async fn no_start_delay_leaves_compaction_to_a_separate_process() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = SlateDb::build("shared-db".to_string(), objects.clone(), None, None, None)
            .await
            .expect("open writer");
        write(&db, b"k", b"v").await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(compactions_objects(&objects).await, 0);

        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let compactor = tokio::spawn(run_compactor_on(
            "shared-db".to_string(),
            objects.clone(),
            async move {
                let _ = stopped.await;
            },
        ));
        tokio::time::timeout(Duration::from_secs(10), async {
            while compactions_objects(&objects).await == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("separate compactor never started");
        // The separate compactor doesn't fence the writer.
        write(&db, b"k2", b"v2").await;
        assert_eq!(read_value(&db, b"k2").await.expect("read"), b"v2");
        let _ = stop.send(());
        tokio::time::timeout(Duration::from_secs(10), compactor)
            .await
            .expect("compactor should stop")
            .expect("compactor task")
            .expect("compactor ran cleanly");
        db.close().await.expect("close");
    }

    #[tokio::test]
    async fn follower_promotes_and_sees_the_previous_writers_data() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = writer_on(&objects).await;
        write(&old, b"k", b"v").await;

        let mut follower = SlateFollower::build(
            "shared-db".to_string(),
            objects.clone(),
            None,
            Some(Duration::ZERO),
        )
        .await
        .expect("open follower");
        old.close().await.expect("old writer shuts down");

        let new = follower.promote().await.expect("promote");
        assert_eq!(read_value(&new, b"k").await.expect("read"), b"v");
        write(&new, b"k2", b"v2").await;
        new.close().await.expect("close");
    }

    #[tokio::test]
    async fn follower_close_releases_the_reader() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = writer_on(&objects).await;
        let mut follower = SlateFollower::build(
            "shared-db".to_string(),
            objects.clone(),
            None,
            Some(Duration::ZERO),
        )
        .await
        .expect("open follower");
        follower.close().await.expect("close follower");
        follower.close().await.expect("closing twice is harmless");
        writer.close().await.expect("close writer");
    }
}
