//! The write pipeline: store paths → chunks → packs → manifest commit.
//!
//! Runs on drain (action post-step or idle-exit). Steps:
//!
//! 1. Query path info from the store database for every buffered path,
//!    expanded to its runtime closure unless disabled.
//! 2. Filter: invalid paths, upstream-signed paths (when the upstream
//!    cache filter is enabled; derivation closures bypass it unless
//!    explicitly configured otherwise), paths already in the manifest
//!    (those get their `last_pushed` clock bumped instead).
//! 3. Chunk each new path (FastCDC over NAR events) and verify the chunked
//!    representation reproduces the NAR hash recorded by Nix.
//! 4. Pack new chunks, upload the pack (Twirp reserve → Azure PUT →
//!    finalize; `already_exists` means an identical pack is already there).
//! 5. Commit the manifest: new path entries, chunk locations, pack ref, and
//!    the root for this branch+system = pushed ∪ accessed paths.
//!    SaveMutable handles write conflicts by re-merging.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::chunker::{self, PackBuilder, chunk_path, compress_chunks, nar_hash_from_chunks};
use crate::gha::Error as GhaError;
use crate::gha::blob;
use crate::gha::savemutable::SaveMutable;
use crate::gha::twirp::{DownloadUrl, Reservation, TwirpClient};
use crate::manifest::{Manifest, PackHash, PackInfo, PathEntry, PathHash, Root, TOMBSTONE_TTL};
use crate::pathinfo::{Error as PathInfoError, Lookup, PathInfo, StoreDatabase};
use crate::protocol::DrainStats;
use crate::refnorm::RefTable;
use crate::substituter::ManifestStore;
use crate::upstream::UpstreamFilter;
use futures_util::{StreamExt as _, TryStreamExt as _};

/// SaveMutable family prefix for the manifest ("m3" → keys `m3#1`, `m3#2`,
/// …). Bumped on every chunk-format change, because old chunks never dedup
/// against new ones: "m" → "m2" for reference normalization, "m2" → "m3"
/// for the 64/256/1024 KiB FastCDC parameters. A fresh namespace ignores
/// the old manifest rather than carrying dead entries forward; its
/// orphaned packs age out through GC and eviction.
pub const MANIFEST_PREFIX: &str = "m3";

/// Compressed bytes per pack before a new pack is started.
pub const PACK_TARGET_SIZE: u64 = 64 * 1024 * 1024;

/// How many packs upload concurrently during a drain.
const UPLOAD_CONCURRENCY: usize = 4;

/// Upper bound on paths chunked and NAR-verified concurrently; the actual
/// width is capped at the CPU count.
const CHUNK_CONCURRENCY: usize = 32;

/// Upper bound on the summed NAR size of paths chunked and verified
/// concurrently. The path-count cap alone does not bound memory: a few
/// multi-hundred-MiB paths in flight at once would stack their buffers.
/// Large paths serialize against this budget instead; small paths are
/// unaffected.
const CHUNK_INFLIGHT_NAR_BYTES: u64 = 1024 * 1024 * 1024;

/// Semaphore permits for one path's chunk-and-verify stage: its NAR size,
/// clamped so a path larger than the whole budget still runs (alone).
fn chunk_permits(nar_size: u64) -> u32 {
    nar_size.clamp(1, CHUNK_INFLIGHT_NAR_BYTES) as u32
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("GHA cache error: {0}")]
    Gha(#[from] GhaError),

    #[error("chunking error: {0}")]
    Chunker(#[from] chunker::Error),

    #[error("manifest error: {0}")]
    Manifest(#[from] crate::manifest::Error),

    #[error("store database error: {0}")]
    PathInfo(#[from] PathInfoError),
}

/// Shared record of paths served through the substituter.
///
/// narinfo hits double as the liveness signal: an accessed path joins this
/// run's root even though it was not rebuilt, which keeps it (and its
/// closure) alive across GC. The substituter records hits; the pipeline
/// reads a snapshot at drain time.
///
/// Cloning is cheap (shared state): the daemon hands one clone to the
/// substituter and keeps one for drains.
#[derive(Debug, Default, Clone)]
pub struct AccessLog {
    inner: Arc<Mutex<BTreeSet<PathHash>>>,
}

impl AccessLog {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that a path was served (or asked for and found).
    pub fn record(&self, hash: PathHash) {
        self.inner
            .lock()
            .expect("access log lock poisoned")
            .insert(hash);
    }

    /// All paths accessed so far.
    pub fn snapshot(&self) -> BTreeSet<PathHash> {
        self.inner.lock().expect("access log lock poisoned").clone()
    }
}

/// The Nix system string for the machine hestia runs on
/// (`x86_64-linux`, `aarch64-darwin`, …).
pub fn current_system() -> String {
    let os = match std::env::consts::OS {
        "macos" => "darwin",
        os => os,
    };
    // Rust arch names diverge from Nix system spellings on some platforms;
    // the value defaults the manifest root key, so an unmapped spelling
    // fragments (or collides) GC roots against jobs passing --system with
    // the Nix spelling.
    let arch = match std::env::consts::ARCH {
        "x86" => "i686",
        // Rust reports "arm" for all 32-bit ARM; armv7l is the common
        // case. armv6l hosts must pass --system explicitly.
        "arm" => "armv7l",
        arch => arch,
    };
    format!("{arch}-{os}")
}

/// Manifest root key for a branch + system pair, e.g. `main-x86_64-linux`.
pub fn root_key(branch: &str, system: &str) -> String {
    format!("{branch}-{system}")
}

/// Current unix time in seconds.
pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before 1970")
        .as_secs()
}

/// Decode a stored manifest blob, falling back to an empty manifest when
/// the blob is corrupt (truncated upload, garbage data, eviction race).
///
/// A corrupt manifest must never make the daemon fail: every drain and
/// every substituter lookup goes through it, so failing here would break
/// caching for the repository until someone deletes the entry by hand.
/// Starting from an empty manifest instead means cache misses (paths get
/// rebuilt and re-pushed) and the next commit overwrites the corrupt
/// version — self-healing, never CI-breaking.
pub fn decode_manifest_or_empty(data: &[u8]) -> Manifest {
    match Manifest::decode(data) {
        Ok(manifest) => manifest,
        Err(err) => {
            eprintln!(
                "hestia: stored manifest is corrupt ({err}); starting from an empty manifest \
                 (previously cached paths will be rebuilt and re-pushed)"
            );
            Manifest::new()
        }
    }
}

/// Salted re-uploads tried after a pack key turns out to be unreadable.
const UNREADABLE_PACK_RETRIES: u64 = 3;

/// Upload one pack blob (Twirp reserve → Azure PUT → finalize); shared by
/// the write pipeline and GC repack. Returns the pack as stored and whether
/// it was transferred: `false` when the cache already has it, because pack
/// keys are content-addressed and an existing entry holds identical content.
///
/// The no-op case touches the existing pack (1-byte Range read): the
/// caller now depends on an entry it never transferred, and the touch
/// resets the LRU clock and makes the dependency visible to GC's recency
/// guard — without it, a concurrent GC could delete the pack before this
/// writer commits the manifest referencing it (see docs/gc.als).
///
/// A finalized upload is also looked up before it counts: a service can
/// accept a finalize and still never serve the entry (Blacksmith did, for
/// one of two packs one drain uploaded).
///
/// A key can exist without being readable from this ref: the cache service
/// may refuse the reservation for an entry written from another scope (or
/// one that is reserved but was never finalized) while lookups from here
/// miss it. Committing such a key would make the manifest claim data its
/// readers cannot fetch, so the same chunks are re-uploaded under a salted
/// key this ref can read instead. A pack whose hash is in `retired` (a
/// manifest tombstone) is salted before the first attempt.
pub async fn upload_pack(
    twirp: &TwirpClient,
    http: &reqwest::Client,
    pack: chunker::Pack,
    retired: &BTreeSet<PackHash>,
) -> Result<(chunker::Pack, bool), GhaError> {
    let original = pack;
    let mut pack = original.clone();
    let mut salt = 0;
    while retired.contains(&pack.hash) {
        salt += 1;
        pack = original.salted(salt);
    }
    let first_salt = salt;
    let mut unconfirmed_uploads = 0;
    loop {
        let key = pack.cache_key();
        let uploaded = match twirp.create_cache_entry(&key).await? {
            Reservation::Created { upload_url } => {
                twirp
                    .upload_and_finalize(http, &key, upload_url, pack.data.clone())
                    .await?;
                true
            }
            Reservation::AlreadyExists => false,
        };
        // Lookups lag behind a finalize, so a fresh upload gets a few
        // tries; an existing key is judged by one lookup.
        let lookups = if uploaded { FRESH_PACK_LOOKUPS } else { 1 };
        let readable = readable_url(twirp, &key, lookups).await?;
        if debug_enabled() {
            eprintln!(
                "hestia upload: {key} ({} bytes, {} chunks) {}, {}",
                pack.data.len(),
                pack.chunks.len(),
                if uploaded {
                    "uploaded"
                } else {
                    "already existed"
                },
                if readable.is_some() {
                    "readable"
                } else {
                    "not readable"
                }
            );
        }
        if let Some(url) = readable {
            if !uploaded {
                blob::get(http, &url, Some(0..1)).await?;
            }
            return Ok((pack, uploaded));
        }
        if uploaded {
            unconfirmed_uploads += 1;
            // Lag and loss look alike from here; a second unconfirmed upload
            // is lag, and the substituter's miss detection heals a real loss.
            if unconfirmed_uploads > 1 {
                eprintln!("hestia: pack key {key} is not visible yet; trusting its finalize");
                return Ok((pack, true));
            }
        }
        if salt - first_salt == UNREADABLE_PACK_RETRIES {
            return Err(GhaError::InvalidResponse(format!(
                "pack key {key} is not readable from this ref, \
                 even after {UNREADABLE_PACK_RETRIES} salted re-uploads"
            )));
        }
        salt += 1;
        eprintln!(
            "hestia: pack key {key} is not readable from this ref{}; \
             re-uploading under a salted key",
            if uploaded {
                " after its upload was finalized"
            } else {
                ""
            }
        );
        pack = original.salted(salt);
    }
}

/// A pack younger than this that a lookup misses may only be lagging.
const YOUNG_PACK_SECS: u64 = 10 * 60;

/// Lookups a just-finalized pack gets before it is judged lost, one
/// [`FRESH_PACK_LOOKUP_DELAY`] apart.
const FRESH_PACK_LOOKUPS: u32 = 5;
const FRESH_PACK_LOOKUP_DELAY: std::time::Duration = std::time::Duration::from_secs(1);

/// The download URL of `key`, or `None` if `lookups` lookups all miss.
async fn readable_url(
    twirp: &TwirpClient,
    key: &str,
    lookups: u32,
) -> Result<Option<String>, GhaError> {
    for attempt in 1..=lookups {
        if let DownloadUrl::Hit { url, .. } = twirp.get_download_url(key, &[]).await? {
            return Ok(Some(url));
        }
        if attempt < lookups {
            tokio::time::sleep(FRESH_PACK_LOOKUP_DELAY).await;
        }
    }
    Ok(None)
}

/// Whether `HESTIA_DEBUG` asks for cache diagnostics in the daemon log.
fn debug_enabled() -> bool {
    std::env::var_os("HESTIA_DEBUG").is_some()
}

/// `HESTIA_DEBUG`: for every pack one merge source tombstones, log
/// each other source that still locates chunks in it. A merge must drop
/// those locations; this shows where a reinstated one would come from.
fn log_merge_sources(sources: &[(&str, &Manifest)]) {
    let gone: BTreeSet<PackHash> = sources
        .iter()
        .flat_map(|(_, manifest)| manifest.gone_packs.keys().copied())
        .collect();
    for (name, manifest) in sources {
        let mut stale: BTreeMap<PackHash, usize> = BTreeMap::new();
        for location in manifest.chunks.values() {
            if gone.contains(&location.pack) {
                *stale.entry(location.pack).or_default() += 1;
            }
        }
        eprintln!(
            "hestia merge: {name}: {} paths, {} packs, {} tombstones, {} locations in packs \
             another source tombstoned",
            manifest.paths.len(),
            manifest.packs.len(),
            manifest.gone_packs.len(),
            stale.values().sum::<usize>()
        );
        for (pack, count) in stale {
            eprintln!(
                "hestia merge: {name} still locates {count} chunks in tombstoned {}",
                chunker::pack_cache_key(&pack)
            );
        }
    }
}

/// Everything the pipeline needs to talk to the world.
pub struct PipelineContext {
    pub twirp: TwirpClient,
    pub http: reqwest::Client,
    pub store: StoreDatabase,
    pub upstream: UpstreamFilter,
    /// Expand hooked paths to their runtime closure before pushing.
    /// Substituted dependencies never trigger the post-build-hook, so
    /// without expansion they are never cached.
    pub expand_closure: bool,
    /// Apply the upstream filter to derivation closure members instead of
    /// keeping those closures self-contained.
    pub filter_drv_closures: bool,
    /// Manifest root key, e.g. `main-x86_64-linux`.
    pub root_key: String,
    /// Workflow run id (`$GITHUB_RUN_ID`); see [`Root::merge`].
    pub run_id: Option<String>,
    /// SaveMutable family prefix (always [`MANIFEST_PREFIX`] in production;
    /// tests use distinct prefixes to isolate scenarios).
    pub manifest_prefix: String,
    /// Compressed bytes per pack ([`PACK_TARGET_SIZE`] in production; tests
    /// use small values to exercise pack splitting).
    pub pack_target_size: u64,
    /// The write pipeline is skipped so a drain is a clean no-op. Set by
    /// `serve --read-only`, or by a background probe at startup
    /// ([`crate::serve`]) when the runtime token has no writable cache
    /// scope (`check_run`, fork `pull_request`) and the first reservation
    /// would fail anyway.
    pub read_only: Arc<AtomicBool>,
    /// Where committed manifests are published for the substituter.
    ///
    /// Read-your-writes: the cache service's lookups are eventually
    /// consistent, so re-loading the manifest right after a commit can
    /// return a stale version that misses the paths this very drain just
    /// pushed. Publishing the committed manifest directly guarantees the
    /// substituter can serve them immediately.
    pub publish: Option<ManifestStore>,
}

/// One new path, fully prepared for upload.
struct PreparedPath {
    hash: PathHash,
    entry: PathEntry,
}

/// A path that chunked and passed NAR verification.
struct ReadyPath {
    info: PathInfo,
    chunked: chunker::ChunkedPath,
    nar_hash: crate::manifest::NarHash,
    nar_size: u64,
    elapsed: std::time::Duration,
}

/// Result of the concurrent chunk-and-verify stage for one path.
enum Verified {
    // Boxed: far larger than the failure variants.
    Ready(Box<ReadyPath>),
    ChunkFailed,
    VerifyFailed,
}

impl PipelineContext {
    fn save_mutable(&self) -> SaveMutable<'_> {
        SaveMutable::new(&self.twirp, &self.http, &self.manifest_prefix)
    }

    /// Load the current manifest, or an empty one if none exists yet or
    /// the stored blob is corrupt (see [`decode_manifest_or_empty`]).
    pub async fn load_manifest(&self) -> Result<Manifest, Error> {
        Ok(self.load_manifest_versioned().await?.1)
    }

    /// Like [`Self::load_manifest`], but also returns the SaveMutable index
    /// the manifest was loaded from (0 when none exists yet).
    pub async fn load_manifest_versioned(&self) -> Result<(u64, Manifest), Error> {
        match self.save_mutable().load().await? {
            Some(entry) => Ok((entry.index, decode_manifest_or_empty(&entry.data))),
            None => Ok((0, Manifest::new())),
        }
    }

    /// Run the write pipeline.
    ///
    /// `paths`: absolute store paths buffered from hooks.
    /// `accessed`: path hashes recorded by the substituter ([`AccessLog`]).
    /// `now`: unix timestamp for all clocks written by this run.
    pub async fn run(
        &self,
        paths: BTreeSet<String>,
        accessed: BTreeSet<PathHash>,
        now: u64,
    ) -> Result<DrainStats, Error> {
        let mut stats = DrainStats {
            paths_received: paths.len(),
            ..DrainStats::default()
        };

        if paths.is_empty() && accessed.is_empty() {
            return Ok(stats);
        }

        if self.read_only.load(Ordering::Relaxed) {
            return Ok(stats);
        }

        let load_started = std::time::Instant::now();
        let (loaded_version, loaded) = self.load_manifest_versioned().await?;

        // Read-your-writes: cache lookups may lag behind this daemon's own
        // commits, so fold in the manifest we are currently serving (it is
        // at least as new as anything we wrote).
        let (known_version, known) = match &self.publish {
            Some(store) => store.versioned(),
            None => (0, Manifest::new()),
        };
        // Packs this daemon could not read become tombstones in the commit,
        // so no writer's merge restores them.
        let mut tombstones = Manifest {
            gone_packs: match &self.publish {
                Some(store) => store
                    .missing_packs()
                    .into_iter()
                    .map(|pack| (pack, now))
                    .collect(),
                None => BTreeMap::new(),
            },
            ..Manifest::new()
        };
        if debug_enabled() {
            eprintln!(
                "hestia drain: loaded m3#{loaded_version}, serving m3#{known_version}, \
                 tombstoning {} unreadable packs",
                tombstones.gone_packs.len()
            );
            for pack in tombstones.gone_packs.keys() {
                eprintln!("hestia drain: tombstone {}", chunker::pack_cache_key(pack));
            }
            log_merge_sources(&[("loaded", &loaded), ("serving", &known)]);
        }
        // `current` is the basis for every dedup decision below; the commit
        // at the end must include all of it (see the merge closure).
        let mut current = loaded.merge(known).merge(tombstones.clone());
        // A path that cannot be served is not cached, whatever the manifest
        // lists: it is pushed again if this run has it.
        let unservable = current.unservable_paths();
        let pruned = !unservable.is_empty();
        for path in &unservable {
            current.paths.remove(path);
        }
        // Pack keys are content addresses; one that was dropped as unreadable
        // must not be committed again, so such a pack is stored salted.
        let retired: BTreeSet<PackHash> = current.gone_packs.keys().copied().collect();
        // Reservation floor: never reserve at or below a version we have
        // already seen, even when commit-time lookups regress below it
        // (non-monotonic eventually consistent reads).
        let floor = known_version.max(loaded_version);

        // Blocking sqlite I/O happens off the async runtime.
        let store = self.store.clone();
        let expand_closure = self.expand_closure;
        let filter_drv_closures = self.filter_drv_closures;
        let (lookups, upstream_filter_bypass) = tokio::task::spawn_blocking(move || {
            let bypass_roots: BTreeSet<String> = if expand_closure && !filter_drv_closures {
                paths
                    .iter()
                    .filter(|path| path.ends_with(".drv"))
                    .cloned()
                    .collect()
            } else {
                BTreeSet::new()
            };
            let lookups = if expand_closure {
                store.query_closure(paths)?
            } else {
                store.query_batch(paths)?
            };
            let bypass: BTreeSet<String> = store
                .query_closure(bypass_roots)?
                .into_iter()
                .map(|(path, _)| path)
                .collect();
            Ok::<_, PathInfoError>((lookups, bypass))
        })
        .await
        .expect("store database query task panicked")?;

        let mut root_paths: BTreeSet<PathHash> = accessed;
        // Existing entries whose last_pushed clock gets bumped (dedup-skips).
        let mut bumped: BTreeMap<PathHash, PathEntry> = BTreeMap::new();
        // Paths that need chunking + upload.
        let mut to_push: Vec<(String, PathInfo)> = Vec::new();

        for (path, lookup) in lookups {
            let info = match lookup {
                Lookup::Found(info) => *info,
                Lookup::Unknown => {
                    eprintln!("hestia: skipping {path}: not a valid path in the local store");
                    stats.skipped_invalid += 1;
                    continue;
                }
                Lookup::Malformed { reason } => {
                    eprintln!("hestia: skipping {path}: {reason}");
                    stats.skipped_invalid += 1;
                    continue;
                }
            };

            if !upstream_filter_bypass.contains(&path)
                && self.upstream.is_upstream_signed(&info.signatures)
            {
                stats.skipped_upstream += 1;
                continue;
            }

            let hash = info.path_hash();

            if let Some(existing) = current.paths.get(&hash) {
                // Already stored: bump the push clock so push-TTL-based
                // liveness keeps protecting it.
                root_paths.insert(hash);
                let mut entry = existing.clone();
                entry.last_pushed = now;
                bumped.insert(hash, entry);
                stats.skipped_existing += 1;
                continue;
            }

            to_push.push((path, info));
        }

        stats.load_ms = load_started.elapsed().as_millis() as u64;

        // Three stages joined below, each feeding the next over a bounded
        // channel: prepare (chunk + verify concurrently, then dedup),
        // pack (compress concurrently, then seal packs), upload. The
        // CPU-heavy chunk/verify and compress steps run across cores; the
        // dedup and packing glue is serial but cheap.
        let concurrency = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .min(CHUNK_CONCURRENCY);
        let (chunks_tx, chunks_rx) = tokio::sync::mpsc::channel::<Vec<chunker::Chunk>>(concurrency);
        let (pack_tx, pack_rx) = tokio::sync::mpsc::channel::<chunker::Pack>(2);

        let prepare = async {
            let mut prepared: Vec<PreparedPath> = Vec::new();
            // Summed as a Duration, converted once: per-path as_millis()
            // truncation would underreport drains of many small paths.
            let mut chunk_time = std::time::Duration::ZERO;
            let mut failed_chunking = 0usize;
            let mut failed_verification = 0usize;
            // Chunks already emitted for this batch (cross-path dedup).
            let mut batch_chunks: BTreeSet<crate::manifest::ChunkHash> = BTreeSet::new();
            // Packs a pushed path would dedup against, looked up once each.
            // The substituter stops at the first dead pack of a path, so a
            // path pushed again can still lean on other dead packs that
            // nobody tried to read.
            let mut pack_readable: BTreeMap<PackHash, bool> = BTreeMap::new();

            // Per-path work is single-threaded, so running several at once
            // is what fills the cores. Chunking or verification failures are
            // skipped, not propagated: a pipeline error would re-buffer the
            // whole batch, and a deterministic failure would then keep every
            // later drain (including the shutdown drain) from caching
            // anything.
            let inflight = Arc::new(tokio::sync::Semaphore::new(
                CHUNK_INFLIGHT_NAR_BYTES as usize,
            ));
            let mut verified = futures_util::stream::iter(to_push)
                .map(|(path, info)| {
                    let inflight = inflight.clone();
                    tokio::spawn(async move {
                        let _permit = inflight
                            .acquire_many(chunk_permits(info.nar_size))
                            .await
                            .expect("in-flight NAR byte semaphore is never closed");
                        let started = std::time::Instant::now();
                        // The path's own references drive both normalization
                        // (so chunks stay stable across dependency-hash
                        // changes) and the read-side restore.
                        let refs = RefTable::new(&info.references);
                        let chunked = match chunk_path(&path, &refs).await {
                            Ok(chunked) => chunked,
                            Err(err) => {
                                eprintln!("hestia: NOT uploading {path}: chunking failed: {err}");
                                return Verified::ChunkFailed;
                            }
                        };
                        let chunk_map = chunked.chunk_map();
                        // Integrity gate: the chunked representation must
                        // reproduce the NAR hash Nix recorded. A mismatch
                        // means hestia would serve corrupt data; never upload.
                        let (nar_hash, nar_size) =
                            match nar_hash_from_chunks(&chunked.tree, &chunk_map, &refs).await {
                                Ok(result) => result,
                                Err(err) => {
                                    eprintln!(
                                        "hestia: NOT uploading {path}: NAR replay failed: {err}"
                                    );
                                    return Verified::ChunkFailed;
                                }
                            };
                        if nar_hash != info.nar_hash || nar_size != info.nar_size {
                            eprintln!(
                                "hestia: NOT uploading {path}: chunked NAR hash {nar_hash} (size \
                                 {nar_size}) does not match the store's record {} (size {}); \
                                 this indicates a chunker bug or store corruption",
                                info.nar_hash, info.nar_size
                            );
                            return Verified::VerifyFailed;
                        }
                        Verified::Ready(Box::new(ReadyPath {
                            info,
                            chunked,
                            nar_hash,
                            nar_size,
                            elapsed: started.elapsed(),
                        }))
                    })
                })
                .buffer_unordered(concurrency);

            while let Some(joined) = verified.next().await {
                let ready = match joined.expect("chunk task panicked") {
                    Verified::Ready(ready) => ready,
                    Verified::ChunkFailed => {
                        failed_chunking += 1;
                        continue;
                    }
                    Verified::VerifyFailed => {
                        failed_verification += 1;
                        continue;
                    }
                };
                let ReadyPath {
                    info,
                    chunked,
                    nar_hash,
                    nar_size,
                    elapsed,
                } = *ready;
                chunk_time += elapsed;

                let relied: BTreeSet<PackHash> = chunked
                    .chunks
                    .iter()
                    .filter_map(|chunk| current.chunks.get(&chunk.hash).map(|l| l.pack))
                    .collect();
                for pack in relied {
                    if let std::collections::btree_map::Entry::Vacant(slot) =
                        pack_readable.entry(pack)
                    {
                        let key = chunker::pack_cache_key(&pack);
                        slot.insert(readable_url(&self.twirp, &key, 1).await?.is_some());
                    }
                }
                let new_chunks: Vec<chunker::Chunk> = chunked
                    .chunks
                    .into_iter()
                    .filter(|chunk| {
                        let stored = current
                            .chunks
                            .get(&chunk.hash)
                            .is_some_and(|location| pack_readable[&location.pack]);
                        !stored && batch_chunks.insert(chunk.hash)
                    })
                    .collect();

                prepared.push(PreparedPath {
                    hash: info.path_hash(),
                    entry: PathEntry {
                        // Verbatim, including any self-reference: this list
                        // becomes the narinfo References line, and stripping
                        // self would diverge substituted clients' store
                        // metadata from the builder's.
                        references: info.references,
                        store_path: info.store_path,
                        nar_hash,
                        nar_size,
                        ca: info.ca,
                        deriver: info.deriver,
                        tree: chunked.tree,
                        last_reachable: 0,
                        last_pushed: now,
                    },
                });

                if !new_chunks.is_empty() && chunks_tx.send(new_chunks).await.is_err() {
                    // Packer gone: it failed, and try_join below reports its
                    // error; stop producing.
                    break;
                }
            }
            drop(chunks_tx);
            let unreadable: Vec<PackHash> = pack_readable
                .into_iter()
                .filter(|(_, readable)| !readable)
                .map(|(pack, _)| pack)
                .collect();
            Ok::<_, Error>((
                prepared,
                chunk_time,
                failed_chunking,
                failed_verification,
                unreadable,
            ))
        };

        let pack = async {
            let mut pack_time = std::time::Duration::ZERO;
            let mut builder = PackBuilder::new();
            // Compress paths' new-chunk sets concurrently; frames arrive out
            // of order, which is fine -- packs are content-addressed.
            let chunk_stream = futures_util::stream::unfold(chunks_rx, |mut rx| async move {
                rx.recv().await.map(|chunks| (chunks, rx))
            });
            let compressed = chunk_stream
                .map(|new_chunks| tokio::task::spawn_blocking(move || compress_chunks(new_chunks)))
                .buffer_unordered(concurrency);
            tokio::pin!(compressed);

            'pack: while let Some(joined) = compressed.next().await {
                let frames = joined.expect("compression task panicked")?;
                let mut pack_started = std::time::Instant::now();
                for frame in frames {
                    builder.add_compressed(frame.hash, &frame.frame, frame.uncompressed_size);
                    if builder.compressed_size() >= self.pack_target_size {
                        let sealed = std::mem::take(&mut builder).finish();
                        // Pause the pack timer across the send: a full
                        // channel blocks on upload backpressure, which must
                        // not be booked as packing time.
                        pack_time += pack_started.elapsed();
                        if pack_tx.send(sealed).await.is_err() {
                            break 'pack;
                        }
                        pack_started = std::time::Instant::now();
                    }
                }
                pack_time += pack_started.elapsed();
            }
            if !builder.is_empty() {
                let _ = pack_tx.send(builder.finish()).await;
            }
            // pack_tx drops here, ending the uploader's stream.
            drop(pack_tx);
            Ok::<_, Error>(pack_time)
        };

        let upload_started = std::time::Instant::now();
        let retired = &retired;
        let consumer = async {
            let pack_stream = futures_util::stream::unfold(pack_rx, |mut rx| async move {
                rx.recv().await.map(|pack| (pack, rx))
            });
            pack_stream
                .map(|pack| async move {
                    let (mut pack, uploaded) =
                        upload_pack(&self.twirp, &self.http, pack, retired).await?;
                    // Only metadata is read after upload; dropping the blob
                    // here keeps peak memory bounded by the in-flight packs
                    // instead of growing with the drain's total compressed
                    // size.
                    let size = pack.data.len() as u64;
                    pack.data = bytes::Bytes::new();
                    Ok::<_, Error>((uploaded, size, pack))
                })
                .buffer_unordered(UPLOAD_CONCURRENCY)
                .try_collect::<Vec<(bool, u64, chunker::Pack)>>()
                .await
        };

        let (
            (prepared, chunk_time, failed_chunking, failed_verification, unreadable),
            pack_time,
            uploads,
        ) = tokio::try_join!(prepare, pack, consumer)?;
        // A miss on a young pack can be lookup lag: its chunks were packed
        // again above, but only an older pack is judged gone.
        for pack in unreadable {
            let young = current
                .packs
                .get(&pack)
                .is_some_and(|info| now.saturating_sub(info.created) < YOUNG_PACK_SECS);
            if debug_enabled() {
                eprintln!(
                    "hestia drain: {} is not readable{}",
                    chunker::pack_cache_key(&pack),
                    if young {
                        " (young, not tombstoned)"
                    } else {
                        "; tombstoning it"
                    }
                );
            }
            if !young {
                tombstones.gone_packs.insert(pack, now);
            }
        }
        stats.failed_chunking += failed_chunking;
        stats.failed_verification += failed_verification;
        stats.chunk_ms = chunk_time.as_millis() as u64;
        stats.pack_ms = pack_time.as_millis() as u64;
        // Paths the producer rejected (failed verification or chunking)
        // must not enter the committed root: it would pin hashes the
        // manifest cannot serve.
        root_paths.extend(prepared.iter().map(|path| path.hash));
        // Stage times overlap now: chunk/pack are producer busy times,
        // upload is the wall time of the whole pipelined section.
        stats.upload_ms = upload_started.elapsed().as_millis() as u64;

        let mut delta = Manifest::new();
        let mut packs: Vec<(u64, chunker::Pack)> = Vec::new();
        for (uploaded, size, pack) in uploads {
            if uploaded {
                stats.packs_uploaded += 1;
                stats.bytes_uploaded += size;
            }
            packs.push((size, pack));
        }
        stats.new_chunks = packs.iter().map(|(_, pack)| pack.chunks.len()).sum();

        for (size, pack) in &packs {
            for (chunk_hash, location) in pack.locations() {
                delta.chunks.insert(chunk_hash, location);
            }
            delta.packs.insert(
                pack.hash,
                PackInfo {
                    size: *size,
                    created: now,
                    tier: 0,
                },
            );
        }

        for path in prepared {
            stats.pushed += 1;
            delta.paths.insert(path.hash, path.entry);
        }
        delta.paths.extend(bumped);

        delta = delta.merge(tombstones);

        if delta.paths.is_empty() && root_paths.is_empty() {
            // Everything was filtered out; nothing worth a manifest version.
            return Ok(stats);
        }

        delta.roots.insert(
            self.root_key.clone(),
            Root {
                paths: root_paths,
                updated: now,
                run_id: self.run_id.clone(),
            },
        );

        // Skip commits that would only refresh the root's `updated` clock:
        // the access log is never cleared and the SIGTERM final drain runs
        // unconditionally, so otherwise every job that substituted a path
        // burns a redundant manifest version at teardown. Only skip when
        // the committed root comes from this very run: a CI job lives far
        // shorter than the root TTL, so the stale clock cannot expire the
        // root. Without a run id (local builds) always commit, because the
        // clock drives root-TTL liveness in GC.
        let refresh_only = !pruned && {
            let mut probe = current.clone().merge(delta.clone());
            match (
                probe.roots.get_mut(&self.root_key),
                current.roots.get(&self.root_key),
            ) {
                (Some(probed), Some(committed))
                    if self.run_id.is_some() && committed.run_id == self.run_id =>
                {
                    probed.updated = committed.updated;
                    probe == current
                }
                _ => false,
            }
        };
        if refresh_only {
            return Ok(stats);
        }

        // The merge closure keeps the manifest it encoded so the committed
        // version can be published without re-loading it from the cache.
        let commit_started = std::time::Instant::now();
        let mut committed: Option<Manifest> = None;
        let debug_merge = debug_enabled();
        let version = self
            .save_mutable()
            .save_with_floor(floor, |existing| {
                // A corrupt base manifest is replaced, not merged with: the
                // commit must not fail because of it (never crash CI).
                let base = match existing {
                    Some(entry) => decode_manifest_or_empty(&entry.data),
                    None => Manifest::new(),
                };
                // `current` covers the gap when `existing` is a stale read:
                // the commit must contain everything the dedup decisions
                // above were based on. Merging anything less can drop a
                // concurrent writer's paths and leave this delta's entries
                // referencing chunks whose locations are missing (dangling,
                // unservable, and never healed because later drains see the
                // path as already stored).
                if debug_merge {
                    log_merge_sources(&[("base", &base), ("current", &current), ("delta", &delta)]);
                }
                let mut merged = base.merge(current.clone()).merge(delta.clone());
                // Writers prune too: on a cache gc cannot list, nothing else would.
                merged.expire_tombstones(now, TOMBSTONE_TTL);
                // The tombstones took the dead locations; paths left without
                // one are unservable and would only be skipped as cached.
                for path in merged.unservable_paths() {
                    merged.paths.remove(&path);
                }
                let encoded = merged
                    .encode()
                    .map_err(|err| GhaError::InvalidResponse(err.to_string()))?;
                committed = Some(merged);
                Ok(encoded)
            })
            .await?;
        stats.commit_ms = commit_started.elapsed().as_millis() as u64;
        stats.manifest_version = version;

        // Publish exactly what was committed (includes concurrent writers'
        // paths, since the merge ran against the latest visible version).
        if let (Some(store), Some(manifest)) = (&self.publish, committed) {
            store.set_version(manifest, version);
            store.packs_stored(delta.packs.keys().copied());
        }

        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_system_matches_nix_convention() {
        // Assert the arch-os shape rather than enumerating blessed values:
        // the function must work on any host the binary is built for.
        let system = current_system();
        let (arch, os) = system.split_once('-').expect("system has arch-os form");
        assert!(!arch.is_empty() && !os.is_empty(), "system: {system}");
        assert!(!["x86", "arm", "macos"].contains(&arch), "arch: {arch}");
        assert_ne!(os, "macos", "os must use the Nix spelling");
    }

    #[test]
    fn chunk_permits_clamp_to_the_budget() {
        assert_eq!(chunk_permits(0), 1);
        assert_eq!(chunk_permits(4096), 4096);
        // A path bigger than the whole budget must still get permits it can
        // actually acquire (it runs alone).
        assert_eq!(u64::from(chunk_permits(u64::MAX)), CHUNK_INFLIGHT_NAR_BYTES);
    }

    #[test]
    fn root_key_layout() {
        assert_eq!(root_key("main", "x86_64-linux"), "main-x86_64-linux");
        assert_eq!(
            root_key("feature/foo", "aarch64-darwin"),
            "feature/foo-aarch64-darwin"
        );
    }

    #[test]
    fn access_log_is_shared_between_clones() {
        let log = AccessLog::new();
        let clone = log.clone();
        assert!(log.snapshot().is_empty());

        let hash: PathHash = "00000000000000000000000000000000"
            .parse()
            .expect("valid path hash");
        clone.record(hash);

        assert_eq!(log.snapshot(), BTreeSet::from([hash]));
        // Recording the same hash twice is idempotent.
        log.record(hash);
        assert_eq!(log.snapshot().len(), 1);
    }
}
