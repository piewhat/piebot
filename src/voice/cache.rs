//! On-disk media cache for downloaded tracks: a content-addressed object store
//! with symlinked video ids.
//!
//! Every finished download becomes an immutable *object* named by the SHA-256
//! of its bytes (`<dir>/objects/<hex>`), and the video id is a symlink to it
//! (`<dir>/<video_id>.media` -> `objects/<hex>`) — a Nix-store-style layout.
//! Two ids whose downloads are byte-identical share one object (dedupe), and a
//! later prepare of the same track reuses the file without running yt-dlp or
//! fetching the stream again (replaying a saved playlist is free). The stored
//! `saved_playlist_tracks.identifier` is already the key, so no database change
//! is needed.
//!
//! Callers keep seeing `<dir>/<video_id>.media`: a path that `exists()`, can be
//! handed to FFmpeg, pinned, or invalidated exactly as before. Link targets are
//! *relative* (`objects/<hex>`) so the directory can be mounted at a different
//! path (a Docker volume) without invalidating the links.
//!
//! [`MediaCache::evict`] is the garbage collector over that store: it unlinks
//! entries past the age limit (`MEDIA_CACHE_MAX_AGE_DAYS`) and, while the cache
//! is over the size cap (`MEDIA_CACHE_MAX_BYTES`), oldest-link-mtime-first (a
//! cache hit recreates the link, so the LRU clock is the link's own mtime and
//! this is an LRU-ish order). An object is deleted when its last link goes, and
//! an object that no link points at is collected. Two kinds of entries are
//! never evicted: links modified within [`MEDIA_CACHE_EVICTION_GRACE`] (a live
//! prepare may be about to open one, or it was just inserted), and entries the
//! voice session has pinned with [`MediaCache::pin`] — the currently playing
//! track's media, so a long track older than the grace window cannot be evicted
//! out from under FFmpeg; a pinned link also keeps its object alive for every
//! other id sharing it.
//!
//! Legacy flat regular `<video_id>.media` files (the pre-object-store layout)
//! are still cache hits and are reaped by the same collector; there is no
//! migration.
//!
//! A [`MediaCache`] clone shares its configuration and its pin set, so a
//! cloned resolver sees the same pins as the original.

use std::{
    collections::{HashMap, HashSet},
    io::Read,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use sha2::{Digest, Sha256};
use tracing::warn;

use super::ytdlp::is_valid_video_id;

/// Environment variable overriding the media cache directory.
const MEDIA_CACHE_DIR_ENV: &str = "MEDIA_CACHE_DIR";
/// Default cache directory: a sibling of the temp media directory in the temp
/// directory. Deliberately inside its own `piebot-cache` directory so the
/// temp-file sweep only ever touches `piebot-media-*` temp files.
const DEFAULT_MEDIA_CACHE_DIR_NAME: &str = "piebot-cache";
/// Environment variable capping the total size of cached media files.
const MEDIA_CACHE_MAX_BYTES_ENV: &str = "MEDIA_CACHE_MAX_BYTES";
/// Default cache size cap: 2 GiB. `0` disables the size-based eviction.
const DEFAULT_MEDIA_CACHE_MAX_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Environment variable setting how many days a cached track is kept.
const MEDIA_CACHE_MAX_AGE_DAYS_ENV: &str = "MEDIA_CACHE_MAX_AGE_DAYS";
/// Default cache age limit: 30 days. `0` disables the age-based eviction.
const DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS: u64 = 30;
/// Suffix of a cached media entry: `<cache_dir>/<video_id>.media`. The video
/// id is validated as `[A-Za-z0-9_-]{1,64}`, so the name is a safe file name
/// on every platform; there is no `.m4a` extension because FFmpeg probes the
/// container from the content itself.
pub(crate) const MEDIA_CACHE_FILE_SUFFIX: &str = ".media";
/// Subdirectory of the cache directory holding the immutable,
/// content-addressed objects (`objects/<sha256 hex>`).
const MEDIA_CACHE_OBJECTS_DIR_NAME: &str = "objects";
/// Prefix of an object staging file inside `objects/`. An object only ever
/// appears under its final name via a same-directory `rename`.
const MEDIA_CACHE_OBJECT_STAGING_PREFIX: &str = ".tmp-";
/// Prefix of a link staging name in the cache directory: a symlink created
/// under a temporary name and then `rename`d over the real entry.
const MEDIA_CACHE_LINK_STAGING_PREFIX: &str = ".link-";
/// Suffix of the legacy staging copy made inside the cache directory when a
/// `rename` out of the temp directory failed (a different filesystem: `EXDEV`)
/// in the pre-object-store layout. Nothing creates these any more, but a
/// leftover from an older version is still swept.
const MEDIA_CACHE_STAGING_SUFFIX: &str = ".part";
/// Chunk size used to stream-hash a finished download (64 KiB).
const HASH_CHUNK_BYTES: usize = 64 * 1024;
/// A cached entry modified this recently is never evicted: a prepare may be
/// about to hand the file to FFmpeg (or the file was just inserted).
const MEDIA_CACHE_EVICTION_GRACE: Duration = Duration::from_secs(5 * 60);
/// A staging (`.part`, `objects/.tmp-*`, `.link-*`) copy older than this is a
/// leftover from a process that died mid-write and is swept by
/// [`evict_cache_in`]. Matches the one-hour age the temp-file sweep uses.
const STALE_CACHE_STAGING_AGE: Duration = Duration::from_secs(60 * 60);

/// Monotonic counter making staging names unique within a process.
static CACHE_STAGING_SEQ: AtomicU64 = AtomicU64::new(0);

/// A unique staging name for this process (`<prefix><pid>-<seq>`).
fn staging_name(prefix: &str) -> String {
    format!(
        "{prefix}{}-{}",
        std::process::id(),
        CACHE_STAGING_SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// Configuration and pin state for the on-disk media cache.
///
/// Read from the environment in [`MediaCache::from_env`], following the
/// `YTDLP_PATH` style: an unset, empty, or unparseable value falls back to
/// the default with a warning. The cache is keyed by YouTube video id, so the
/// stored `saved_playlist_tracks.identifier` is already the key and no
/// database change is needed.
#[derive(Debug, Clone)]
pub struct MediaCache {
    /// Directory holding `<video_id>.media` files.
    dir: PathBuf,
    /// Total size cap in bytes (`0` = no size-based eviction).
    max_bytes: u64,
    /// Age limit for cached files (`0` = no age-based eviction).
    max_age: Duration,
    /// Paths protected from eviction, shared by every clone. The voice session
    /// pins the active track's media file so eviction cannot delete a file
    /// FFmpeg is decoding (or `!restart` is about to re-open).
    pinned: Arc<Mutex<HashSet<PathBuf>>>,
}

impl Default for MediaCache {
    /// The default cache configuration: `<temp_dir>/piebot-cache` with a
    /// [`DEFAULT_MEDIA_CACHE_MAX_BYTES`] cap and a
    /// [`DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS`] age limit.
    fn default() -> Self {
        Self {
            dir: std::env::temp_dir().join(DEFAULT_MEDIA_CACHE_DIR_NAME),
            max_bytes: DEFAULT_MEDIA_CACHE_MAX_BYTES,
            max_age: Duration::from_secs(DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS * 24 * 60 * 60),
            pinned: Arc::new(Mutex::new(HashSet::new())),
        }
    }
}

impl MediaCache {
    /// Builds the cache configuration from the environment.
    #[must_use]
    pub fn from_env() -> Self {
        let dir = std::env::var(MEDIA_CACHE_DIR_ENV)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join(DEFAULT_MEDIA_CACHE_DIR_NAME));
        let max_bytes = env_u64(MEDIA_CACHE_MAX_BYTES_ENV).unwrap_or(DEFAULT_MEDIA_CACHE_MAX_BYTES);
        let max_age_days =
            env_u64(MEDIA_CACHE_MAX_AGE_DAYS_ENV).unwrap_or(DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS);
        Self {
            dir,
            max_bytes,
            max_age: Duration::from_secs(max_age_days.saturating_mul(24 * 60 * 60)),
            pinned: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    /// Protects `path` from eviction until [`Self::unpin`] (or
    /// [`Self::invalidate`]) is called for it. Pinned files still count toward
    /// the size cap: they occupy disk, so eviction of the other files takes
    /// them into account.
    pub fn pin(&self, path: &Path) {
        self.pinned
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(path.to_path_buf());
    }

    /// Ends the protection added by [`Self::pin`]. Unknown paths are ignored.
    pub fn unpin(&self, path: &Path) {
        self.pinned
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(path);
    }

    /// Deletes a cached media entry, so the next prepare re-downloads the
    /// track instead of reusing a bad file (used when FFmpeg fails on a cached
    /// file). Returns whether an entry existed and was removed.
    ///
    /// Any pin on `path` is dropped with the entry: a deleted entry cannot be
    /// playing. Removing the entry removes only the *link*; the object it
    /// pointed at may be shared with other ids, so it is deliberately left for
    /// the next [`Self::evict`], which collects objects with no links left.
    /// (Unlinking every other id that shares a known-corrupt object is a
    /// possible refinement, not done here.)
    pub fn invalidate(&self, path: &Path) -> bool {
        self.unpin(path);
        match std::fs::remove_file(path) {
            Ok(()) => true,
            Err(err) => {
                if err.kind() != std::io::ErrorKind::NotFound {
                    warn!(
                        path = %path.display(),
                        error = %err,
                        "Failed to remove a cached media file"
                    );
                }
                false
            }
        }
    }

    /// The cache path for a video id, or `None` when the id is not a valid
    /// YouTube video id (it could not have been fetched either).
    pub(crate) fn path_for(&self, video_id: &str) -> Option<PathBuf> {
        is_valid_video_id(video_id).then(|| {
            self.dir
                .join(format!("{video_id}{MEDIA_CACHE_FILE_SUFFIX}"))
        })
    }

    /// Looks up a complete cached entry for `video_id`. A hit also refreshes
    /// the *link's* mtime so eviction's least-recently-used ordering reflects
    /// the last play. Missing, empty, or non-file entries are misses, and so
    /// is a dangling link (the object it pointed at is gone).
    ///
    /// Both a symlink to an object and a legacy flat regular file are hits.
    pub(crate) fn probe(&self, video_id: &str) -> Option<PathBuf> {
        let path = self.path_for(video_id)?;
        // `metadata` follows symlinks: a dangling link reports `NotFound`.
        let metadata = std::fs::metadata(&path).ok()?;
        if !metadata.is_file() || metadata.len() == 0 {
            return None;
        }
        // Refresh the LRU clock. `File::set_modified` on `path` would follow
        // the symlink and touch the *shared* object, corrupting every other
        // id's recency; instead a link is replaced by an identical link created
        // now, which sets the link's own mtime. (The alternative,
        // `utimensat(AT_SYMLINK_NOFOLLOW)`, would need `unsafe`.) A legacy flat
        // file has no link, so its own mtime is the clock and is touched
        // directly.
        if let Ok(link_metadata) = std::fs::symlink_metadata(&path) {
            if link_metadata.file_type().is_symlink() {
                if let Ok(target) = std::fs::read_link(&path) {
                    let _ = replace_link(&self.dir, &path, &target);
                }
            } else if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&path) {
                let _ = file.set_modified(SystemTime::now());
            }
        }
        Some(path)
    }

    /// Inserts a finished download at `dest` from the temp file `temp`,
    /// consuming `temp` (it is renamed or removed) and returning whether `dest`
    /// now holds a valid cached entry.
    ///
    /// The bytes become an immutable object named by their SHA-256
    /// (`<dir>/objects/<hex>`) and `dest` becomes a relative symlink to it
    /// (`objects/<hex>`). Identical content therefore lands on the same object
    /// and dedupes. The object only ever appears under its final name via a
    /// same-directory `rename`, and the link is swapped in by `rename` too, so
    /// an entry is always complete when visible. An object already stored under
    /// that name is *replaced* by the fresh bytes (it may have been damaged —
    /// a crash can truncate it — and the copy still dedupes, since the name is
    /// the content's own digest). An existing complete `dest` is
    /// left alone (another download won the race) and the caller's temp file is
    /// kept; a failed cache write also leaves the temp file alone.
    pub(crate) fn insert(&self, temp: &Path, dest: &Path) -> bool {
        if self.probe_path_is_complete(dest) {
            // Another download already cached this track; the caller's temp
            // file stays a temp file and is removed when its handle drops.
            return false;
        }
        // `dest` must be this cache's entry for a valid video id: the staging
        // names are derived from the entry name, so anything else would write
        // outside the store.
        let Some(link_name) = self.entry_link_name(dest) else {
            return false;
        };
        let objects = self.dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME);
        if std::fs::create_dir_all(&objects).is_err() {
            warn!(dir = %objects.display(), "Failed to create the media cache directory");
            return false;
        }
        let Ok(digest) = hash_file(temp) else {
            warn!(
                path = %temp.display(),
                "Failed to hash a downloaded media file; keeping the temp file"
            );
            return false;
        };
        let object = objects.join(&digest);
        let target = Path::new(MEDIA_CACHE_OBJECTS_DIR_NAME).join(&digest);
        // Stage the object (a same-directory `rename` from the temp file is
        // atomic when both are on one filesystem; otherwise copy into the
        // staging name). Identical content lands on the same
        // object, so it is still stored once.
        // Always rename the fresh bytes into place, even over an object of the
        // same name: an existing one may be damaged (a crash can truncate it),
        // and its old mtime could let a concurrent sweep collect it.
        if !stage_object(temp, &objects, &object) {
            warn!(
                path = %dest.display(),
                "Failed to move the downloaded media into the cache; keeping the temp file"
            );
            return false;
        }
        if !replace_link(&self.dir, dest, &target) {
            warn!(
                entry = %link_name,
                "Failed to link the cached media entry to its object"
            );
            return false;
        }
        // `temp` was renamed (or, across filesystems, copied) into the staging
        // object and renamed from there over the object, so the cache now holds
        // these bytes — a fresh copy replaced any previous object of the same
        // name — and the temp name is no longer needed.
        let _ = std::fs::remove_file(temp);
        true
    }

    /// The entry file name when `dest` is this cache's `<valid id>.media`
    /// entry, else `None`. Keeps an insert's writes inside the cache directory.
    fn entry_link_name(&self, dest: &Path) -> Option<String> {
        if dest.parent() != Some(self.dir.as_path()) {
            return None;
        }
        let name = dest.file_name()?.to_str()?;
        let video_id = name.strip_suffix(MEDIA_CACHE_FILE_SUFFIX)?;
        is_valid_video_id(video_id).then(|| name.to_string())
    }

    /// Whether `path` already holds a complete cached entry (following a
    /// symlink to its object).
    fn probe_path_is_complete(&self, path: &Path) -> bool {
        std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file() && metadata.len() > 0)
    }

    /// Runs garbage collection against the wall clock. Returns the number of
    /// entries and objects removed.
    pub fn evict(&self) -> usize {
        let pinned = self
            .pinned
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        evict_cache_in(
            &self.dir,
            self.max_bytes,
            self.max_age,
            SystemTime::now(),
            &pinned,
        )
    }
}

/// Parses a non-negative integer environment variable, warning on a value
/// that does not parse and returning `None` (the caller uses its default).
pub(crate) fn env_u64(name: &str) -> Option<u64> {
    let raw = std::env::var(name).ok()?;
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    match raw.parse::<u64>() {
        Ok(value) => Some(value),
        Err(_) => {
            warn!(
                var = name,
                value = raw,
                "Ignoring an invalid numeric setting; using the default"
            );
            None
        }
    }
}

/// Evicts cached media from `dir` at time `now`: entries older than `max_age`
/// are unlinked, then while the live objects exceed `max_bytes` the evictable
/// entries are unlinked oldest-link-mtime-first (an LRU-ish order, kept current
/// because a cache hit refreshes the entry's own mtime). Objects left with no
/// links are deleted, so the total is over *live objects*, each counted once
/// however many ids share it.
///
/// An entry is never evicted when it is in `pinned` or was modified within
/// [`MEDIA_CACHE_EVICTION_GRACE`] (a live prepare may be about to open one, or
/// it was just inserted). Protected entries still count toward the total size,
/// and a pinned entry keeps its object alive for every other id sharing it. The
/// size pass only removes evictable entries when doing so can actually reach
/// `max_bytes`: if the protected entries alone already exceed the cap (one
/// oversized pinned or just-inserted track), evicting the rest would not get
/// under the cap, so nothing is evicted.
///
/// Stale staging copies (`.part`, `objects/.tmp-*`, `.link-*`) older than
/// [`STALE_CACHE_STAGING_AGE`] are cleaned up too but do not count toward the
/// size total, and every object with no links left is collected. A `max_age` of
/// zero, a `max_bytes` of zero, or a missing directory makes the corresponding
/// pass a no-op; unreadable entries are skipped. Returns the number of entries
/// and objects removed.
fn evict_cache_in(
    dir: &Path,
    max_bytes: u64,
    max_age: Duration,
    now: SystemTime,
    pinned: &HashSet<PathBuf>,
) -> usize {
    let Ok(read_dir) = std::fs::read_dir(dir) else {
        return 0;
    };
    let objects = dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME);
    let mut removed = 0;

    // *Entry* = one `<video_id>.media` path, whether a symlink to an object or
    // a legacy flat regular file. Its mtime is the LRU clock; `object` names the
    // shared object it points at (`None` for a legacy file, which is its own
    // storage).
    struct Entry {
        path: PathBuf,
        len: u64,
        modified: SystemTime,
        object: Option<String>,
    }
    let mut entries: Vec<Entry> = Vec::new();
    for entry in read_dir.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        // `DirEntry::metadata` is `lstat`: a symlink reports its own (small)
        // size and its own mtime, and a dangling one still reports metadata.
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let age = now.duration_since(modified).unwrap_or(Duration::ZERO);
        let file_type = metadata.file_type();
        if name.starts_with(MEDIA_CACHE_LINK_STAGING_PREFIX) {
            // A link staging name left behind by a process that died between
            // `symlink` and `rename`: no entry, safely swept once stale.
            if age > STALE_CACHE_STAGING_AGE && std::fs::remove_file(&path).is_ok() {
                removed += 1;
            }
            continue;
        }
        if name.ends_with(MEDIA_CACHE_STAGING_SUFFIX) {
            // A legacy cross-filesystem staging copy; nothing creates these
            // any more, but an old one is still swept.
            if age > STALE_CACHE_STAGING_AGE && std::fs::remove_file(&path).is_ok() {
                removed += 1;
            }
            continue;
        }
        if !name.ends_with(MEDIA_CACHE_FILE_SUFFIX) {
            continue;
        }
        let (len, object) = if file_type.is_symlink() {
            // Resolve the link to its object: a relative target names an
            // object in `objects/`, anything else is not one of ours.
            let Ok(target) = std::fs::read_link(&path) else {
                continue;
            };
            let Some(object) = target
                .parent()
                .is_some_and(|parent| parent == Path::new(MEDIA_CACHE_OBJECTS_DIR_NAME))
                .then(|| target.file_name()?.to_str().map(str::to_string))
                .flatten()
            else {
                continue;
            };
            // The size of the entry is the object's size; a dangling link has
            // no object and is dropped by the final unlinked-object-aware sweep.
            let Ok(object_metadata) = std::fs::metadata(&path) else {
                // Dangling: the object is gone, so the entry can never be a
                // hit. Collect it here.
                if std::fs::remove_file(&path).is_ok() {
                    removed += 1;
                }
                continue;
            };
            (object_metadata.len(), Some(object))
        } else if file_type.is_file() {
            // Legacy flat entry: the file is its own storage.
            (metadata.len(), None)
        } else {
            continue;
        };
        if max_age > Duration::ZERO
            && age > max_age
            && age > MEDIA_CACHE_EVICTION_GRACE
            && !pinned.contains(&path)
            && std::fs::remove_file(&path).is_ok()
        {
            removed += 1;
            continue;
        }
        entries.push(Entry {
            path,
            len,
            modified,
            object,
        });
    }

    // How many entries still point at each live object, computed after the age
    // pass (an entry it unlinked no longer holds its object alive). Also the
    // size of each live object, so the size pass subtracts an object's bytes
    // once, when its last link is unlinked.
    let mut links: HashMap<String, usize> = HashMap::new();
    for entry in &entries {
        if let Some(object) = entry.object.as_deref() {
            *links.entry(object.to_string()).or_default() += 1;
        }
    }
    let object_size =
        |object: &str| std::fs::metadata(objects.join(object)).map_or(0, |metadata| metadata.len());

    // Size pass: oldest first, skipping pinned and grace-window entries. The
    // total counts the bytes of *live objects* (plus legacy flat files), each
    // object once however many ids point at it.
    let object_bytes: u64 = links.keys().map(|object| object_size(object)).sum();
    let legacy_bytes: u64 = entries
        .iter()
        .filter(|entry| entry.object.is_none())
        .map(|entry| entry.len)
        .sum();
    let total = object_bytes.saturating_add(legacy_bytes);
    if max_bytes > 0 && total > max_bytes {
        let evictable = |entry: &Entry| {
            let age = now.duration_since(entry.modified).unwrap_or(Duration::ZERO);
            age >= MEDIA_CACHE_EVICTION_GRACE && !pinned.contains(&entry.path)
        };
        // Bytes freed by evicting every evictable entry: an object counts only
        // when every entry pointing at it is evictable (a pinned link keeps the
        // shared object alive, so it is protected bytes).
        let mut evictable_links: HashMap<&str, usize> = HashMap::new();
        for entry in entries.iter().filter(|entry| evictable(entry)) {
            if let Some(object) = entry.object.as_deref() {
                *evictable_links.entry(object).or_default() += 1;
            }
        }
        let freed_by_objects: u64 = links
            .iter()
            .filter(|(object, count)| {
                evictable_links.get(object.as_str()).copied().unwrap_or(0) == **count
            })
            .map(|(object, _)| object_size(object))
            .sum();
        let freed_by_legacy: u64 = entries
            .iter()
            .filter(|entry| entry.object.is_none() && evictable(entry))
            .map(|entry| entry.len)
            .sum();
        let protected_bytes =
            total.saturating_sub(freed_by_objects.saturating_add(freed_by_legacy));
        if protected_bytes < max_bytes {
            let mut remaining = total;
            let mut candidates: Vec<&Entry> =
                entries.iter().filter(|entry| evictable(entry)).collect();
            candidates.sort_by_key(|entry| entry.modified);
            for entry in candidates {
                if remaining <= max_bytes {
                    break;
                }
                if std::fs::remove_file(&entry.path).is_err() {
                    continue;
                }
                removed += 1;
                // An object's bytes are freed only once its last link is gone.
                match entry.object.as_deref() {
                    Some(object) => {
                        if let Some(count) = links.get_mut(object) {
                            *count = count.saturating_sub(1);
                            if *count == 0 {
                                remaining = remaining.saturating_sub(object_size(object));
                            }
                        }
                    }
                    None => remaining = remaining.saturating_sub(entry.len),
                }
            }
        }
    }

    // Final sweep: collect objects with no links left (an entry was unlinked
    // above, or an insert staged an object and lost a race) and stale object
    // staging files. An object written within the grace window is kept: a
    // second process may have created it and not yet linked it.
    if let Ok(object_entries) = std::fs::read_dir(&objects) {
        for entry in object_entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Ok(metadata) = entry.metadata() else {
                continue;
            };
            let Ok(modified) = metadata.modified() else {
                continue;
            };
            let age = now.duration_since(modified).unwrap_or(Duration::ZERO);
            if name.starts_with(MEDIA_CACHE_OBJECT_STAGING_PREFIX) {
                if age > STALE_CACHE_STAGING_AGE && std::fs::remove_file(entry.path()).is_ok() {
                    removed += 1;
                }
                continue;
            }
            if !metadata.is_file() {
                continue;
            }
            let linked = links.get(name).copied().unwrap_or(0) > 0;
            if !linked
                && age > MEDIA_CACHE_EVICTION_GRACE
                && std::fs::remove_file(entry.path()).is_ok()
            {
                removed += 1;
            }
        }
    }
    removed
}

/// Stream-hashes `path` with SHA-256 in [`HASH_CHUNK_BYTES`] chunks, returning
/// the 64-character lowercase hex digest — the object's name. Streaming keeps a
/// multi-hundred-megabyte track from being read into memory at once.
fn hash_file(path: &Path) -> std::io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; HASH_CHUNK_BYTES];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
    }
    Ok(hex)
}

/// Moves (or copies) `temp` to the object path `object` inside `objects/`, so
/// the object only ever appears under its final name complete.
///
/// A same-filesystem `rename` into a staging name followed by a `rename` to
/// `object` is atomic and leaves no copy behind. When that fails (most likely
/// `EXDEV`: the temp directory and the cache directory are on different
/// filesystems — the common case, tmpfs temp and a Docker volume cache) the
/// bytes are copied to the staging name and then renamed, and `temp` is left
/// for the caller to remove. Returns whether the object now exists.
fn stage_object(temp: &Path, objects: &Path, object: &Path) -> bool {
    let stage = objects.join(staging_name(MEDIA_CACHE_OBJECT_STAGING_PREFIX));
    let moved = std::fs::rename(temp, &stage).is_ok() || std::fs::copy(temp, &stage).is_ok();
    if !moved || std::fs::rename(&stage, object).is_err() {
        let _ = std::fs::remove_file(&stage);
        return false;
    }
    true
}

/// Points `dest` at `target` with a relative symlink, replacing any existing
/// entry (link or regular file) atomically: the symlink is created under a
/// staging name in `dir` and `rename`d over `dest`, so `dest` is never absent
/// or half-written.
fn replace_link(dir: &Path, dest: &Path, target: &Path) -> bool {
    let staging = dir.join(staging_name(MEDIA_CACHE_LINK_STAGING_PREFIX));
    if std::os::unix::fs::symlink(target, &staging).is_err() {
        return false;
    }
    if std::fs::rename(&staging, dest).is_err() {
        let _ = std::fs::remove_file(&staging);
        return false;
    }
    true
}

/// Evicts the media cache configured by the environment (startup eviction
/// from `main`). Returns the number of entries and objects removed.
pub fn evict_media_cache() -> usize {
    MediaCache::from_env().evict()
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        path::{Path, PathBuf},
        sync::atomic::{AtomicU64, Ordering},
        time::{Duration, SystemTime},
    };

    use super::{
        DEFAULT_MEDIA_CACHE_MAX_BYTES, MEDIA_CACHE_FILE_SUFFIX, MEDIA_CACHE_LINK_STAGING_PREFIX,
        MEDIA_CACHE_OBJECT_STAGING_PREFIX, MEDIA_CACHE_OBJECTS_DIR_NAME,
        MEDIA_CACHE_STAGING_SUFFIX, MediaCache, evict_cache_in,
    };

    static CACHE_TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    /// A fresh temp directory for one test.
    fn test_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "piebot-{label}-{}-{}",
            std::process::id(),
            CACHE_TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("test dir");
        dir
    }

    /// Writes `len` bytes to `path` and sets its mtime to `now - age`.
    fn write_aged(path: &std::path::Path, len: usize, now: SystemTime, age: Duration) {
        std::fs::write(path, vec![0u8; len]).expect("write test file");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open test file");
        file.set_modified(now - age).expect("set mtime");
    }

    /// The SHA-256 hex digest of `content`, computed independently of the code
    /// under test.
    fn hex_digest(content: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        Sha256::digest(content)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    /// Sets the mtime of `path` itself, never following a symlink to its
    /// object: an entry's mtime is the LRU clock and lives on the link.
    fn set_mtime(path: &std::path::Path, modified: SystemTime) {
        use std::os::unix::ffi::OsStrExt as _;
        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).expect("path");
        let elapsed = modified
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or(Duration::ZERO);
        let spec = libc::timespec {
            tv_sec: elapsed.as_secs() as libc::time_t,
            tv_nsec: elapsed.subsec_nanos() as libc::c_long,
        };
        let times = [spec, spec];
        // SAFETY: `c_path` is a live NUL-terminated path and `times` holds the
        // two elements `utimensat` reads. `AT_SYMLINK_NOFOLLOW` makes the call
        // touch the link itself, which is the point: `File::set_modified` on
        // the entry path would follow it into the shared object.
        let rc = unsafe {
            libc::utimensat(
                libc::AT_FDCWD,
                c_path.as_ptr(),
                times.as_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        assert_eq!(rc, 0, "utimensat({})", path.display());
    }

    /// The object path holding `content`, written (with its mtime 2 hours back
    /// so the collector may delete it) if it is not there yet. Returns the hex
    /// name.
    fn put_object(dir: &std::path::Path, content: &[u8], now: SystemTime) -> String {
        let objects = dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME);
        std::fs::create_dir_all(&objects).expect("objects dir");
        let hex = hex_digest(content);
        let object = objects.join(&hex);
        if !object.exists() {
            std::fs::write(&object, content).expect("object");
            set_mtime(&object, now - Duration::from_secs(2 * 60 * 60));
        }
        hex
    }

    /// Creates an entry: the object holding `content`, and `<video_id>.media`
    /// symlinked to it with the link's own mtime set to `modified`. Returns the
    /// entry (link) path.
    fn link_entry(
        dir: &std::path::Path,
        video_id: &str,
        content: &[u8],
        modified: SystemTime,
    ) -> PathBuf {
        let hex = put_object(dir, content, SystemTime::now());
        let path = dir.join(format!("{video_id}{MEDIA_CACHE_FILE_SUFFIX}"));
        let target = Path::new(MEDIA_CACHE_OBJECTS_DIR_NAME).join(&hex);
        std::os::unix::fs::symlink(&target, &path).expect("entry link");
        set_mtime(&path, modified);
        path
    }

    /// Removes an entry link and the object it points at (test cleanup).
    fn remove_entry(dir: &std::path::Path, entry: &std::path::Path) {
        if let Ok(target) = std::fs::read_link(entry) {
            let _ = std::fs::remove_file(dir.join(target));
        }
        let _ = std::fs::remove_file(entry);
    }

    /// The seconds between two timestamps.
    fn seconds_apart(a: SystemTime, b: SystemTime) -> u64 {
        a.duration_since(b)
            .unwrap_or_else(|err| err.duration())
            .as_secs()
    }

    #[test]
    fn cache_paths_are_validated_and_use_a_safe_name() {
        let cache = MediaCache {
            dir: std::env::temp_dir().join("piebot-cache-path-test"),
            ..MediaCache::default()
        };
        let path = cache.path_for("dQw4w9WgXcQ").expect("a valid id");
        assert_eq!(
            path.file_name().and_then(|n| n.to_str()),
            Some("dQw4w9WgXcQ.media")
        );
        assert_eq!(path.parent(), Some(cache.dir.as_path()));
        // Only a valid YouTube video id maps to a cache path: an invalid id
        // is never used as a file name (it could not have been downloaded
        // either).
        assert!(cache.path_for("").is_none());
        assert!(cache.path_for("../../evil").is_none());
        assert!(cache.path_for("a/b").is_none());
        assert!(cache.path_for(&"x".repeat(65)).is_none());
        // The cache lives in its own directory, never `piebot-media`, so the
        // temp-file sweep cannot touch it.
        assert_ne!(
            cache.dir.file_name().and_then(|n| n.to_str()),
            Some("piebot-media")
        );
    }

    #[test]
    fn a_cache_hit_requires_a_non_empty_file() {
        let dir = test_dir("cache-hit-test");
        let cache = MediaCache {
            dir: dir.clone(),
            ..MediaCache::default()
        };
        // No file yet: a miss, and `probe` does not create anything.
        assert!(cache.probe("dQw4w9WgXcQ").is_none());
        // An empty file is not a usable track: a miss.
        let path = cache.path_for("dQw4w9WgXcQ").expect("valid id");
        std::fs::write(&path, b"").expect("empty file");
        assert!(cache.probe("dQw4w9WgXcQ").is_none());
        // A non-empty file is a hit, and probing refreshes its mtime.
        std::fs::write(&path, b"audio").expect("cached file");
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(path.clone()));
        assert!(path.exists(), "probing never removes the cached file");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_insert_moves_a_temp_file_into_place() {
        let dir = test_dir("cache-insert-test");
        let cache = MediaCache {
            dir: dir.join("cache"),
            ..MediaCache::default()
        };
        std::fs::create_dir_all(&cache.dir).expect("cache dir");
        let temp = dir.join("temp.bin");
        std::fs::write(&temp, b"downloaded audio").expect("temp file");
        let dest = cache.path_for("dQw4w9WgXcQ").expect("valid id");

        assert!(cache.insert(&temp, &dest));
        assert!(dest.exists(), "the entry is now in the cache");
        assert!(!temp.exists(), "the temp file was consumed");
        assert_eq!(
            std::fs::read(&dest).expect("cached content"),
            b"downloaded audio"
        );
        // The entry is a relative symlink into `objects/`, named by the
        // SHA-256 of the bytes.
        assert_eq!(
            std::fs::read_link(&dest).expect("the entry is a symlink"),
            Path::new(MEDIA_CACHE_OBJECTS_DIR_NAME).join(hex_digest(b"downloaded audio")),
            "the link target is a relative object path"
        );
        let object = cache
            .dir
            .join(MEDIA_CACHE_OBJECTS_DIR_NAME)
            .join(hex_digest(b"downloaded audio"));
        assert!(object.exists(), "the object was stored in objects/");
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(dest.clone()));

        // A second insert for the same id keeps the existing entry and reports
        // `false`, so the caller keeps its temp handle.
        let temp2 = dir.join("temp2.bin");
        std::fs::write(&temp2, b"different bytes").expect("second temp file");
        assert!(!cache.insert(&temp2, &dest));
        assert!(
            temp2.exists(),
            "the losing temp file is left for its handle"
        );
        assert_eq!(
            std::fs::read(&dest).expect("cached content"),
            b"downloaded audio"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_cross_filesystem_insert_copies_through_a_staging_object() {
        // The production case: the download lands in a tmpfs temp directory and
        // the cache is a Docker volume, so `rename` fails with `EXDEV` and the
        // bytes are copied to a staging object first. `/dev/shm` is a tmpfs on
        // Linux; skip wherever it is missing or not a separate filesystem.
        let staged =
            std::env::temp_dir().join(format!("piebot-cache-exdev-test-{}", std::process::id()));
        let temp = PathBuf::from("/dev/shm")
            .join(format!("piebot-cache-exdev-temp-{}", std::process::id()));
        if std::fs::write(&temp, b"cross-filesystem audio").is_err() {
            return;
        }
        let cache = MediaCache {
            dir: staged.clone(),
            ..MediaCache::default()
        };
        let dest = cache.path_for("dQw4w9WgXcQ").expect("valid id");
        // Probe the filesystem relationship: when both are on one filesystem
        // the `rename` shortcut is used and this test would not cover `EXDEV`,
        // so skip rather than pretend.
        let probe = staged.join("probe.bin");
        let same_fs = std::fs::rename(&temp, &probe).is_ok();
        if same_fs {
            std::fs::rename(&probe, &temp).expect("move the probe back");
        }

        assert!(cache.insert(&temp, &dest));
        assert!(
            !temp.exists(),
            "the tmpfs temp file was removed after the copy"
        );
        assert_eq!(
            std::fs::read(&dest).expect("cached content"),
            b"cross-filesystem audio"
        );
        assert_eq!(
            std::fs::read_link(&dest).expect("link"),
            Path::new(MEDIA_CACHE_OBJECTS_DIR_NAME).join(hex_digest(b"cross-filesystem audio"))
        );
        // No staging file is left behind in objects/.
        let leftovers: Vec<_> = std::fs::read_dir(cache.dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME))
            .expect("objects dir")
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(MEDIA_CACHE_OBJECT_STAGING_PREFIX))
            .collect();
        assert!(leftovers.is_empty(), "no stale staging: {leftovers:?}");
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(dest));
        let _ = std::fs::remove_file(&temp);
        let _ = std::fs::remove_dir_all(&staged);
    }

    #[test]
    fn identical_content_dedupes_onto_one_object() {
        let dir = test_dir("cache-dedupe-test");
        let cache = MediaCache {
            dir: dir.join("cache"),
            ..MediaCache::default()
        };
        let first = dir.join("first.bin");
        std::fs::write(&first, b"same audio bytes").expect("first temp file");
        let second = dir.join("second.bin");
        std::fs::write(&second, b"same audio bytes").expect("second temp file");
        let dest_a = cache.path_for("dQw4w9WgXcQ").expect("valid id");
        let dest_b = cache.path_for("oBbXyz12345").expect("valid id");

        assert!(cache.insert(&first, &dest_a));
        assert!(cache.insert(&second, &dest_b));
        assert!(!first.exists() && !second.exists(), "both temps consumed");

        // One object shared by both ids: two links, one target, one file on
        // disk (so the bytes are stored once).
        let target_a = std::fs::read_link(&dest_a).expect("link a");
        let target_b = std::fs::read_link(&dest_b).expect("link b");
        assert_eq!(target_a, target_b, "both entries point at the same object");
        assert_eq!(
            target_a,
            Path::new(MEDIA_CACHE_OBJECTS_DIR_NAME).join(hex_digest(b"same audio bytes"))
        );
        let objects = cache.dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME);
        let stored: Vec<_> = std::fs::read_dir(&objects)
            .expect("objects dir")
            .flatten()
            .map(|entry| entry.file_name())
            .collect();
        assert_eq!(stored.len(), 1, "the content is stored exactly once");
        assert_eq!(cache.probe("oBbXyz12345"), Some(dest_b.clone()));
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(dest_a.clone()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_dangling_link_is_a_miss() {
        let dir = test_dir("cache-dangling-test");
        let cache = MediaCache {
            dir: dir.clone(),
            ..MediaCache::default()
        };
        // A link to an object that is not there (deleted, or a torn copy): the
        // entry can never be played, so it is a miss.
        let path = cache.path_for("dQw4w9WgXcQ").expect("valid id");
        std::os::unix::fs::symlink(
            Path::new(MEDIA_CACHE_OBJECTS_DIR_NAME).join(hex_digest(b"gone")),
            &path,
        )
        .expect("dangling link");
        assert!(cache.probe("dQw4w9WgXcQ").is_none());
        // The collector reaps a dangling link too (it holds no bytes).
        assert_eq!(cache.evict(), 1);
        assert!(
            std::fs::symlink_metadata(&path).is_err(),
            "the dangling link was collected"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_legacy_flat_media_file_is_still_a_hit() {
        let dir = test_dir("cache-legacy-test");
        let cache = MediaCache {
            dir: dir.clone(),
            ..MediaCache::default()
        };
        // A pre-object-store cache entry is a plain regular file at the same
        // path: still a hit, no migration needed.
        let path = cache.path_for("dQw4w9WgXcQ").expect("valid id");
        std::fs::write(&path, b"legacy audio bytes").expect("legacy entry");
        assert!(
            std::fs::symlink_metadata(&path)
                .expect("legacy entry")
                .file_type()
                .is_file(),
            "the legacy entry is a regular file"
        );
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(path.clone()));
        // It is evicted by the same size pass as a link's object.
        set_mtime(&path, SystemTime::now() - Duration::from_secs(2 * 60 * 60));
        let removed = evict_cache_in(&dir, 10, Duration::ZERO, SystemTime::now(), &HashSet::new());
        assert_eq!(removed, 1);
        assert!(!path.exists(), "the legacy entry was evicted");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_cache_hit_refreshes_the_link_and_not_the_shared_object() {
        let dir = test_dir("cache-lru-clock-test");
        let cache = MediaCache {
            dir: dir.clone(),
            ..MediaCache::default()
        };
        let now = SystemTime::now();
        let old = now - Duration::from_secs(2 * 60 * 60);
        // Two ids sharing one object, both links last played two hours ago.
        let content = b"shared audio bytes";
        let hex = put_object(&dir, content, now);
        let object = dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME).join(&hex);
        let object_mtime = std::fs::metadata(&object)
            .expect("object")
            .modified()
            .expect("object mtime");
        let dest_a = link_entry(&dir, "dQw4w9WgXcQ", content, old);
        let dest_b = link_entry(&dir, "oBbXyz12345", content, old);

        // Playing id A moves A's link mtime to now and leaves B's link and the
        // shared object alone (touching the object would make B look fresh).
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(dest_a.clone()));
        let link_a = std::fs::symlink_metadata(&dest_a)
            .expect("link a")
            .modified()
            .expect("link a mtime");
        let link_b = std::fs::symlink_metadata(&dest_b)
            .expect("link b")
            .modified()
            .expect("link b mtime");
        assert!(
            seconds_apart(now, link_a) < 60,
            "the probed link's own mtime moved to now"
        );
        assert!(
            seconds_apart(old, link_b) < 60,
            "the other id's link keeps its own mtime"
        );
        let after = std::fs::metadata(&object)
            .expect("object")
            .modified()
            .expect("object mtime");
        assert_eq!(
            seconds_apart(object_mtime, after),
            0,
            "the shared object's mtime is untouched by a probe"
        );
        // Both entries still read the same bytes through their links.
        assert_eq!(std::fs::read(&dest_a).expect("a"), content);
        assert_eq!(std::fs::read(&dest_b).expect("b"), content);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn eviction_removes_old_entries_then_oldest_over_the_size_cap() {
        let dir = test_dir("cache-evict-test");
        let now = SystemTime::now();
        let ages = [
            ("oldest", Duration::from_secs(20 * 24 * 60 * 60)),
            ("older", Duration::from_secs(10 * 24 * 60 * 60)),
            ("newer", Duration::from_secs(2 * 24 * 60 * 60)),
        ];
        let mut paths = Vec::new();
        for (index, (name, age)) in ages.iter().enumerate() {
            let content = vec![index as u8; 100];
            paths.push(link_entry(&dir, name, &content, now - *age));
        }
        // An entry modified 1 second ago must never be evicted by the grace
        // window, and an unrelated file is never touched.
        let fresh = link_entry(&dir, "fresh", &[9u8; 100], now);
        let unrelated = dir.join("notes.txt");
        std::fs::write(&unrelated, b"keep me").expect("unrelated file");
        let stale_part = dir.join(format!("x{MEDIA_CACHE_STAGING_SUFFIX}"));
        write_aged(&stale_part, 7, now, Duration::from_secs(2 * 60 * 60));

        // Age pass: only the 20-day entry is older than a 15-day limit.
        let removed = evict_cache_in(
            &dir,
            0,
            Duration::from_secs(15 * 24 * 60 * 60),
            now,
            &HashSet::new(),
        );
        assert_eq!(
            removed, 3,
            "the old entry, the object it alone held, and the stale .part file"
        );
        assert!(!paths[0].exists());
        assert!(paths[1].exists() && paths[2].exists() && fresh.exists());
        assert!(unrelated.exists(), "unrelated files are never touched");

        // Size pass: 300 bytes of live objects remain (older, newer, fresh)
        // against a 150-byte cap, oldest first; the fresh entry is skipped by
        // the grace window so only the other two go.
        let removed = evict_cache_in(&dir, 150, Duration::ZERO, now, &HashSet::new());
        assert_eq!(removed, 4, "two entries and the two objects they held");
        assert!(!paths[1].exists(), "the older entry is evicted");
        assert!(!paths[2].exists(), "the newer entry is evicted next");
        assert!(fresh.exists(), "an entry inside the grace window stays");
        assert!(unrelated.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shared_object_bytes_are_counted_once_against_the_cap() {
        let dir = test_dir("cache-dedupe-size-test");
        let now = SystemTime::now();
        // Two ids sharing one 1000-byte object: 1000 bytes of disk, not 2000, so
        // a 1200-byte cap is satisfied and nothing is evicted.
        let content = vec![7u8; 1000];
        let first = link_entry(&dir, "first", &content, now - Duration::from_secs(60 * 60));
        let second = link_entry(&dir, "second", &content, now - Duration::from_secs(30 * 60));
        let removed = evict_cache_in(&dir, 1200, Duration::ZERO, now, &HashSet::new());
        assert_eq!(removed, 0, "dedupe keeps the store under the cap");
        assert!(first.exists() && second.exists());

        // Under a 900-byte cap the oldest link goes first; the object survives
        // because the second link still points at it (500... still over, so the
        // second goes too and the object with it).
        let removed = evict_cache_in(&dir, 900, Duration::ZERO, now, &HashSet::new());
        assert_eq!(removed, 3, "both links and the shared object");
        assert!(!first.exists() && !second.exists());
        assert!(
            !dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME)
                .join(hex_digest(&content))
                .exists()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn eviction_on_a_missing_directory_is_a_no_op() {
        let dir = std::env::temp_dir().join("piebot-cache-does-not-exist-test");
        assert_eq!(
            evict_cache_in(
                &dir,
                DEFAULT_MEDIA_CACHE_MAX_BYTES,
                MediaCache::default().max_age,
                SystemTime::now(),
                &HashSet::new()
            ),
            0
        );
    }

    #[test]
    fn pinned_files_are_skipped_by_both_eviction_passes() {
        let dir = test_dir("cache-pin-evict-test");
        let now = SystemTime::now();
        let old = Duration::from_secs(20 * 24 * 60 * 60);
        let pinned_path = link_entry(&dir, "pinned", b"pinned audio", now - old);
        let old_path = link_entry(&dir, "old", b"old audio", now - old);
        let pinned: HashSet<PathBuf> = [pinned_path.clone()].into_iter().collect();

        // Age pass: the pinned 20-day entry survives a 15-day limit, the other
        // old entry does not.
        let removed = evict_cache_in(
            &dir,
            0,
            Duration::from_secs(15 * 24 * 60 * 60),
            now,
            &pinned,
        );
        assert_eq!(removed, 2, "the old entry and its now-unlinked object");
        assert!(
            pinned_path.exists(),
            "a pinned entry is never evicted by age"
        );
        assert!(!old_path.exists());
        assert!(
            !dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME)
                .join(hex_digest(b"old audio"))
                .exists(),
            "the evicted entry's object was collected"
        );

        // Size pass: two 1-hour-old 100-byte entries with the newer one pinned,
        // against a 150-byte cap. The pinned entry is skipped, so the older
        // unpinned one is the one that goes.
        let unpinned_old = link_entry(
            &dir,
            "unpinned-old",
            &[0u8; 100],
            now - Duration::from_secs(3 * 60 * 60),
        );
        let pinned_new = link_entry(
            &dir,
            "pinned-new",
            &[1u8; 100],
            now - Duration::from_secs(60 * 60),
        );
        let pinned: HashSet<PathBuf> = [pinned_new.clone()].into_iter().collect();
        // Drop the pinned 20-day entry from the first pass out of the way so
        // the size math below is about these two entries only.
        remove_entry(&dir, &pinned_path);
        let removed = evict_cache_in(&dir, 150, Duration::ZERO, now, &pinned);
        assert_eq!(removed, 2, "one entry and the object it alone held");
        assert!(!unpinned_old.exists(), "the unpinned old entry is evicted");
        assert!(
            pinned_new.exists(),
            "the pinned entry survives the size pass"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_pinned_shared_object_survives_for_every_link() {
        let dir = test_dir("cache-pin-shared-test");
        let now = SystemTime::now();
        let old = Duration::from_secs(20 * 24 * 60 * 60);
        // Two ids share one object; the older link is pinned.
        let content = b"shared audio";
        let pinned_path = link_entry(&dir, "pinned", content, now - old);
        let other_path = link_entry(&dir, "other", content, now - old - Duration::from_secs(60));
        let object = dir
            .join(MEDIA_CACHE_OBJECTS_DIR_NAME)
            .join(hex_digest(content));
        let pinned: HashSet<PathBuf> = [pinned_path.clone()].into_iter().collect();

        // Age pass removes the unpinned link but keeps the object, because the
        // pinned link still points at it.
        let removed = evict_cache_in(
            &dir,
            0,
            Duration::from_secs(15 * 24 * 60 * 60),
            now,
            &pinned,
        );
        assert_eq!(removed, 1, "only the unpinned link");
        assert!(!other_path.exists());
        assert!(pinned_path.exists(), "the pinned link survives");
        assert!(object.exists(), "the shared object survives while pinned");
        assert_eq!(
            std::fs::read(&pinned_path).expect("pinned content"),
            content,
            "the pinned entry still plays"
        );

        // Size pass with the unpinned link's pin gone: the pinned link still
        // holds the object, so nothing is freed and nothing is evicted (the
        // protected bytes are the whole object, over the 1-byte cap).
        let removed = evict_cache_in(&dir, 1, Duration::ZERO, now, &pinned);
        assert_eq!(removed, 0);
        assert!(object.exists() && pinned_path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_oversized_protected_file_does_not_wipe_the_cache() {
        let dir = test_dir("cache-oversized-test");
        let now = SystemTime::now();
        // A freshly inserted (grace-window) 1000-byte track over a 500-byte
        // cap: evicting the two old 100-byte entries could not reach the cap,
        // so nothing is evicted.
        let fresh_big = link_entry(&dir, "fresh-big", &[0u8; 1000], now);
        let old_a = link_entry(
            &dir,
            "old-a",
            &[1u8; 100],
            now - Duration::from_secs(2 * 60 * 60),
        );
        let old_b = link_entry(
            &dir,
            "old-b",
            &[2u8; 100],
            now - Duration::from_secs(2 * 60 * 60),
        );

        let removed = evict_cache_in(&dir, 500, Duration::ZERO, now, &HashSet::new());
        assert_eq!(removed, 0, "eviction that cannot reach the cap is skipped");
        assert!(fresh_big.exists() && old_a.exists() && old_b.exists());

        // With a 1050-byte cap the protected entry fits, so eviction of the old
        // entries can reach the cap and both go (1200 -> 1000).
        let removed = evict_cache_in(&dir, 1050, Duration::ZERO, now, &HashSet::new());
        assert_eq!(removed, 4, "two entries and the two objects they held");
        assert!(!old_a.exists() && !old_b.exists());
        assert!(fresh_big.exists(), "the grace-window entry still stays");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pin_and_unpin_control_eviction() {
        let dir = test_dir("cache-pin-test");
        let now = SystemTime::now();
        let cache = MediaCache {
            dir: dir.clone(),
            max_bytes: 1,
            ..MediaCache::default()
        };
        let path = link_entry(
            &dir,
            "dQw4w9WgXcQ",
            b"pinned audio",
            now - Duration::from_secs(20 * 24 * 60 * 60),
        );

        // Pinned: the age and size passes both leave it alone.
        cache.pin(&path);
        assert_eq!(cache.evict(), 0);
        assert!(path.exists(), "a pinned entry survives eviction");

        // Unpinned: the next eviction removes it (and the object it held).
        cache.unpin(&path);
        assert_eq!(cache.evict(), 2, "the entry and its object");
        assert!(!path.exists(), "an unpinned entry is evicted");
        assert!(
            !dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME)
                .join(hex_digest(b"pinned audio"))
                .exists(),
            "the object it alone held is collected"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn invalidate_removes_a_cached_file_and_its_pin() {
        let dir = test_dir("cache-invalidate-test");
        let now = SystemTime::now();
        let cache = MediaCache {
            dir: dir.clone(),
            max_bytes: 1,
            ..MediaCache::default()
        };
        let path = link_entry(
            &dir,
            "dQw4w9WgXcQ",
            b"invalidated audio",
            now - Duration::from_secs(20 * 24 * 60 * 60),
        );
        let object = dir
            .join(MEDIA_CACHE_OBJECTS_DIR_NAME)
            .join(hex_digest(b"invalidated audio"));
        cache.pin(&path);

        assert!(cache.invalidate(&path), "the entry existed and was removed");
        assert!(!path.exists());
        assert!(
            object.exists(),
            "the object is left for the collector: another id may share it"
        );
        assert!(!cache.invalidate(&path), "a missing entry reports false");

        // `invalidate` dropped the pin too: the next collection reaps the object
        // and the pin no longer protects a re-downloaded entry.
        assert_eq!(cache.evict(), 1, "the orphaned object is collected");
        assert!(!object.exists());
        let path = link_entry(
            &dir,
            "dQw4w9WgXcQ",
            b"redownloaded audio",
            now - Duration::from_secs(20 * 24 * 60 * 60),
        );
        assert!(cache.evict() >= 1, "a fresh download is evictable again");
        assert!(!path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_garbage_collector_sweeps_unreferenced_objects_and_stale_staging() {
        let dir = test_dir("cache-gc-test");
        let now = SystemTime::now();
        let objects = dir.join(MEDIA_CACHE_OBJECTS_DIR_NAME);
        std::fs::create_dir_all(&objects).expect("objects dir");
        // An object no entry points at (an insert that lost a race), older than
        // the grace window: collected.
        let orphan = objects.join(hex_digest(b"orphaned bytes"));
        std::fs::write(&orphan, b"orphaned bytes").expect("orphan object");
        set_mtime(&orphan, now - Duration::from_secs(2 * 60 * 60));
        // An object written 1 second ago with no link yet: a second process may
        // be about to link it, so the grace window keeps it.
        let racing = objects.join(hex_digest(b"racing bytes"));
        std::fs::write(&racing, b"racing bytes").expect("racing object");
        // Stale staging files: an object staging copy and a link staging name.
        let stale_object_staging =
            objects.join(format!("{MEDIA_CACHE_OBJECT_STAGING_PREFIX}999-1"));
        write_aged(
            &stale_object_staging,
            7,
            now,
            Duration::from_secs(2 * 60 * 60),
        );
        let stale_link_staging = dir.join(format!("{MEDIA_CACHE_LINK_STAGING_PREFIX}999-1"));
        std::os::unix::fs::symlink(
            Path::new(MEDIA_CACHE_OBJECTS_DIR_NAME).join(hex_digest(b"racing bytes")),
            &stale_link_staging,
        )
        .expect("stale link staging");
        set_mtime(&stale_link_staging, now - Duration::from_secs(2 * 60 * 60));
        // A link that is still live is untouched.
        let live = link_entry(&dir, "live", b"live audio", now);

        let removed = evict_cache_in(&dir, 0, Duration::ZERO, now, &HashSet::new());
        assert_eq!(
            removed, 3,
            "the orphan object and the two stale staging names"
        );
        assert!(!orphan.exists(), "an unreferenced object is collected");
        assert!(racing.exists(), "an object inside the grace window is kept");
        assert!(!stale_object_staging.exists() && !stale_link_staging.exists());
        assert!(live.exists(), "a live entry is untouched");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_fresh_download_replaces_a_damaged_object() {
        let root = test_dir("repair-test");
        let cache = MediaCache {
            dir: root.clone(),
            ..MediaCache::default()
        };
        let dest = cache.path_for("abc").expect("valid id");
        let temp = root.join("download");
        std::fs::write(&temp, b"good audio bytes").expect("write");
        assert!(cache.insert(&temp, &dest));
        // Truncate the object behind the link, then drop the entry the way a
        // failed play does: the damaged object stays in `objects/`, so the
        // re-download must replace it rather than reuse it.
        std::fs::write(&dest, b"good").expect("damage the object");
        assert!(cache.invalidate(&dest));
        std::fs::write(&temp, b"good audio bytes").expect("write");
        assert!(cache.insert(&temp, &dest));
        assert_eq!(std::fs::read(&dest).expect("read"), b"good audio bytes");
        let _ = std::fs::remove_dir_all(&root);
    }
}
