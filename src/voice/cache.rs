//! On-disk media cache for downloaded tracks.
//!
//! Every finished download is moved into a cache directory keyed by YouTube
//! video id (`<video_id>.media`), so a later prepare of the same track reuses
//! the file without running yt-dlp or fetching the stream again (replaying a
//! saved playlist is free). The stored `saved_playlist_tracks.identifier` is
//! already the key, so no database change is needed.
//!
//! [`MediaCache::evict`] keeps the cache under a size cap
//! (`MEDIA_CACHE_MAX_BYTES`) and an age limit (`MEDIA_CACHE_MAX_AGE_DAYS`),
//! oldest-mtime-first (a cache hit refreshes the mtime, so this is an
//! LRU-ish order). Two kinds of files are never evicted: files modified within
//! [`MEDIA_CACHE_EVICTION_GRACE`] (a live prepare may be about to open one, or
//! it was just inserted), and files the voice session has pinned with
//! [`MediaCache::pin`] — the currently playing track's media, so a long track
//! older than the grace window cannot be evicted out from under FFmpeg.
//!
//! A [`MediaCache`] clone shares its configuration and its pin set, so a
//! cloned resolver sees the same pins as the original.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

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
/// Suffix of a cached media file: `<cache_dir>/<video_id>.media`. The video
/// id is validated as `[A-Za-z0-9_-]{1,64}`, so the name is a safe file name
/// on every platform; there is no `.m4a` extension because FFmpeg probes the
/// container from the content itself.
pub(crate) const MEDIA_CACHE_FILE_SUFFIX: &str = ".media";
/// Suffix of a staging copy made inside the cache directory when a `rename`
/// out of the temp directory fails (a different filesystem: `EXDEV`). The
/// final `.media` name only ever appears via a same-directory `rename`, so an
/// existing `.media` file is always complete.
const MEDIA_CACHE_STAGING_SUFFIX: &str = ".part";
/// A cached file modified this recently is never evicted: a prepare may be
/// about to hand the file to FFmpeg (or the file was just inserted).
const MEDIA_CACHE_EVICTION_GRACE: Duration = Duration::from_secs(5 * 60);
/// A staging (`.part`) copy older than this is a leftover from a process that
/// died mid-copy and is swept by [`evict_cache_in`]. Matches the one-hour age
/// the temp-file sweep uses.
const STALE_CACHE_STAGING_AGE: Duration = Duration::from_secs(60 * 60);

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

    /// Deletes a cached media file, so the next prepare re-downloads the track
    /// instead of reusing a bad file (used when FFmpeg fails on a cached
    /// file). Returns whether a file existed and was removed.
    ///
    /// Any pin on `path` is dropped with the file: a deleted file cannot be
    /// playing.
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

    /// Looks up a complete cached file for `video_id`. A hit also refreshes
    /// the file's mtime so eviction's least-recently-used ordering reflects
    /// the last play. Missing, empty, or non-file entries are misses.
    pub(crate) fn probe(&self, video_id: &str) -> Option<PathBuf> {
        let path = self.path_for(video_id)?;
        let metadata = std::fs::metadata(&path).ok()?;
        if !metadata.is_file() || metadata.len() == 0 {
            return None;
        }
        // Best effort: opening read-write and setting the mtime to now works
        // for the file's owner (we created it).
        if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&path) {
            let _ = file.set_modified(SystemTime::now());
        }
        Some(path)
    }

    /// Inserts a finished download at `dest` from the temp file `temp`.
    ///
    /// The common case is a `rename` (same filesystem, atomic, and the final
    /// name never exists half-written). When `temp` and the cache are on
    /// different filesystems (`EXDEV`) the file is copied to a staging name
    /// inside the cache directory and `rename`d into place, so a `.media`
    /// file still only ever appears complete. An existing non-empty `dest` is
    /// left alone (another download won the race). Returns whether `dest`
    /// holds a valid cached file afterwards.
    pub(crate) fn insert(&self, temp: &Path, dest: &Path) -> bool {
        if self.probe_path_is_complete(dest) {
            // Another download already cached this track; the caller's temp
            // file stays a temp file and is removed when its handle drops.
            return false;
        }
        if std::fs::create_dir_all(&self.dir).is_err() {
            warn!(dir = %self.dir.display(), "Failed to create the media cache directory");
            return false;
        }
        if std::fs::rename(temp, dest).is_err() {
            // Most likely `EXDEV` (the temp dir and the cache dir are on
            // different filesystems): copy to a staging name inside the
            // cache dir, then `rename` into place, so the `.media` name only
            // ever appears complete.
            let staging = dest.with_file_name(format!(
                "{}.{}{}",
                dest.file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("staging"),
                std::process::id(),
                MEDIA_CACHE_STAGING_SUFFIX
            ));
            let moved =
                std::fs::copy(temp, &staging).is_ok() && std::fs::rename(&staging, dest).is_ok();
            if !moved {
                let _ = std::fs::remove_file(&staging);
                warn!(
                    path = %dest.display(),
                    "Failed to move the downloaded media into the cache; keeping the temp file"
                );
                return false;
            }
            // The copy left the temp file behind; remove it now that the
            // cache holds a complete copy.
            let _ = std::fs::remove_file(temp);
        }
        true
    }

    /// Whether `path` already holds a complete cached file.
    fn probe_path_is_complete(&self, path: &Path) -> bool {
        std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file() && metadata.len() > 0)
    }

    /// Runs eviction against the wall clock. Returns the number of files
    /// removed.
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

/// Evicts cached media from `dir` at time `now`: files older than `max_age`
/// are removed, then while the total size exceeds `max_bytes` the evictable
/// files are removed oldest-by-mtime first (an LRU-ish order, kept current
/// because a cache hit refreshes the mtime).
///
/// A file is never evicted when it is in `pinned` or was modified within
/// [`MEDIA_CACHE_EVICTION_GRACE`] (a live prepare may be about to open one, or
/// it was just inserted). Protected files still count toward the total size.
/// The size pass only removes evictable files when doing so can actually reach
/// `max_bytes`: if the protected files alone already exceed the cap (one
/// oversized pinned or just-inserted track), evicting the rest would not get
/// under the cap, so nothing is evicted.
///
/// Stale `.part` staging copies older than [`STALE_CACHE_STAGING_AGE`] are
/// cleaned up too but do not count toward the size total. A `max_age` of
/// zero, a `max_bytes` of zero, or a missing directory makes the corresponding
/// pass a no-op; unreadable entries are skipped. Returns the number of files
/// removed.
fn evict_cache_in(
    dir: &Path,
    max_bytes: u64,
    max_age: Duration,
    now: SystemTime,
    pinned: &HashSet<PathBuf>,
) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    struct Entry {
        path: PathBuf,
        len: u64,
        modified: SystemTime,
    }
    let mut files: Vec<Entry> = Vec::new();
    let mut removed = 0;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let age = now.duration_since(modified).unwrap_or(Duration::ZERO);
        if name.ends_with(MEDIA_CACHE_STAGING_SUFFIX) {
            if age > STALE_CACHE_STAGING_AGE && std::fs::remove_file(entry.path()).is_ok() {
                removed += 1;
            }
            continue;
        }
        if !name.ends_with(MEDIA_CACHE_FILE_SUFFIX) {
            continue;
        }
        if max_age > Duration::ZERO
            && age > max_age
            && age > MEDIA_CACHE_EVICTION_GRACE
            && !pinned.contains(&entry.path())
            && std::fs::remove_file(entry.path()).is_ok()
        {
            removed += 1;
            continue;
        }
        files.push(Entry {
            path: entry.path(),
            len: metadata.len(),
            modified,
        });
    }
    // Size pass: oldest first, skipping pinned and grace-window files.
    let total: u64 = files.iter().map(|entry| entry.len).sum();
    if max_bytes > 0 && total > max_bytes {
        let evictable = |entry: &Entry| {
            let age = now.duration_since(entry.modified).unwrap_or(Duration::ZERO);
            age >= MEDIA_CACHE_EVICTION_GRACE && !pinned.contains(&entry.path)
        };
        let mut candidates: Vec<&Entry> = files.iter().filter(|entry| evictable(entry)).collect();
        let evictable_bytes: u64 = candidates.iter().map(|entry| entry.len).sum();
        let protected_bytes = total.saturating_sub(evictable_bytes);
        if protected_bytes < max_bytes {
            let mut remaining = total;
            candidates.sort_by_key(|entry| entry.modified);
            for entry in candidates {
                if remaining <= max_bytes {
                    break;
                }
                if std::fs::remove_file(&entry.path).is_ok() {
                    remaining = remaining.saturating_sub(entry.len);
                    removed += 1;
                }
            }
        }
    }
    removed
}

/// Evicts the media cache configured by the environment (startup eviction
/// from `main`). Returns the number of files removed.
pub fn evict_media_cache() -> usize {
    MediaCache::from_env().evict()
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
        time::{Duration, SystemTime},
    };

    use super::{
        DEFAULT_MEDIA_CACHE_MAX_BYTES, MEDIA_CACHE_FILE_SUFFIX, MEDIA_CACHE_STAGING_SUFFIX,
        MediaCache, evict_cache_in,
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
        assert!(dest.exists(), "the file is now in the cache");
        assert!(!temp.exists(), "the temp file moved away");
        assert_eq!(
            std::fs::read(&dest).expect("cached content"),
            b"downloaded audio"
        );
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(dest.clone()));

        // A second insert for the same id keeps the existing cached file and
        // reports `false`, so the caller keeps its temp handle.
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
    fn eviction_removes_old_files_then_oldest_over_the_size_cap() {
        let dir = test_dir("cache-evict-test");
        let now = SystemTime::now();
        let ages = [
            ("oldest", Duration::from_secs(20 * 24 * 60 * 60)),
            ("older", Duration::from_secs(10 * 24 * 60 * 60)),
            ("newer", Duration::from_secs(2 * 24 * 60 * 60)),
        ];
        let mut paths = Vec::new();
        for (name, age) in ages {
            let path = dir.join(format!("{name}{MEDIA_CACHE_FILE_SUFFIX}"));
            write_aged(&path, 100, now, age);
            paths.push(path);
        }
        // A file modified 1 second ago must never be evicted by the grace
        // window, and an unrelated file is never touched.
        let fresh = dir.join(format!("fresh{MEDIA_CACHE_FILE_SUFFIX}"));
        std::fs::write(&fresh, vec![0u8; 100]).expect("fresh file");
        let unrelated = dir.join("notes.txt");
        std::fs::write(&unrelated, b"keep me").expect("unrelated file");
        let stale_part = dir.join(format!("x{MEDIA_CACHE_STAGING_SUFFIX}"));
        write_aged(&stale_part, 7, now, Duration::from_secs(2 * 60 * 60));

        // Age pass: only the 20-day file is older than a 15-day limit.
        let removed = evict_cache_in(
            &dir,
            0,
            Duration::from_secs(15 * 24 * 60 * 60),
            now,
            &HashSet::new(),
        );
        assert_eq!(removed, 2, "the old .media file and the stale .part file");
        assert!(!paths[0].exists());
        assert!(paths[1].exists() && paths[2].exists() && fresh.exists());
        assert!(unrelated.exists(), "unrelated files are never touched");

        // Size pass: 300 bytes of .media files remain (older, newer, fresh)
        // against a 150-byte cap, oldest first; the fresh file is skipped by
        // the grace window so only the other two go.
        let removed = evict_cache_in(&dir, 150, Duration::ZERO, now, &HashSet::new());
        assert_eq!(removed, 2);
        assert!(!paths[1].exists(), "the older file is evicted");
        assert!(!paths[2].exists(), "the newer file is evicted next");
        assert!(fresh.exists(), "a file inside the grace window stays");
        assert!(unrelated.exists());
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
        let pinned_path = dir.join(format!("pinned{MEDIA_CACHE_FILE_SUFFIX}"));
        let old_path = dir.join(format!("old{MEDIA_CACHE_FILE_SUFFIX}"));
        write_aged(
            &pinned_path,
            100,
            now,
            Duration::from_secs(20 * 24 * 60 * 60),
        );
        write_aged(&old_path, 100, now, Duration::from_secs(20 * 24 * 60 * 60));
        let pinned: HashSet<PathBuf> = [pinned_path.clone()].into_iter().collect();

        // Age pass: the pinned 20-day file survives a 15-day limit, the other
        // old file does not.
        let removed = evict_cache_in(
            &dir,
            0,
            Duration::from_secs(15 * 24 * 60 * 60),
            now,
            &pinned,
        );
        assert_eq!(removed, 1);
        assert!(
            pinned_path.exists(),
            "a pinned file is never evicted by age"
        );
        assert!(!old_path.exists());

        // Size pass: two 1-hour-old 100-byte files with the newer one pinned,
        // against a 150-byte cap. The pinned file is skipped, so the older
        // unpinned file is the one that goes.
        let unpinned_old = dir.join(format!("unpinned-old{MEDIA_CACHE_FILE_SUFFIX}"));
        let pinned_new = dir.join(format!("pinned-new{MEDIA_CACHE_FILE_SUFFIX}"));
        write_aged(&pinned_new, 100, now, Duration::from_secs(60 * 60));
        write_aged(&unpinned_old, 100, now, Duration::from_secs(3 * 60 * 60));
        let pinned: HashSet<PathBuf> = [pinned_new.clone()].into_iter().collect();
        // Drop the pinned 20-day file from the first pass out of the way so
        // the size math below is about these two files only.
        std::fs::remove_file(&pinned_path).expect("remove first-pass file");
        let removed = evict_cache_in(&dir, 150, Duration::ZERO, now, &pinned);
        assert_eq!(removed, 1);
        assert!(!unpinned_old.exists(), "the unpinned old file is evicted");
        assert!(
            pinned_new.exists(),
            "the pinned file survives the size pass"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_oversized_protected_file_does_not_wipe_the_cache() {
        let dir = test_dir("cache-oversized-test");
        let now = SystemTime::now();
        // A freshly inserted (grace-window) 1000-byte track over a 500-byte
        // cap: evicting the two old 100-byte files could not reach the cap,
        // so nothing is evicted.
        let fresh_big = dir.join(format!("fresh-big{MEDIA_CACHE_FILE_SUFFIX}"));
        std::fs::write(&fresh_big, vec![0u8; 1000]).expect("fresh big file");
        let old_a = dir.join(format!("old-a{MEDIA_CACHE_FILE_SUFFIX}"));
        let old_b = dir.join(format!("old-b{MEDIA_CACHE_FILE_SUFFIX}"));
        write_aged(&old_a, 100, now, Duration::from_secs(2 * 60 * 60));
        write_aged(&old_b, 100, now, Duration::from_secs(2 * 60 * 60));

        let removed = evict_cache_in(&dir, 500, Duration::ZERO, now, &HashSet::new());
        assert_eq!(removed, 0, "eviction that cannot reach the cap is skipped");
        assert!(fresh_big.exists() && old_a.exists() && old_b.exists());

        // With a 1050-byte cap the protected file fits, so eviction of the old
        // files can reach the cap and both go (1200 -> 1000).
        let removed = evict_cache_in(&dir, 1050, Duration::ZERO, now, &HashSet::new());
        assert_eq!(removed, 2);
        assert!(!old_a.exists() && !old_b.exists());
        assert!(fresh_big.exists(), "the grace-window file still stays");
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
        let path = cache.path_for("dQw4w9WgXcQ").expect("valid id");
        write_aged(&path, 100, now, Duration::from_secs(20 * 24 * 60 * 60));

        // Pinned: the age and size passes both leave it alone.
        cache.pin(&path);
        assert_eq!(cache.evict(), 0);
        assert!(path.exists(), "a pinned file survives eviction");

        // Unpinned: the next eviction removes it.
        cache.unpin(&path);
        assert_eq!(cache.evict(), 1);
        assert!(!path.exists(), "an unpinned file is evicted");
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
        let path = cache.path_for("dQw4w9WgXcQ").expect("valid id");
        write_aged(&path, 100, now, Duration::from_secs(20 * 24 * 60 * 60));
        cache.pin(&path);

        assert!(cache.invalidate(&path), "the file existed and was removed");
        assert!(!path.exists());
        assert!(!cache.invalidate(&path), "a missing file reports false");

        // `invalidate` dropped the pin too: a re-downloaded file at the same
        // path is evictable again.
        write_aged(&path, 100, now, Duration::from_secs(20 * 24 * 60 * 60));
        assert_eq!(cache.evict(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
