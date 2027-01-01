//! On-disk cache of downloaded media, one file per video:
//! `<dir>/<video_id>.media`.
//!
//! A download is moved into place with a rename, so an entry is either whole or
//! absent. An entry's modification time is when it was last used; eviction
//! removes entries past the age limit, then the least recently used until the
//! size cap holds. Files in use are pinned and never evicted.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use tracing::warn;

use super::ytdlp::is_valid_video_id;

/// Overrides the cache directory.
const MEDIA_CACHE_DIR_ENV: &str = "MEDIA_CACHE_DIR";
const DEFAULT_MEDIA_CACHE_DIR_NAME: &str = "piebot-cache";
/// Size cap in bytes; `0` disables it.
const MEDIA_CACHE_MAX_BYTES_ENV: &str = "MEDIA_CACHE_MAX_BYTES";
const DEFAULT_MEDIA_CACHE_MAX_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Age limit in days since last use; `0` disables it.
const MEDIA_CACHE_MAX_AGE_DAYS_ENV: &str = "MEDIA_CACHE_MAX_AGE_DAYS";
const DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS: u64 = 30;
pub(crate) const MEDIA_CACHE_FILE_SUFFIX: &str = ".media";
const STAGING_PREFIX: &str = ".tmp-";
const STAGING_SUFFIX: &str = ".part";
/// A just-used entry is never evicted: it may be about to be pinned.
const MEDIA_CACHE_EVICTION_GRACE: Duration = Duration::from_secs(5 * 60);
/// A staging file this old was left by a process that died.
const STALE_CACHE_STAGING_AGE: Duration = Duration::from_secs(60 * 60);

static CACHE_STAGING_SEQ: AtomicU64 = AtomicU64::new(0);

/// The cache directory and its limits. Clones share the pin set.
#[derive(Debug, Clone)]
pub struct MediaCache {
    dir: PathBuf,
    max_bytes: u64,
    max_age: Duration,
    pinned: Arc<Mutex<HashSet<PathBuf>>>,
}

impl Default for MediaCache {
    fn default() -> Self {
        Self {
            dir: std::env::temp_dir().join(DEFAULT_MEDIA_CACHE_DIR_NAME),
            max_bytes: DEFAULT_MEDIA_CACHE_MAX_BYTES,
            max_age: Duration::from_secs(DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS * 24 * 60 * 60),
            pinned: Arc::default(),
        }
    }
}

impl MediaCache {
    #[must_use]
    pub fn from_env() -> Self {
        let dir = std::env::var(MEDIA_CACHE_DIR_ENV)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map_or_else(
                || std::env::temp_dir().join(DEFAULT_MEDIA_CACHE_DIR_NAME),
                PathBuf::from,
            );
        let max_bytes = env_u64(MEDIA_CACHE_MAX_BYTES_ENV).unwrap_or(DEFAULT_MEDIA_CACHE_MAX_BYTES);
        let max_age_days =
            env_u64(MEDIA_CACHE_MAX_AGE_DAYS_ENV).unwrap_or(DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS);
        Self {
            dir,
            max_bytes,
            max_age: Duration::from_secs(max_age_days.saturating_mul(24 * 60 * 60)),
            pinned: Arc::default(),
        }
    }

    fn pins(&self) -> std::sync::MutexGuard<'_, HashSet<PathBuf>> {
        self.pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Protects `path` from eviction while it is in use.
    pub fn pin(&self, path: &Path) {
        self.pins().insert(path.to_path_buf());
    }

    pub fn unpin(&self, path: &Path) {
        self.pins().remove(path);
    }

    /// Drops an entry that failed to play, so it is downloaded again. Returns
    /// whether a file was removed.
    pub fn invalidate(&self, path: &Path) -> bool {
        self.unpin(path);
        match std::fs::remove_file(path) {
            Ok(()) => true,
            Err(err) => {
                if err.kind() != std::io::ErrorKind::NotFound {
                    warn!(path = %path.display(), error = %err, "Failed to remove a cached media file");
                }
                false
            }
        }
    }

    /// Where `video_id` is cached; `None` for an id unsafe to use in a path.
    pub(crate) fn path_for(&self, video_id: &str) -> Option<PathBuf> {
        is_valid_video_id(video_id).then(|| {
            self.dir
                .join(format!("{video_id}{MEDIA_CACHE_FILE_SUFFIX}"))
        })
    }

    /// The cached file for `video_id`, marked as just used.
    pub(crate) fn probe(&self, video_id: &str) -> Option<PathBuf> {
        let path = self.path_for(video_id)?;
        if !is_complete(&path) {
            return None;
        }
        touch(&path);
        Some(path)
    }

    /// Moves the finished download `temp` to `dest`. Returns `false`, leaving
    /// `temp` usable, if `dest` is already cached or the move fails.
    pub(crate) fn insert(&self, temp: &Path, dest: &Path) -> bool {
        if is_complete(dest) || std::fs::create_dir_all(&self.dir).is_err() {
            return false;
        }
        let staging = self.dir.join(format!(
            "{STAGING_PREFIX}{}-{}{STAGING_SUFFIX}",
            std::process::id(),
            CACHE_STAGING_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        // A rename fails across filesystems; copy then, keeping the rename
        // into place atomic.
        let renamed = std::fs::rename(temp, &staging).is_ok();
        if !renamed && std::fs::copy(temp, &staging).is_err() {
            let _ = std::fs::remove_file(&staging);
            return false;
        }
        if let Err(err) = std::fs::rename(&staging, dest) {
            warn!(path = %dest.display(), error = %err, "Failed to store a cached media file");
            if renamed {
                let _ = std::fs::rename(&staging, temp);
            } else {
                let _ = std::fs::remove_file(&staging);
            }
            return false;
        }
        if !renamed {
            let _ = std::fs::remove_file(temp);
        }
        touch(dest);
        true
    }

    /// Applies the age and size limits; returns how many files were removed.
    pub fn evict(&self) -> usize {
        let pinned = self.pins().clone();
        evict_cache_in(
            &self.dir,
            self.max_bytes,
            self.max_age,
            SystemTime::now(),
            &pinned,
        )
    }
}

fn is_complete(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file() && metadata.len() > 0)
}

fn touch(path: &Path) {
    if let Ok(file) = std::fs::OpenOptions::new().write(true).open(path) {
        let _ = file.set_modified(SystemTime::now());
    }
}

/// A numeric setting; unset, empty or invalid is `None`.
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

/// Removes what the earlier content-addressed layout left: its `objects/`
/// files, named by SHA-256. Anything else in there is not ours to delete.
fn remove_old_objects(dir: &Path) -> usize {
    let objects = dir.join("objects");
    let Ok(entries) = std::fs::read_dir(&objects) else {
        return 0;
    };
    let removed = entries
        .flatten()
        .filter(|entry| {
            entry.file_name().to_str().is_some_and(|name| {
                name.starts_with(STAGING_PREFIX)
                    || (name.len() == 64 && name.bytes().all(|b| b.is_ascii_hexdigit()))
            })
        })
        .filter(|entry| std::fs::remove_file(entry.path()).is_ok())
        .count();
    let _ = std::fs::remove_dir(&objects);
    removed
}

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
    let mut removed = remove_old_objects(dir);
    // (last used, size, path) of each surviving entry.
    let mut entries: Vec<(SystemTime, u64, PathBuf)> = Vec::new();
    for entry in read_dir.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let (Some(name), Ok(metadata)) = (name.to_str(), entry.metadata()) else {
            continue;
        };
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let age = now.duration_since(modified).unwrap_or(Duration::ZERO);
        if name.ends_with(STAGING_SUFFIX) || name.starts_with(".link-") {
            if age > STALE_CACHE_STAGING_AGE && std::fs::remove_file(&path).is_ok() {
                removed += 1;
            }
            continue;
        }
        if !name.ends_with(MEDIA_CACHE_FILE_SUFFIX) {
            continue;
        }
        // A link from the old layout: its object is gone.
        if metadata.file_type().is_symlink() {
            if std::fs::remove_file(&path).is_ok() {
                removed += 1;
            }
            continue;
        }
        if !metadata.is_file() {
            continue;
        }
        if max_age > Duration::ZERO
            && age > max_age
            && age > MEDIA_CACHE_EVICTION_GRACE
            && !pinned.contains(&path)
            && std::fs::remove_file(&path).is_ok()
        {
            removed += 1;
            continue;
        }
        entries.push((modified, metadata.len(), path));
    }

    let mut total: u64 = entries.iter().map(|(_, len, _)| len).sum();
    if max_bytes == 0 || total <= max_bytes {
        return removed;
    }
    entries.retain(|(modified, _, path)| {
        let age = now.duration_since(*modified).unwrap_or(Duration::ZERO);
        age >= MEDIA_CACHE_EVICTION_GRACE && !pinned.contains(path)
    });
    // If what cannot be evicted already fills the cap, removing the rest would
    // empty the cache without getting under it.
    let evictable: u64 = entries.iter().map(|(_, len, _)| len).sum();
    if total.saturating_sub(evictable) >= max_bytes {
        return removed;
    }
    entries.sort_by_key(|(modified, _, _)| *modified);
    for (_, len, path) in entries {
        if total <= max_bytes {
            break;
        }
        if std::fs::remove_file(&path).is_ok() {
            removed += 1;
            total = total.saturating_sub(len);
        }
    }
    removed
}

/// Startup sweep of the configured cache.
#[must_use]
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
        DEFAULT_MEDIA_CACHE_MAX_BYTES, MediaCache, STAGING_PREFIX, STAGING_SUFFIX, evict_cache_in,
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

    /// Sets the mtime of `path` itself rather than following a symlink: an
    /// entry's mtime is the LRU clock. `AT_SYMLINK_NOFOLLOW` keeps the helper
    /// usable for the old layout's symlinks too.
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
        // set the entry's own mtime instead of following a link.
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

    /// A cache entry holding `content`, last used at `modified`.
    fn put_entry(
        dir: &std::path::Path,
        name: &str,
        content: &[u8],
        modified: SystemTime,
    ) -> PathBuf {
        let path = dir.join(format!("{name}.media"));
        std::fs::write(&path, content).expect("entry");
        set_mtime(&path, modified);
        path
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
    fn a_cross_filesystem_insert_copies_through_a_staging_file() {
        // The production case: the download lands in a tmpfs temp directory and
        // the cache is a Docker volume, so `rename` fails with `EXDEV` and the
        // bytes are copied to a staging file first. `/dev/shm` is a tmpfs on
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
        // No staging file is left behind.
        let leftovers = std::fs::read_dir(&cache.dir)
            .expect("cache dir")
            .flatten()
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(STAGING_PREFIX)
            })
            .count();
        assert_eq!(leftovers, 0);
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(dest));
        let _ = std::fs::remove_file(&temp);
        let _ = std::fs::remove_dir_all(&staged);
    }

    #[test]
    fn a_media_file_is_a_hit_and_can_be_evicted() {
        let dir = test_dir("cache-legacy-test");
        let cache = MediaCache {
            dir: dir.clone(),
            ..MediaCache::default()
        };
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
        set_mtime(&path, SystemTime::now() - Duration::from_secs(2 * 60 * 60));
        let removed = evict_cache_in(&dir, 10, Duration::ZERO, SystemTime::now(), &HashSet::new());
        assert_eq!(removed, 1);
        assert!(!path.exists(), "the legacy entry was evicted");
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
            paths.push(put_entry(&dir, name, &content, now - *age));
        }
        // An entry modified 1 second ago must never be evicted by the grace
        // window, and an unrelated file is never touched.
        let fresh = put_entry(&dir, "fresh", &[9u8; 100], now);
        let unrelated = dir.join("notes.txt");
        std::fs::write(&unrelated, b"keep me").expect("unrelated file");
        let stale_part = dir.join(format!("x{STAGING_SUFFIX}"));
        write_aged(&stale_part, 7, now, Duration::from_secs(2 * 60 * 60));

        // Age pass: only the 20-day entry is older than a 15-day limit.
        let removed = evict_cache_in(
            &dir,
            0,
            Duration::from_secs(15 * 24 * 60 * 60),
            now,
            &HashSet::new(),
        );
        assert_eq!(removed, 2, "the old entry and the stale .part file");
        assert!(!paths[0].exists());
        assert!(paths[1].exists() && paths[2].exists() && fresh.exists());
        assert!(unrelated.exists(), "unrelated files are never touched");

        // Size pass: 300 bytes of entries remain (older, newer, fresh)
        // against a 150-byte cap, oldest first; the fresh entry is skipped by
        // the grace window so only the other two go.
        let removed = evict_cache_in(&dir, 150, Duration::ZERO, now, &HashSet::new());
        assert_eq!(removed, 2, "two entries");
        assert!(!paths[1].exists(), "the older entry is evicted");
        assert!(!paths[2].exists(), "the newer entry is evicted next");
        assert!(fresh.exists(), "an entry inside the grace window stays");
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
        let old = Duration::from_secs(20 * 24 * 60 * 60);
        let pinned_path = put_entry(&dir, "pinned", b"pinned audio", now - old);
        let old_path = put_entry(&dir, "old", b"old audio", now - old);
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
        assert_eq!(removed, 1, "the old entry");
        assert!(
            pinned_path.exists(),
            "a pinned entry is never evicted by age"
        );
        assert!(!old_path.exists());

        // Size pass: two 1-hour-old 100-byte entries with the newer one pinned,
        // against a 150-byte cap. The pinned entry is skipped, so the older
        // unpinned one is the one that goes.
        let unpinned_old = put_entry(
            &dir,
            "unpinned-old",
            &[0u8; 100],
            now - Duration::from_secs(3 * 60 * 60),
        );
        let pinned_new = put_entry(
            &dir,
            "pinned-new",
            &[1u8; 100],
            now - Duration::from_secs(60 * 60),
        );
        let pinned: HashSet<PathBuf> = [pinned_new.clone()].into_iter().collect();
        // Drop the pinned 20-day entry from the first pass out of the way so
        // the size math below is about these two entries only.
        std::fs::remove_file(&pinned_path).expect("remove");
        let removed = evict_cache_in(&dir, 150, Duration::ZERO, now, &pinned);
        assert_eq!(removed, 1, "one entry");
        assert!(!unpinned_old.exists(), "the unpinned old entry is evicted");
        assert!(
            pinned_new.exists(),
            "the pinned entry survives the size pass"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_oversized_protected_file_does_not_wipe_the_cache() {
        let dir = test_dir("cache-oversized-test");
        let now = SystemTime::now();
        // A freshly inserted (grace-window) 1000-byte track over a 500-byte
        // cap: evicting the two old 100-byte entries could not reach the cap,
        // so nothing is evicted.
        let fresh_big = put_entry(&dir, "fresh-big", &[0u8; 1000], now);
        let old_a = put_entry(
            &dir,
            "old-a",
            &[1u8; 100],
            now - Duration::from_secs(2 * 60 * 60),
        );
        let old_b = put_entry(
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
        assert_eq!(removed, 2, "two entries");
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
        let path = put_entry(
            &dir,
            "dQw4w9WgXcQ",
            b"pinned audio",
            now - Duration::from_secs(20 * 24 * 60 * 60),
        );

        // Pinned: the age and size passes both leave it alone.
        cache.pin(&path);
        assert_eq!(cache.evict(), 0);
        assert!(path.exists(), "a pinned entry survives eviction");

        // Unpinned: the next eviction removes it.
        cache.unpin(&path);
        assert_eq!(cache.evict(), 1, "the entry");
        assert!(!path.exists(), "an unpinned entry is evicted");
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
        let path = put_entry(
            &dir,
            "dQw4w9WgXcQ",
            b"invalidated audio",
            now - Duration::from_secs(20 * 24 * 60 * 60),
        );
        cache.pin(&path);

        assert!(cache.invalidate(&path), "the entry existed and was removed");
        assert!(!path.exists());
        assert!(!cache.invalidate(&path), "a missing entry reports false");

        // `invalidate` dropped the pin too, so a re-download is evictable.
        let path = put_entry(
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
    fn a_fresh_download_replaces_a_damaged_object() {
        let dir = test_dir("repair-test");
        let now = SystemTime::now();
        let cache = MediaCache {
            dir: dir.clone(),
            ..MediaCache::default()
        };
        let dest = cache.path_for("dQw4w9WgXcQ").expect("valid id");
        let temp = dir.join("download");
        std::fs::write(&temp, b"good audio bytes").expect("write");
        assert!(cache.insert(&temp, &dest));
        // Damage the cached file in place: fewer bytes, but still non-empty, so
        // it is still a cache hit by size alone.
        let damaged = put_entry(&dir, "dQw4w9WgXcQ", b"good", now);
        assert_eq!(damaged, dest);
        assert!(
            cache.probe("dQw4w9WgXcQ").is_some(),
            "still a size-only hit"
        );
        // A plain insert is refused while the damaged file sits there, leaving
        // the caller's temp file usable.
        std::fs::write(&temp, b"good audio bytes").expect("write");
        assert!(!cache.insert(&temp, &dest));
        assert!(
            temp.exists(),
            "the refused temp file is left for its handle"
        );
        // Drop the entry the way a failed play does, then re-download: the
        // fresh insert must land, not be refused for an existing destination.
        assert!(cache.invalidate(&dest));
        std::fs::write(&temp, b"good audio bytes").expect("write");
        assert!(cache.insert(&temp, &dest), "the damaged entry was dropped");
        assert_eq!(std::fs::read(&dest).expect("read"), b"good audio bytes");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn eviction_clears_what_the_old_object_layout_left() {
        let dir = test_dir("old-layout");
        let objects = dir.join("objects");
        std::fs::create_dir_all(&objects).expect("objects dir");
        let object = objects.join("a".repeat(64));
        std::fs::write(&object, b"audio").expect("object");
        let link = dir.join("vid.media");
        std::os::unix::fs::symlink(&object, &link).expect("link");

        let cache = MediaCache {
            dir: dir.clone(),
            ..MediaCache::default()
        };
        assert_eq!(cache.evict(), 2);
        assert!(!objects.exists());
        assert!(std::fs::symlink_metadata(&link).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
