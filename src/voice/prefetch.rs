//! Prefetching a linked playlist's tracks into the media cache.
//!
//! `!playlist save <playlist-url> <name>` stores only the URL: playing it goes
//! through the normal `!play <url>` lookup path, so edits made on YouTube or
//! Spotify are picked up on the next play. To avoid re-downloading every track
//! each time, the save also kicks off a bounded background task that resolves
//! the URL once through Lavalink and downloads each track into the local media
//! cache (keyed by YouTube video id, see [`MediaCache`]); a later prepare of
//! the same track is then a cache hit.
//!
//! Spotify entries are matched to their YouTube video first with the same lazy
//! matcher the playback path uses ([`match_spotify_track`], sharing the
//! process-wide [`ResolveCache`] memo), then downloaded by the matched video
//! id. The task is bounded on every axis: at most
//! [`MAX_PREFETCH_TRACKS`] tracks, one track at a time, with the same lookup
//! and download timeouts as playback, and it stops quietly at the first
//! systemic failure (Lavalink unreachable, disk full, …) instead of retrying
//! the same failure down the whole playlist.

use std::sync::Arc;

use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

use super::{
    lavalink::{LavalinkClient, normalize_identifier},
    queue::{QueuedTrack, decode_load_result},
    resolve::{ResolveCache, SpotifyMatch, match_spotify_track},
    ytdlp::{MediaSource, YtdlpResolver},
};

/// The most tracks one prefetch task downloads (a saved playlist is capped at
/// [`crate::db::playlist::MAX_TRACKS_PER_PLAYLIST`]; this is the background
/// download budget per save).
pub const MAX_PREFETCH_TRACKS: usize = 200;

/// How many prefetch tasks may run at once across the process. A semaphore
/// permit is held per track download, so many linked playlists saved at once
/// cannot saturate the network or disk.
const MAX_CONCURRENT_PREFETCHES: usize = 2;

/// How long the initial Lavalink lookup of the playlist URL may take (the
/// same long budget the `!play <url>` lookup uses).
const PREFETCH_LOOKUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// How long one track download (resolve + fetch) may take.
const PREFETCH_TRACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// Runs one prefetch task for `url`: the tracks to download are resolved
/// through Lavalink and then downloaded one by one into the media cache.
///
/// Returns the number of tracks downloaded (including cache hits), and the
/// number that failed or were skipped. Pure I/O, no shared state beyond the
/// caches: a panic cannot be observed through the returned summary only, so
/// every error is swallowed and logged.
pub async fn prefetch_playlist(
    lavalink: &LavalinkClient,
    resolve_cache: &ResolveCache,
    ytdlp: &YtdlpResolver,
    semaphore: &Arc<Semaphore>,
    url: &str,
) -> PrefetchSummary {
    let mut summary = PrefetchSummary::default();
    let playlist = match lookup_playlist(lavalink, url).await {
        Ok(tracks) => tracks,
        Err(err) => {
            warn!(%url, error = %err, "Could not resolve the linked playlist; skipping the prefetch");
            summary.failed += 1;
            return summary;
        }
    };
    let total = playlist.len();
    for track in prefetch_plan(playlist) {
        if summary.cancelled {
            break;
        }
        let video_id = match video_for_track(lavalink, resolve_cache, &track).await {
            Some(video_id) => video_id,
            None => {
                summary.failed += 1;
                continue;
            }
        };
        if ytdlp.cache().probe(&video_id).is_some() {
            summary.cached += 1;
            continue;
        }
        match download_track(ytdlp, &video_id, semaphore).await {
            TrackDownload::Downloaded => summary.downloaded += 1,
            TrackDownload::Failed(systemic) => {
                summary.failed += 1;
                if systemic {
                    // A systemic failure (network, disk, yt-dlp missing) would
                    // fail the same way for every remaining track: stop.
                    summary.cancelled = true;
                }
            }
        }
    }
    info!(
        %url,
        tracks = total,
        downloaded = summary.downloaded,
        cached = summary.cached,
        failed = summary.failed,
        "Prefetched a linked playlist into the media cache"
    );
    summary
}

/// The outcome of one background prefetch task, for logging and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PrefetchSummary {
    /// Tracks that were downloaded into the cache by this task.
    pub downloaded: usize,
    /// Tracks that were already cached (cache hits).
    pub cached: usize,
    /// Tracks that could not be matched or downloaded.
    pub failed: usize,
    /// Whether the task stopped early on a systemic failure.
    pub cancelled: bool,
}

/// Resolves the playlist URL through Lavalink and decodes it to queue entries.
async fn lookup_playlist(
    lavalink: &LavalinkClient,
    url: &str,
) -> std::result::Result<Vec<QueuedTrack>, String> {
    let identifier = normalize_identifier(url);
    let body = match tokio::time::timeout(
        PREFETCH_LOOKUP_TIMEOUT,
        lavalink.load_tracks(&identifier),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(err)) => return Err(format!("the music server failed: {err}")),
        Err(_) => return Err("the music server timed out".to_string()),
    };
    let decoded = decode_load_result(body)?;
    Ok(decoded.entries)
}

/// The YouTube video id to download for `track`: the video id itself for a
/// YouTube entry, the lazy match for a Spotify entry.
async fn video_for_track(
    lavalink: &LavalinkClient,
    resolve_cache: &ResolveCache,
    track: &QueuedTrack,
) -> Option<String> {
    match match_spotify_track(lavalink, resolve_cache, track).await {
        SpotifyMatch::Matched(video_id) => Some(video_id),
        SpotifyMatch::NoMatch => {
            debug!(title = %track.title, "No YouTube match for a Spotify track; not prefetching it");
            None
        }
        SpotifyMatch::SearchUnavailable(reason) => {
            warn!(reason = %reason, "The YouTube search for a Spotify track was unavailable; not prefetching it");
            None
        }
    }
}

/// The outcome of downloading one track.
enum TrackDownload {
    /// The track is in the media cache (downloaded or already there).
    Downloaded,
    /// The download failed; `true` when the failure is systemic (stop the
    /// task) rather than about this track.
    Failed(bool),
}

/// Downloads `video_id` into the media cache, bounded by the shared semaphore
/// and the per-track timeout. A cache hit is a success without a download.
async fn download_track(
    ytdlp: &YtdlpResolver,
    video_id: &str,
    semaphore: &Arc<Semaphore>,
) -> TrackDownload {
    let Ok(_permit) = semaphore.acquire().await else {
        return TrackDownload::Failed(true);
    };
    match tokio::time::timeout(PREFETCH_TRACK_TIMEOUT, ytdlp.open_audio_stream(video_id)).await {
        Ok(Ok(MediaSource::File(_))) => TrackDownload::Downloaded,
        Ok(Ok(MediaSource::Stream(stream))) => {
            // A long track opened as a chunked stream: draining it to the end
            // is what promotes the temp file into the cache. The stream is
            // dropped at the end (a partial body is never cached).
            loop {
                match tokio::time::timeout(PREFETCH_TRACK_TIMEOUT, stream.next_chunk()).await {
                    Ok(Ok(Some(_))) => continue,
                    Ok(Ok(None)) => return TrackDownload::Downloaded,
                    Ok(Err(err)) => {
                        warn!(video_id = %video_id, error = %err, "A prefetch download failed mid-stream");
                        return TrackDownload::Failed(false);
                    }
                    Err(_) => {
                        warn!(video_id = %video_id, "A prefetch download timed out mid-stream");
                        return TrackDownload::Failed(false);
                    }
                }
            }
        }
        Ok(Err(err)) => {
            let systemic = match &*err {
                crate::error::AppError::Media(media) => media.is_systemic(),
                // Any other failure here is about the bot or the network, not
                // one track (the same classification the playback path uses).
                _ => true,
            };
            warn!(
                video_id = %video_id,
                error = %err,
                systemic,
                "Could not prefetch a track into the media cache"
            );
            TrackDownload::Failed(systemic)
        }
        Err(_) => {
            warn!(video_id = %video_id, "A prefetch download timed out");
            TrackDownload::Failed(false)
        }
    }
}

/// Spawns the background prefetch for a linked playlist `url`. The save reply
/// does not wait for it: the playlist is saved immediately and its tracks are
/// downloaded into the cache in the background.
pub fn spawn_prefetch(
    lavalink: LavalinkClient,
    resolve_cache: ResolveCache,
    ytdlp: YtdlpResolver,
    semaphore: Arc<Semaphore>,
    url: String,
) {
    tokio::spawn(async move {
        let summary = prefetch_playlist(&lavalink, &resolve_cache, &ytdlp, &semaphore, &url).await;
        if summary.failed > 0 {
            debug!(
                %url,
                failed = summary.failed,
                "The linked playlist prefetch finished with failures"
            );
        }
    });
}

/// The process-wide prefetch semaphore (see [`MAX_CONCURRENT_PREFETCHES`]).
#[must_use]
pub fn new_semaphore() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(MAX_CONCURRENT_PREFETCHES))
}

/// The tracks one prefetch task downloads: the first [`MAX_PREFETCH_TRACKS`]
/// entries of the resolved playlist, in order.
fn prefetch_plan(tracks: Vec<QueuedTrack>) -> Vec<QueuedTrack> {
    tracks.into_iter().take(MAX_PREFETCH_TRACKS).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voice::queue::TrackSource;

    fn tracks(count: usize) -> Vec<QueuedTrack> {
        (0..count)
            .map(|i| QueuedTrack {
                source: TrackSource::YouTube {
                    video_id: format!("v{i}"),
                },
                title: format!("t{i}"),
                author: "a".to_string(),
                duration_ms: 1_000,
                requester: None,
            })
            .collect()
    }

    #[test]
    fn prefetch_plan_caps_the_tracks_and_keeps_order() {
        let planned = prefetch_plan(tracks(MAX_PREFETCH_TRACKS + 10));
        assert_eq!(planned.len(), MAX_PREFETCH_TRACKS);
        assert_eq!(planned[0].identity(), "youtube:v0");
        assert_eq!(
            planned[MAX_PREFETCH_TRACKS - 1].identity(),
            format!("youtube:v{}", MAX_PREFETCH_TRACKS - 1)
        );
        assert!(prefetch_plan(Vec::new()).is_empty());
    }

    #[test]
    fn prefetch_summaries_start_empty() {
        let summary = PrefetchSummary::default();
        assert_eq!(
            summary,
            PrefetchSummary {
                downloaded: 0,
                cached: 0,
                failed: 0,
                cancelled: false
            }
        );
    }
}
