//! Track lookups and media preparation, run off the guild actor.
//!
//! A `!play` query is resolved through the catalog ([`resolve_query`]) and a
//! queued track's media is opened by a prepare task ([`prepare_track`]). Both
//! run outside the actor loop so a slow lookup or download never blocks a
//! guild's other commands; the actor applies their results by generation.
//!
//! This module also owns the timeout budgets those tasks run under and the
//! classification of a failed start (systemic: about the bot; track-level:
//! about the track), which decides whether a failed track stays queued.

use std::time::Duration;

use crate::{
    error::AppError,
    voice::{
        queue::QueuedTrack,
        resolve::{ResolveCache, SpotifyMatch, match_spotify_track, memoized_video_id},
        youtube::{Catalog, is_link},
        ytdlp::{MediaError, MediaSource, YtdlpResolver},
    },
};

use super::reply::{skipped_live_note, skipped_too_long_note};
use super::state::LookupTracks;

/// How long a command handler waits for its guild actor to answer before
/// replying "timed out" (the actor may be waiting on a grant, a track
/// lookup, or a LiveKit connect).
pub(super) const REPLY_TIMEOUT: Duration = Duration::from_secs(15);

/// How long `!play` waits for its guild actor's reply. A Spotify single and a
/// Spotify playlist both need only the one lookup (bounded by
/// [`lookup_timeout`], well under the generic reply timeout): Spotify tracks
/// are matched to YouTube lazily, when each reaches the front of the queue, so
/// queueing a playlist never searches. A pending join (10 s) + the URL lookup
/// (60 s) = 70 s < 90 s, so this budget covers the slower playlist lookup. The
/// lookup runs in its own task (not on the actor), so this only bounds the
/// waiting command handler, never the guild's actor loop.
pub(super) const PLAY_REPLY_TIMEOUT: Duration = Duration::from_secs(90);

/// How long one network step (a media-stream open, a LiveKit connect, a
/// gateway op 4) may take before it is abandoned. Each guild has its own
/// actor, so this bounds the actor's own latency without affecting any other
/// guild. Media fetches run in a prepare task off the actor, so a slow
/// download no longer stalls the actor at all.
pub(super) const NETWORK_TIMEOUT: Duration = Duration::from_secs(20);
/// How long a media prepare may take: `open_audio_stream` resolves the stream
/// URL with yt-dlp, and an extractor-failure retry may run a 60 s self-update
/// first. Kept above that so an update+retry is not reported as a timeout.
///
/// A Spotify track's prepare first matches the track to a YouTube video id
/// (each search query bounded by its own timeout); this budget then covers the
/// download from that video id, exactly as for a YouTube track.
pub(super) const MEDIA_OPEN_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a track lookup for `!play` may take when the query is plain
/// text (a single search). The lookup runs in its own task (see
/// [`GuildActor::do_play`]), so this bounds that task rather than the guild's
/// actor.
///
/// [`GuildActor::do_play`]: super::actor::GuildActor::do_play
pub(super) const LOOKUP_TIMEOUT: Duration = Duration::from_secs(20);
/// How long a track lookup for `!play` may take when the query is a URL.
/// A URL may be a playlist, which can
/// take far longer than a search (a thousand-track Spotify playlist easily
/// takes over ten seconds), so URLs get a longer budget. See
/// [`lookup_timeout`].
pub(super) const URL_LOOKUP_TIMEOUT: Duration = Duration::from_secs(60);

/// The lookup timeout for `query`: a link (`http(s)` URL or a
/// `spotify:{kind}:{id}` URI) may be a playlist, so it gets
/// [`URL_LOOKUP_TIMEOUT`]; a plain-text query is a single search and keeps
/// [`LOOKUP_TIMEOUT`]. Whether a link is actually a playlist is only known
/// once the load result arrives, so the rule keys on the query alone (see
/// [`is_link`]).
#[must_use]
pub(super) fn lookup_timeout(query: &str) -> Duration {
    if is_link(query) {
        URL_LOOKUP_TIMEOUT
    } else {
        LOOKUP_TIMEOUT
    }
}

/// How long a pending join waits for its `VOICE_SERVER_UPDATE` grant before it
/// is expired. Without this a lost grant leaves the guild wedged: every later
/// `!play` only replaces the pending play and never sends op 4 again.
///
/// Kept well below [`REPLY_TIMEOUT`] so the join-failure reply (sent when this
/// expires) reaches the command handler before it gives up with the generic
/// "timed out" message.
pub(super) const JOIN_TIMEOUT: Duration = Duration::from_secs(10);
/// How long posting a system note may take. The post runs in its own task, so
/// this only bounds that task.
pub(super) const NOTE_TIMEOUT: Duration = Duration::from_secs(5);

/// What one prepare task produced: the opened media (with the video id it was
/// opened from), or why it failed.
///
/// Kept separate from `Result<MediaSource>` so the actor can tell a Spotify
/// track with no YouTube match (a track-level failure: skip it) from a search
/// that could not run at all (systemic: keep the track queued).
pub(super) enum PreparedOutcome {
    /// The media is open and ready to decode; `video_id` is the YouTube video
    /// id it came from (the track's own, or the match for a Spotify track).
    Ready {
        /// The YouTube video id the media stream was opened from.
        video_id: String,
        /// The opened media.
        media: MediaSource,
    },
    /// The prepare failed: the track is skipped or kept per [`StartFailure`].
    Failed(StartFailure),
}

/// Why a track's prepare failed, and whether it says anything about the track.
///
/// Mirrors the systemic-vs-track split [`is_systemic_start_error`] makes for
/// media errors, extended to the lazy Spotify match: a track with no YouTube
/// match is about the track, a search that could not run is about the server.
#[derive(Debug)]
pub(super) enum StartFailure {
    /// The media could not be opened (yt-dlp, download, network): classified by
    /// [`is_systemic_start_error`] on the typed error.
    Media(exn::Exn<AppError>),
    /// A Spotify track that no YouTube search matched (or that has nothing
    /// searchable at all): about the track itself, so it is skipped.
    NoMatch,
    /// The YouTube search itself could not run (yt-dlp failing, every
    /// query timed out): systemic, so the track stays queued.
    SearchUnavailable(String),
}

impl StartFailure {
    /// Whether this failure is about the bot or the network rather than the
    /// track: such a failure keeps the track queued instead of burning through
    /// the queue.
    #[must_use]
    pub(super) fn is_systemic(&self) -> bool {
        match self {
            Self::Media(err) => is_systemic_start_error(err),
            Self::NoMatch => false,
            Self::SearchUnavailable(_) => true,
        }
    }

    /// The user-facing reason this track did not start.
    #[must_use]
    pub(super) fn message(&self) -> String {
        match self {
            Self::Media(err) => err.to_string(),
            Self::NoMatch => "no YouTube match could be found for this Spotify track".to_string(),
            Self::SearchUnavailable(reason) => {
                format!("the YouTube search could not run ({reason})")
            }
        }
    }
}

/// What a failed prepare does to the queue, decided from the failure and
/// whether another attempt is allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FailureDisposition {
    /// A systemic failure: keep the track queued at the front and stop.
    Requeue,
    /// A track-level failure within the cap: drop the track, try the next.
    TryNext,
    /// A track-level failure at the cap: drop the track and stop, leaving the
    /// rest pending.
    Stop,
}

/// Decides what a failed prepare does to the queue. `may_try_next` is the
/// result of counting the failure against
/// [`MAX_CONSECUTIVE_START_FAILURES`] (only consulted for a track-level
/// failure: a systemic one must not consume the cap).
///
/// [`MAX_CONSECUTIVE_START_FAILURES`]: super::state::MAX_CONSECUTIVE_START_FAILURES
#[must_use]
pub(super) fn failure_disposition(
    failure: &StartFailure,
    may_try_next: bool,
) -> FailureDisposition {
    if failure.is_systemic() {
        FailureDisposition::Requeue
    } else if may_try_next {
        FailureDisposition::TryNext
    } else {
        FailureDisposition::Stop
    }
}

/// The prepare decision for a finished Spotify match: the YouTube video id to
/// download, or the failure the actor must apply. Pure so the routing of a
/// no-match track (skipped) versus an unavailable search (systemic) is
/// unit-testable without a live lookup.
pub(super) fn match_decision(matched: SpotifyMatch) -> std::result::Result<String, StartFailure> {
    match matched {
        SpotifyMatch::Matched(video_id) => Ok(video_id),
        SpotifyMatch::NoMatch => Err(StartFailure::NoMatch),
        SpotifyMatch::SearchUnavailable(reason) => Err(StartFailure::SearchUnavailable(reason)),
    }
}

/// Whether a start failure says nothing about the track itself (a broken
/// yt-dlp, a timeout, a network/HTTP failure). Such a failure must keep the
/// track queued instead of burning through the queue: the next track would fail
/// the same way.
///
/// The distinction is made on the typed [`AppError::Media`] error, not on its
/// text: [`MediaError::is_systemic`] classifies each failure at the point it
/// is produced in `ytdlp.rs`. Any other `AppError` on this path is about the
/// bot or the network, so it is systemic too; a bare [`AppError::Internal`]
/// carries no classification and is treated as track-level so a genuinely
/// broken track cannot wedge the queue forever.
#[must_use]
pub(super) fn is_systemic_start_error(err: &AppError) -> bool {
    match err {
        AppError::Media(media) => media.is_systemic(),
        // Any non-media failure on the start path is about the bot or the
        // network, not about one track, so it is treated as systemic: the
        // track stays queued instead of being silently dropped.
        AppError::Http(_) | AppError::Database(_) | AppError::Fluxer(_) | AppError::Config(_) => {
            true
        }
        // A bare internal error carries no typed classification: treat it as
        // track-level so a genuinely broken track cannot wedge the queue
        // forever.
        AppError::Internal(_) => false,
    }
}

/// Runs the preparation for one track off the actor: picks the YouTube video
/// id to stream (for a Spotify track: the memo first, then a YouTube search
/// through the lazy match), then opens that video's media stream with yt-dlp.
///
/// This is the whole of the lazy Spotify matching: the search is spent only on
/// the track actually being prepared, and because the match and the download
/// run inside the prepare task, an abort (`!skip`/`!stop`/`!leave`) cancels an
/// in-flight search with the task just like it cancels a download.
pub(super) async fn prepare_track(
    track: &QueuedTrack,
    catalog: Option<&Catalog>,
    cache: &ResolveCache,
    ytdlp: &YtdlpResolver,
) -> PreparedOutcome {
    let video_id = match memoized_video_id(cache, track) {
        Some(video_id) => video_id,
        None => {
            let Some(catalog) = catalog else {
                return PreparedOutcome::Failed(StartFailure::SearchUnavailable(
                    "music is not configured on this bot".to_string(),
                ));
            };
            match match_decision(match_spotify_track(catalog, cache, track).await) {
                Ok(video_id) => video_id,
                Err(failure) => return PreparedOutcome::Failed(failure),
            }
        }
    };
    match tokio::time::timeout(MEDIA_OPEN_TIMEOUT, ytdlp.open_audio_stream(&video_id)).await {
        Ok(Ok(media)) => PreparedOutcome::Ready { video_id, media },
        Ok(Err(err)) => PreparedOutcome::Failed(StartFailure::Media(err)),
        Err(_) => PreparedOutcome::Failed(StartFailure::Media(exn::Exn::new(AppError::Media(
            MediaError::OpenTimeout,
        )))),
    }
}

/// Runs one `!play` lookup off the actor: resolves `query` through the catalog
/// (bounded by [`lookup_timeout`]: a URL gets the longer playlist budget) and
/// decodes the load result. Spotify tracks come back unmatched
/// ([`TrackSource::Spotify`]) and are searched lazily when they reach the front
/// of the queue (see [`prepare_track`]), so this never searches. Returns the
/// tracks to queue (with the requester already stamped), the playlist's name
/// when the result was one, and the reply notes, or the user-facing error
/// message.
///
/// Pure I/O with no actor state: the caller spawns it and applies the result
/// through [`GuildActor::handle_lookup_done`], so a slow lookup never blocks
/// the guild's actor loop.
///
/// [`TrackSource::Spotify`]: crate::voice::queue::TrackSource::Spotify
/// [`GuildActor::handle_lookup_done`]: super::actor::GuildActor::handle_lookup_done
pub(super) async fn resolve_query(
    catalog: &Catalog,
    query: &str,
    requester: Option<&str>,
) -> std::result::Result<LookupTracks, String> {
    let found = tokio::time::timeout(lookup_timeout(query), catalog.load(query))
        .await
        .map_err(|_| "The lookup timed out; please try again in a moment.".to_string())??;
    let playlist = found.playlist;
    let decoded = found.decoded;
    let skipped_live = decoded.skipped_live;
    let skipped_too_long = decoded.skipped_too_long;
    let tracks = decoded.entries;
    if tracks.is_empty() {
        return Err("No results found.".to_string());
    }
    // Stamp the requester on every queued track so the now-playing embed
    // credits whoever queued it (and `!prev` keeps the credit).
    let tracks: Vec<QueuedTrack> = tracks
        .into_iter()
        .map(|track| QueuedTrack {
            requester: requester.map(str::to_string),
            ..track
        })
        .collect();
    let notes = format!(
        "{}{}",
        skipped_live_note(skipped_live),
        skipped_too_long_note(skipped_too_long)
    );
    Ok(LookupTracks {
        tracks,
        notes,
        playlist,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voice::{
        queue::{GuildQueue, TrackSource as QueuedSource},
        ytdlp::{FailureKind, ResolveFailure, TempFileError},
    };

    /// A YouTube-sourced queued track.
    fn youtube_track(title: &str) -> QueuedTrack {
        QueuedTrack {
            source: QueuedSource::YouTube {
                video_id: title.to_string(),
            },
            title: title.to_string(),
            author: "author".to_string(),
            duration_ms: 60_000,
            requester: None,
        }
    }

    /// A Spotify-sourced queued track awaiting its lazy match.
    fn spotify_track(track_id: &str, title: &str) -> QueuedTrack {
        QueuedTrack {
            source: QueuedSource::Spotify {
                track_id: track_id.to_string(),
                isrc: Some(format!("ISRC-{track_id}")),
            },
            title: title.to_string(),
            author: "Artist".to_string(),
            duration_ms: 180_000,
            requester: Some("Thomas".to_string()),
        }
    }

    #[test]
    fn url_queries_get_the_longer_lookup_timeout() {
        // A URL may be a playlist, which resolves much slower than a search:
        // URLs take the 60 s budget, plain-text searches keep 10 s.
        assert_eq!(
            lookup_timeout("https://www.youtube.com/playlist?list=abc"),
            URL_LOOKUP_TIMEOUT
        );
        assert_eq!(
            lookup_timeout("http://example.com/a.mp3"),
            URL_LOOKUP_TIMEOUT
        );
        assert_eq!(
            lookup_timeout("  https://example.com/x  "),
            URL_LOOKUP_TIMEOUT
        );
        assert_eq!(lookup_timeout("never gonna give you up"), LOOKUP_TIMEOUT);
        assert_eq!(lookup_timeout("ytsearch:daft punk"), LOOKUP_TIMEOUT);
        // A `spotify:` URI is not an http(s) URL but is still a link that can
        // be a playlist, so it must take the long budget too.
        assert_eq!(
            lookup_timeout("spotify:playlist:37i9dQZF1DXcBWIGoYBM5M"),
            URL_LOOKUP_TIMEOUT
        );
        assert_eq!(
            lookup_timeout("spotify:track:4uLU6hMCjMI75M1A2tKUQC"),
            URL_LOOKUP_TIMEOUT
        );
        // The reply budget must cover a pending join plus the URL lookup, so a
        // playlist lookup cannot time out the handler at the same moment the
        // lookup itself gives up.
        assert!(PLAY_REPLY_TIMEOUT > JOIN_TIMEOUT + URL_LOOKUP_TIMEOUT);
    }

    #[test]
    fn systemic_start_errors_keep_the_track_queued() {
        // A missing/broken yt-dlp, a timeout, an HTTP failure, a failed or
        // truncated download, and a temp-file failure say
        // nothing about the track itself.
        let systemic = [
            MediaError::YtdlpNotStarted,
            MediaError::YtdlpTimeout { seconds: 20 },
            MediaError::OpenTimeout,
            MediaError::HttpStatus {
                status: 403,
                attempts: 4,
            },
            MediaError::DownloadFailed,
            MediaError::DownloadTruncated,
            MediaError::TempFile(TempFileError::Create),
            MediaError::TempFile(TempFileError::Write),
            MediaError::TempFile(TempFileError::Flush),
            MediaError::TempFile(TempFileError::Directory),
            MediaError::Network("connection reset".to_string()),
        ];
        for media in systemic {
            let err = AppError::Media(media.clone());
            assert!(is_systemic_start_error(&err), "{media} must be systemic");
            assert_eq!(media.kind(), FailureKind::Systemic, "{media}");
        }
        // A non-media failure on the start path (a gateway or HTTP error) is
        // also systemic: it says nothing about the track.
        assert!(is_systemic_start_error(&AppError::Config(
            "bad config".to_string()
        )));
    }

    #[test]
    fn track_level_start_errors_drop_the_track() {
        // A track the source refuses (a non-zero yt-dlp exit, a bad video id)
        // or one whose output is not a usable stream URL is about the track:
        // the next track may still play fine.
        let track_level = [
            MediaError::YtdlpExit { code: Some(1) },
            MediaError::YtdlpExit { code: None },
            MediaError::UrlInvalid {
                identifier: "x".to_string(),
            },
            MediaError::ResolveFailed(ResolveFailure::Empty),
            MediaError::ResolveFailed(ResolveFailure::Unparseable),
            MediaError::ResolveFailed(ResolveFailure::Rejected),
        ];
        for media in track_level {
            let err = AppError::Media(media.clone());
            assert!(
                !is_systemic_start_error(&err),
                "{media} must be track-level"
            );
            assert_eq!(media.kind(), FailureKind::Track, "{media}");
        }
        // A bare internal error carries no typed classification: treat it as
        // track-level so a genuinely broken track cannot wedge the queue.
        assert!(!is_systemic_start_error(&AppError::internal(
            "something completely unexpected"
        )));
    }

    #[test]
    fn media_error_messages_name_the_failure_without_the_stream_url() {
        // The user-facing text stays descriptive (the old string markers were
        // the reason a broken yt-dlp drained the queue, but the text itself
        // is still what users read).
        assert_eq!(
            MediaError::HttpStatus {
                status: 403,
                attempts: 4
            }
            .to_string(),
            "The media stream was unavailable (HTTP 403) after 4 attempt(s)"
        );
        assert_eq!(
            MediaError::YtdlpNotStarted.to_string(),
            "yt-dlp could not be started; check that the binary exists and is executable."
        );
        assert_eq!(
            MediaError::YtdlpExit { code: Some(2) }.to_string(),
            "yt-dlp failed to resolve the track (exit code 2)"
        );
        assert_eq!(
            MediaError::YtdlpTimeout { seconds: 20 }.to_string(),
            "yt-dlp timed out after 20 seconds resolving the track"
        );
        assert_eq!(
            MediaError::DownloadFailed.to_string(),
            "The media download failed before the track was complete."
        );
        assert_eq!(
            MediaError::DownloadTruncated.to_string(),
            "The media download was truncated before the track was complete."
        );
        assert_eq!(
            MediaError::TempFile(TempFileError::Create).to_string(),
            "Failed to create the media temp file."
        );
    }

    #[test]
    fn a_thousand_spotify_entries_queue_without_any_search() {
        // A 1000-entry Spotify playlist decodes to 1000 unmatched entries and
        // queues all of them. There is no catalog in this test, so a
        // search at queue time would be impossible: the load path never
        // searches, the entries are matched lazily when they play.
        let count = 1_000;
        let entries = (0..count).map(|i| spotify_track(&format!("sp{i}"), &format!("Song {i}")));
        let mut queue = GuildQueue::new();
        let outcome = queue.push(entries);
        assert_eq!(outcome.accepted, count);
        assert_eq!(queue.pending().len(), count);
        assert!(
            queue
                .pending()
                .iter()
                .all(|track| track.video_id().is_none())
        );
    }

    #[test]
    fn only_the_front_entry_is_taken_for_matching() {
        let mut queue = GuildQueue::new();
        queue.push([
            spotify_track("sp1", "One"),
            spotify_track("sp2", "Two"),
            spotify_track("sp3", "Three"),
        ]);
        let next = queue.take_next().expect("the front entry");
        assert_eq!(
            next.source,
            QueuedSource::Spotify {
                track_id: "sp1".to_string(),
                isrc: Some("ISRC-sp1".to_string()),
            }
        );
        // The tracks behind it stay in the queue, untouched and unmatched: only
        // the entry that is being prepared is ever matched.
        assert_eq!(queue.pending().len(), 2);
        assert!(
            queue
                .pending()
                .iter()
                .all(|track| matches!(track.source, QueuedSource::Spotify { .. }))
        );
    }

    #[test]
    fn a_spotify_match_routes_no_match_and_server_failure_differently() {
        let matched = match_decision(SpotifyMatch::Matched("vid1".to_string()));
        assert_eq!(
            matched.expect("a matched track yields its video id"),
            "vid1"
        );
        // No YouTube match: about the track, so the actor drops it.
        let no_match = match_decision(SpotifyMatch::NoMatch).expect_err("no match fails");
        assert!(!no_match.is_systemic());
        assert_eq!(
            failure_disposition(&no_match, true),
            FailureDisposition::TryNext
        );
        // The search never ran: systemic, so the track stays queued.
        let unavailable = match_decision(SpotifyMatch::SearchUnavailable("down".to_string()))
            .expect_err("an unavailable search fails");
        assert!(unavailable.is_systemic());
        assert_eq!(
            failure_disposition(&unavailable, true),
            FailureDisposition::Requeue
        );
    }

    #[tokio::test]
    async fn prepare_track_downloads_a_youtube_track_without_searching() {
        // A YouTube track goes straight to the download: with no catalog
        // client it still produces a media failure (yt-dlp is missing in this
        // test), never a search failure.
        let cache = ResolveCache::new();
        let ytdlp = YtdlpResolver::new("/nonexistent/yt-dlp").expect("resolver");
        let outcome = prepare_track(&youtube_track("video123"), None, &cache, &ytdlp).await;
        assert!(
            matches!(outcome, PreparedOutcome::Failed(StartFailure::Media(_))),
            "a YouTube track must not search"
        );
    }

    #[tokio::test]
    async fn prepare_track_matches_a_memoised_spotify_track_without_a_catalog() {
        // A Spotify track already in the memo needs no search either: with no
        // catalog the prepare proceeds straight to the download.
        let cache = ResolveCache::new();
        cache.insert("sp1".to_string(), "cachedVid".to_string());
        let ytdlp = YtdlpResolver::new("/nonexistent/yt-dlp").expect("resolver");
        let outcome = prepare_track(&spotify_track("sp1", "One"), None, &cache, &ytdlp).await;
        assert!(
            matches!(outcome, PreparedOutcome::Failed(StartFailure::Media(_))),
            "a memoised match must not search"
        );
    }

    #[tokio::test]
    async fn prepare_track_reports_an_unavailable_search_for_an_unmatched_track() {
        // A Spotify track that needs a search and has no catalog is a
        // systemic failure (the search could not run), not a no-match.
        let cache = ResolveCache::new();
        let ytdlp = YtdlpResolver::new("/nonexistent/yt-dlp").expect("resolver");
        let outcome = prepare_track(&spotify_track("sp9", "One"), None, &cache, &ytdlp).await;
        assert!(
            matches!(
                outcome,
                PreparedOutcome::Failed(StartFailure::SearchUnavailable(_))
            ),
            "an unmatched track with no search server must stay queued"
        );
    }
}
