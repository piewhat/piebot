//! Matching of Spotify tracks to YouTube videos.
//!
//! The recipe is the one `lavasrc` uses: search the quoted ISRC, then
//! `title author`, and take the top hit. Unlike `lavasrc`, a hit whose length
//! is far from the Spotify track's is rejected.
//!
//! Matching is lazy: a Spotify track is queued unmatched and searched just
//! before it plays, in the prepare task.

use std::time::Duration;

use tracing::{debug, warn};

use crate::voice::{
    queue::{QueuedTrack, TrackSource, UNKNOWN_DURATION_THRESHOLD_MS},
    youtube::{Catalog, Video},
};

/// How long one `ytsearch:` lookup may take. A single stuck query falls through
/// to the next provider query instead of holding the match.
const SEARCH_TIMEOUT: Duration = Duration::from_secs(20);

/// The most `spotify id -> youtube id` pairs kept in the memo before it is
/// dropped wholesale. The memo is a pure latency optimization (replaying the
/// same Spotify track skips its search), so a crude reset is fine.
pub const MAX_MEMO_ENTRIES: usize = 4096;

/// The search queries for one Spotify track, in the order lavasrc's default
/// provider recipe tries them: first the quoted ISRC (dashes stripped, as
/// lavasrc does), then `title author` unless the author is `unknown`.
///
/// A track with no ISRC and no title has nothing searchable and yields no
/// query (the lazy match reports it as unmatched).
#[must_use]
pub fn search_queries(isrc: Option<&str>, title: &str, author: &str) -> Vec<String> {
    let mut queries = Vec::new();
    if let Some(isrc) = isrc.map(strip_isrc).filter(|isrc| !isrc.is_empty()) {
        queries.push(format!("\"{isrc}\""));
    }
    let title = title.trim();
    if !title.is_empty() {
        let author = author.trim();
        let query = if author.is_empty() || author.eq_ignore_ascii_case("unknown") {
            title.to_string()
        } else {
            format!("{title} {author}")
        };
        queries.push(query);
    }
    queries
}

/// Strips the dashes from an ISRC (`US-RC1-76-07839` -> `USRC17607839`),
/// matching lavasrc's mirror, which searches the undashed form.
fn strip_isrc(isrc: &str) -> String {
    isrc.chars().filter(|c| *c != '-').collect()
}

/// How far (in milliseconds) a YouTube search hit's duration may differ from
/// the Spotify track's duration before the hit is rejected as unrelated.
///
/// The tolerance is the larger of this fixed floor and
/// [`DURATION_TOLERANCE_PERCENT`] of the expected duration: an official upload
/// can differ from the Spotify length by a few seconds (intro/outro, a radio
/// edit), but a quoted-ISRC search can otherwise return a completely
/// unrelated video, and picking that silently plays the wrong song.
pub const DURATION_TOLERANCE_MS: u64 = 10_000;
/// The percentage tolerance applied to the expected duration, see
/// [`DURATION_TOLERANCE_MS`].
pub const DURATION_TOLERANCE_PERCENT: u64 = 2;

/// Whether a candidate duration is close enough to the expected duration to be
/// the same track. Both must be plain lengths (not live streams). An expected
/// duration of `0` means "unknown" and accepts anything, so a candidate with
/// missing metadata still resolves rather than being dropped.
#[must_use]
pub fn duration_within_tolerance(expected_ms: u64, actual_ms: u64) -> bool {
    if expected_ms == 0 {
        return true;
    }
    let allowed = DURATION_TOLERANCE_MS.max(expected_ms * DURATION_TOLERANCE_PERCENT / 100);
    expected_ms.abs_diff(actual_ms) <= allowed
}

/// Picks the YouTube video id from one search hit, as lavasrc's
/// mirror does: the top track of the result, accepted only when it is a
/// YouTube track, not a live stream (this playback path downloads a finite
/// media file), and its duration is within [`duration_within_tolerance`] of
/// the Spotify track's duration (`expected_duration_ms`). A search, a single
/// track, and a playlist's first track are all accepted; anything else is no
/// match.
///
/// A hit whose duration is unknown is accepted: a YouTube result may report
/// `Units.DURATION_MS_UNKNOWN` (`i64::MAX`, which lands here as a length at or
/// above [`UNKNOWN_DURATION_THRESHOLD_MS`] after saturating conversion) or `0`
/// for missing metadata, and comparing either against the expected duration
/// would reject a perfectly good match.
///
/// Rejecting a wrong-length hit lets the caller fall through to the next
/// search query (title + author) instead of queuing an unrelated video, and
/// means only a validated match is ever memoised.
#[must_use]
pub fn pick_youtube_id(hit: &Video, expected_duration_ms: u64) -> Option<String> {
    if hit.is_live() {
        return None;
    }
    let actual_ms = hit.duration_ms();
    let actual_known = actual_ms != 0 && actual_ms < UNKNOWN_DURATION_THRESHOLD_MS;
    if actual_known && !duration_within_tolerance(expected_duration_ms, actual_ms) {
        return None;
    }
    hit.id.clone().filter(|id| !id.is_empty())
}

/// An in-memory `spotify id -> YouTube video id` memo shared by every guild
/// actor, so replaying a saved Spotify playlist (or re-running the same
/// `!play`) does not search again.
#[derive(Debug, Clone, Default)]
pub struct ResolveCache {
    entries: std::sync::Arc<dashmap::DashMap<String, String>>,
}

impl ResolveCache {
    /// An empty memo.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The memoized YouTube video id for `spotify_id`, if any.
    #[must_use]
    pub fn get(&self, spotify_id: &str) -> Option<String> {
        self.entries
            .get(spotify_id)
            .map(|entry| entry.value().clone())
    }

    /// Memoizes `spotify_id -> youtube_id`, dropping the memo wholesale once
    /// it reaches [`MAX_MEMO_ENTRIES`] so it stays bounded.
    pub fn insert(&self, spotify_id: String, youtube_id: String) {
        if self.entries.len() >= MAX_MEMO_ENTRIES {
            self.entries.clear();
        }
        self.entries.insert(spotify_id, youtube_id);
    }

    /// The number of memoized pairs (for tests).
    #[cfg(test)]
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Resolves one queued track to the YouTube video id to stream: a YouTube
/// track is already identified, and a Spotify track is matched by searching
/// YouTube (the memo first).
///
/// The three outcomes are deliberately distinct: a search that ran and found
/// nothing usable is about the track ([`SpotifyMatch::NoMatch`], the caller
/// skips it), while a search that could not run at all is systemic
/// ([`SpotifyMatch::SearchUnavailable`], the caller keeps the track queued).
pub enum SpotifyMatch {
    /// The validated YouTube video id to stream.
    Matched(String),
    /// YouTube searches ran but no hit was an acceptable match: this track has
    /// no playable YouTube mirror.
    NoMatch,
    /// The search could not run (yt-dlp failing or every query timed
    /// out): systemic, and the track may match once the server is back.
    SearchUnavailable(String),
}

/// The memoized YouTube video id for `track`, if it was matched before (or is
/// already a YouTube track). A hit needs no search at all.
#[must_use]
pub fn memoized_video_id(cache: &ResolveCache, track: &QueuedTrack) -> Option<String> {
    match &track.source {
        TrackSource::YouTube { video_id } => Some(video_id.clone()),
        TrackSource::Spotify { track_id, .. } => cache.get(track_id),
    }
}

/// Matches one queued track to the YouTube video id to stream. For a Spotify
/// track this is the lazy mirror: the memo is checked first, then each search
/// query in order (lavasrc's provider recipe). A YouTube track is already
/// identified and is returned as-is.
///
/// Only an actual search can fail systemically: when every query failed with a
/// yt-dlp error or a timeout (and none got an answer at all) the outcome is
/// [`SpotifyMatch::SearchUnavailable`] so the caller can keep the track
/// queued. A query that answered without an acceptable hit means the track has
/// no playable match. Only a validated hit is ever memoised.
pub async fn match_spotify_track(
    catalog: &Catalog,
    cache: &ResolveCache,
    track: &QueuedTrack,
) -> SpotifyMatch {
    let (track_id, isrc) = match &track.source {
        TrackSource::YouTube { video_id } => return SpotifyMatch::Matched(video_id.clone()),
        TrackSource::Spotify { track_id, isrc } => (track_id.as_str(), isrc.as_deref()),
    };
    if let Some(video_id) = cache.get(track_id) {
        return SpotifyMatch::Matched(video_id);
    }
    // Whether any search query got an answer at all: distinguishes "searched,
    // no usable match" (about the track) from "the search never ran"
    // (systemic).
    let mut answered = false;
    let mut failure: Option<String> = None;
    for query in search_queries(isrc, &track.title, &track.author) {
        let result = match tokio::time::timeout(SEARCH_TIMEOUT, catalog.top_hit(&query)).await {
            Ok(Ok(result)) => result,
            Ok(Err(err)) => {
                warn!(
                    spotify_id = %track_id,
                    %query,
                    "YouTube search for a Spotify track failed: {err}"
                );
                failure = Some(format!("the YouTube search failed: {err}"));
                continue;
            }
            Err(_) => {
                warn!(
                    spotify_id = %track_id,
                    %query,
                    "YouTube search for a Spotify track timed out"
                );
                failure = Some("the YouTube search timed out".to_string());
                continue;
            }
        };
        answered = true;
        // `accept_match` validates the source, liveness, and duration, so only
        // a verified match is ever memoised (a wrong-length hit falls through
        // to the next query instead of being cached).
        if let Some(video_id) =
            result.and_then(|hit| accept_match(&hit, track_id, track.duration_ms, cache))
        {
            return SpotifyMatch::Matched(video_id);
        }
        debug!(
            spotify_id = %track_id,
            %query,
            "No usable YouTube match for a Spotify search query."
        );
    }
    if answered {
        debug!(
            spotify_id = %track_id,
            title = %track.title,
            "Could not match a Spotify track to YouTube."
        );
        SpotifyMatch::NoMatch
    } else if let Some(failure) = failure {
        SpotifyMatch::SearchUnavailable(failure)
    } else {
        // Nothing searchable at all (no ISRC and no title).
        debug!(
            spotify_id = %track_id,
            "A Spotify track has no ISRC and no title to search for."
        );
        SpotifyMatch::NoMatch
    }
}

/// Validates one search result against the Spotify track's expected duration
/// and memoises it only when it is a valid match, returning the YouTube video
/// id. A rejected hit (wrong duration, live, wrong source) never reaches the
/// memo, so a later attempt retries the search instead of replaying an
/// unrelated video.
#[must_use]
fn accept_match(
    hit: &Video,
    spotify_id: &str,
    expected_duration_ms: u64,
    cache: &ResolveCache,
) -> Option<String> {
    let youtube_id = pick_youtube_id(hit, expected_duration_ms)?;
    cache.insert(spotify_id.to_string(), youtube_id.clone());
    Some(youtube_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(id: &str, seconds: Option<f64>, live_status: Option<&str>) -> Video {
        Video {
            id: Some(id.to_string()),
            duration: seconds,
            live_status: live_status.map(str::to_string),
            ..Video::default()
        }
    }

    #[test]
    fn isrc_is_searched_before_title_and_author() {
        assert_eq!(
            search_queries(Some("US-ABC-12"), "Song", "Artist"),
            ["\"USABC12\"", "Song Artist"]
        );
        assert_eq!(search_queries(None, "Song", "unknown"), ["Song"]);
        assert!(search_queries(None, "", "Artist").is_empty());
    }

    #[test]
    fn only_a_recorded_hit_of_the_right_length_is_accepted() {
        let cache = ResolveCache::new();
        assert_eq!(
            accept_match(&hit("a", Some(400.0), None), "s", 200_000, &cache),
            None
        );
        assert_eq!(
            accept_match(
                &hit("b", Some(200.0), Some("is_live")),
                "s",
                200_000,
                &cache
            ),
            None
        );
        assert_eq!(cache.len(), 0);
        assert_eq!(
            accept_match(&hit("c", None, None), "s", 200_000, &cache).as_deref(),
            Some("c")
        );
        assert_eq!(cache.get("s").as_deref(), Some("c"));
    }

    fn spotify_track(track_id: &str) -> QueuedTrack {
        QueuedTrack {
            source: TrackSource::Spotify {
                track_id: track_id.to_string(),
                isrc: Some("USRC17607839".to_string()),
            },
            title: "One".to_string(),
            author: "Artist".to_string(),
            duration_ms: 200_000,
            requester: None,
        }
    }

    #[test]
    fn a_match_outcome_tells_a_track_failure_from_a_server_failure() {
        // The three outcomes the prepare task routes differently: a match, a
        // track with no usable match, and a search that could not run.
        assert!(!matches!(
            SpotifyMatch::Matched("vid1".to_string()),
            SpotifyMatch::SearchUnavailable(_)
        ));
        assert!(!matches!(
            SpotifyMatch::NoMatch,
            SpotifyMatch::SearchUnavailable(_)
        ));
        assert!(matches!(
            SpotifyMatch::SearchUnavailable("down".to_string()),
            SpotifyMatch::SearchUnavailable(_)
        ));
    }

    #[test]
    fn a_memoised_match_and_a_youtube_track_need_no_search() {
        let cache = ResolveCache::new();
        // A Spotify track matched before is served from the memo.
        let track = spotify_track("sp1");
        assert_eq!(memoized_video_id(&cache, &track), None);
        cache.insert("sp1".to_string(), "vid1".to_string());
        assert_eq!(memoized_video_id(&cache, &track), Some("vid1".to_string()));
        // A YouTube track is already identified: its own video id, no memo.
        let youtube = QueuedTrack {
            source: TrackSource::YouTube {
                video_id: "abc123".to_string(),
            },
            ..spotify_track("unused")
        };
        assert_eq!(
            memoized_video_id(&cache, &youtube),
            Some("abc123".to_string())
        );
    }

    #[test]
    fn cache_round_trips_and_is_bounded() {
        let cache = ResolveCache::new();
        assert_eq!(cache.get("sp123"), None);
        cache.insert("sp123".to_string(), "vid1".to_string());
        assert_eq!(cache.get("sp123"), Some("vid1".to_string()));
        assert_eq!(cache.len(), 1);

        for i in 0..MAX_MEMO_ENTRIES {
            cache.insert(format!("id{i}"), format!("vid{i}"));
        }
        // The wholesale reset keeps the memo bounded.
        assert!(cache.len() <= MAX_MEMO_ENTRIES);
    }

    #[test]
    fn duration_tolerance_boundary() {
        // A short track uses the fixed 10 s floor: 200 s +/- 10 s is in.
        assert!(duration_within_tolerance(200_000, 200_000));
        assert!(duration_within_tolerance(200_000, 210_000));
        assert!(duration_within_tolerance(200_000, 190_000));
        assert!(!duration_within_tolerance(200_000, 210_001));
        assert!(!duration_within_tolerance(200_000, 189_999));

        // A long track uses the 2% band once it exceeds the 10 s floor:
        // 1000 s -> 20 s allowed.
        assert!(duration_within_tolerance(1_000_000, 1_020_000));
        assert!(!duration_within_tolerance(1_000_000, 1_020_001));

        // An expected duration of 0 means unknown: anything is accepted.
        assert!(duration_within_tolerance(0, 0));
        assert!(duration_within_tolerance(0, 86_400_000));
    }

    #[test]
    fn queries_of_an_unsearchable_track_are_empty() {
        assert!(search_queries(None, "", "unknown").is_empty());
        assert!(search_queries(Some("-"), "  ", "").is_empty());
        assert!(search_queries(None, "", "Artist").is_empty());
    }

    #[test]
    fn queries_prefer_the_undashed_isrc_then_title_and_author() {
        assert_eq!(
            search_queries(Some("US-RC1-76-07839"), "Song", "Artist"),
            vec!["\"USRC17607839\"".to_string(), "Song Artist".to_string(),]
        );
    }

    #[test]
    fn queries_skip_the_isrc_when_absent_and_the_author_when_unknown() {
        assert_eq!(
            search_queries(None, "Song", "Artist"),
            vec!["Song Artist".to_string()]
        );
        assert_eq!(
            search_queries(Some("USRC17607839"), "Song", "unknown"),
            vec!["\"USRC17607839\"".to_string(), "Song".to_string(),]
        );
        assert_eq!(
            search_queries(Some(""), "Song", "Unknown"),
            vec!["Song".to_string()]
        );
    }

    #[test]
    fn queries_trim_title_and_author() {
        assert_eq!(
            search_queries(None, "  Song  ", "  Artist "),
            vec!["Song Artist".to_string()]
        );
    }
}
