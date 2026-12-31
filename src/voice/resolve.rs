//! Resolution of Lavalink tracks that need mirroring to YouTube.
//!
//! `lavasrc`'s Spotify source reports its tracks with the `spotify` source
//! name: its mirror step (searching the configured providers, by default
//! `ytsearch:"%ISRC%"` then `ytsearch:%QUERY%`) only runs in Lavaplayer's
//! `AudioTrack.process()`, which Piebot never invokes because it does not use
//! Lavalink's player. So a Spotify single or playlist comes back from
//! `loadtracks` as Spotify tracks, and Piebot performs the mirror itself:
//! each [`SpotifyCandidate`] is searched on YouTube with lavasrc's own provider
//! recipe and the top result's video id is attached to the queued track.
//!
//! The lookups are I/O, so they live here (not in the pure decoder in
//! [`crate::voice::queue`]) and run bounded-parallel: a 100-track playlist is
//! resolved with at most [`RESOLVE_CONCURRENCY`] searches in flight, under one
//! overall [`RESOLVE_TIMEOUT`] budget. When the budget runs out, the tracks
//! that did resolve are kept and the rest are reported as unresolved rather
//! than failing the whole `!play`.

use std::{collections::HashMap, time::Duration};

use futures_util::{StreamExt, stream};
use lavalink_rs::model::track::{Track, TrackLoadData};
use tracing::{debug, warn};

use crate::voice::{
    lavalink::LavalinkClient,
    queue::{SpotifyCandidate, UNKNOWN_DURATION_THRESHOLD_MS, is_supported_source},
};

/// How many YouTube searches run at once while resolving one load result.
/// Bounded so a 100-track playlist does not open 100 requests at the node.
pub const RESOLVE_CONCURRENCY: usize = 8;

/// How long one `ytsearch:` lookup may take. Matches the `!play` lookup
/// timeout: a single stuck query falls through to the next provider query
/// instead of holding the whole resolution.
const SEARCH_TIMEOUT: Duration = Duration::from_secs(10);

/// The overall budget for resolving every candidate of one load result. A
/// 100-track playlist at ~100 ms per search and [`RESOLVE_CONCURRENCY`] in
/// flight needs ~1-3 s, so this is a generous safety net. It is chosen so the
/// worst-case `!play` still answers before the play reply wait
/// (`PLAY_REPLY_TIMEOUT`, 60 s): a pending join (10 s) + the initial Lavalink
/// lookup (10 s) + this budget (30 s) = 50 s < 60 s. When it expires, what
/// resolved so far is queued and the rest counts as unresolved.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(30);

/// The most `spotify id -> youtube id` pairs kept in the memo before it is
/// dropped wholesale. The memo is a pure latency optimization (replaying a
/// saved Spotify playlist skips the searches), so a crude reset is fine.
pub const MAX_MEMO_ENTRIES: usize = 4096;

/// The search queries for one Spotify track, in the order lavasrc's default
/// provider recipe tries them: first the quoted ISRC (dashes stripped, as
/// lavasrc does), then `title author` unless the author is `unknown`.
///
/// A track with no ISRC and no title has nothing searchable and yields no
/// query (the caller reports it as unresolved).
#[must_use]
pub fn search_queries(isrc: Option<&str>, title: &str, author: &str) -> Vec<String> {
    let mut queries = Vec::new();
    if let Some(isrc) = isrc.map(strip_isrc).filter(|isrc| !isrc.is_empty()) {
        queries.push(format!("ytsearch:\"{isrc}\""));
    }
    let title = title.trim();
    if !title.is_empty() {
        let author = author.trim();
        let query = if author.is_empty() || author.eq_ignore_ascii_case("unknown") {
            title.to_string()
        } else {
            format!("{title} {author}")
        };
        queries.push(format!("ytsearch:{query}"));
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

/// Picks the YouTube video id from one `loadtracks` result, as lavasrc's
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
pub fn pick_youtube_id(result: &Track, expected_duration_ms: u64) -> Option<String> {
    let track = match result.data.as_ref()? {
        TrackLoadData::Track(track) => track,
        TrackLoadData::Search(tracks) => tracks.first()?,
        TrackLoadData::Playlist(playlist) => playlist.tracks.first()?,
        TrackLoadData::Error(_) => return None,
    };
    if !is_supported_source(&track.info.source_name) || track.info.is_stream {
        return None;
    }
    let actual_ms = track.info.length;
    let actual_known = actual_ms != 0 && actual_ms < UNKNOWN_DURATION_THRESHOLD_MS;
    if actual_known && !duration_within_tolerance(expected_duration_ms, actual_ms) {
        return None;
    }
    if track.info.identifier.is_empty() {
        None
    } else {
        Some(track.info.identifier.clone())
    }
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

/// Resolves each distinct Spotify track to a YouTube video id, bounded-parallel
/// and under one overall [`RESOLVE_TIMEOUT`] budget.
///
/// The result maps the Spotify track id to its YouTube video id; tracks that
/// did not resolve (no search hit, or the budget expired) are absent from the
/// map, and the caller reports them as unresolved. Returning a map rather than
/// tracks lets the caller rebuild the load result in its original order and
/// deduplicates repeated tracks (a playlist listing the same song twice only
/// searches once).
pub async fn resolve_spotify_ids(
    lavalink: &LavalinkClient,
    candidates: &[SpotifyCandidate],
    cache: &ResolveCache,
) -> HashMap<String, String> {
    // Distinct ids only, in first-seen order; memo hits never search.
    let mut unique: Vec<&SpotifyCandidate> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut resolved: HashMap<String, String> = HashMap::new();
    for candidate in candidates {
        if !seen.insert(candidate.identifier.as_str()) {
            continue;
        }
        if let Some(youtube_id) = cache.get(&candidate.identifier) {
            resolved.insert(candidate.identifier.clone(), youtube_id);
            continue;
        }
        unique.push(candidate);
    }
    if unique.is_empty() {
        return resolved;
    }

    let deadline = tokio::time::Instant::now() + RESOLVE_TIMEOUT;
    let mut stream = stream::iter(unique.into_iter().cloned())
        .map(|candidate| async move {
            let youtube_id = resolve_one(lavalink, &candidate, cache).await;
            (candidate.identifier, youtube_id)
        })
        .buffer_unordered(RESOLVE_CONCURRENCY);

    loop {
        match tokio::time::timeout_at(deadline, stream.next()).await {
            Ok(Some((spotify_id, Some(youtube_id)))) => {
                resolved.insert(spotify_id, youtube_id);
            }
            Ok(Some((spotify_id, None))) => {
                debug!(%spotify_id, "A Spotify track did not resolve to a YouTube track.");
            }
            Ok(None) => break,
            Err(_) => {
                warn!("Spotify resolution ran out of its budget; queueing what resolved.");
                break;
            }
        }
    }
    resolved
}

/// Validates one search result against `candidate` and memoises it only when it
/// is a valid match, returning the YouTube video id. A rejected hit (wrong
/// duration, live, wrong source) never reaches the memo, so a later `!play`
/// retries the search instead of replaying an unrelated video.
#[must_use]
fn accept_match(
    result: &Track,
    candidate: &SpotifyCandidate,
    cache: &ResolveCache,
) -> Option<String> {
    let youtube_id = pick_youtube_id(result, candidate.duration_ms)?;
    cache.insert(candidate.identifier.clone(), youtube_id.clone());
    Some(youtube_id)
}

/// Resolves one candidate: the memo first, then each search query in order.
/// Returns `None` when no query produced an acceptable YouTube track.
async fn resolve_one(
    lavalink: &LavalinkClient,
    candidate: &SpotifyCandidate,
    cache: &ResolveCache,
) -> Option<String> {
    for query in search_queries(
        candidate.isrc.as_deref(),
        &candidate.title,
        &candidate.author,
    ) {
        let result = match tokio::time::timeout(SEARCH_TIMEOUT, lavalink.load_tracks(&query)).await
        {
            Ok(Ok(result)) => result,
            Ok(Err(err)) => {
                warn!(
                    spotify_id = %candidate.identifier,
                    %query,
                    "YouTube search for a Spotify track failed: {err}"
                );
                continue;
            }
            Err(_) => {
                warn!(
                    spotify_id = %candidate.identifier,
                    %query,
                    "YouTube search for a Spotify track timed out"
                );
                continue;
            }
        };
        // `accept_match` validates the source, liveness, and duration, so only
        // a verified match is ever memoised (a wrong-length hit falls through
        // to the next query instead of being cached).
        if let Some(youtube_id) = accept_match(&result, candidate, cache) {
            return Some(youtube_id);
        }
        debug!(
            spotify_id = %candidate.identifier,
            %query,
            "No usable YouTube match for a Spotify search query."
        );
    }
    debug!(
        spotify_id = %candidate.identifier,
        title = %candidate.title,
        "Could not resolve a Spotify track to YouTube."
    );
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(value: serde_json::Value) -> Track {
        serde_json::from_value(value).expect("valid Lavalink track response")
    }

    fn track_json(
        source: &str,
        identifier: &str,
        title: &str,
        is_stream: bool,
    ) -> serde_json::Value {
        track_json_with_length(source, identifier, title, is_stream, 200_000)
    }

    fn track_json_with_length(
        source: &str,
        identifier: &str,
        title: &str,
        is_stream: bool,
        length: u64,
    ) -> serde_json::Value {
        serde_json::json!({
            "encoded": format!("encoded-{identifier}"),
            "info": {
                "identifier": identifier,
                "isSeekable": true,
                "author": "Artist",
                "length": length,
                "isStream": is_stream,
                "position": 0,
                "title": title,
                "uri": format!("https://example.invalid/{identifier}"),
                "artworkUrl": null,
                "isrc": null,
                "sourceName": source
            },
            "pluginInfo": {},
            "userData": null
        })
    }

    fn search_result(tracks: Vec<serde_json::Value>) -> serde_json::Value {
        serde_json::json!({ "loadType": "search", "data": tracks })
    }

    #[test]
    fn queries_prefer_the_undashed_isrc_then_title_and_author() {
        assert_eq!(
            search_queries(Some("US-RC1-76-07839"), "Song", "Artist"),
            vec![
                "ytsearch:\"USRC17607839\"".to_string(),
                "ytsearch:Song Artist".to_string(),
            ]
        );
    }

    #[test]
    fn queries_skip_the_isrc_when_absent_and_the_author_when_unknown() {
        assert_eq!(
            search_queries(None, "Song", "Artist"),
            vec!["ytsearch:Song Artist".to_string()]
        );
        assert_eq!(
            search_queries(Some("USRC17607839"), "Song", "unknown"),
            vec![
                "ytsearch:\"USRC17607839\"".to_string(),
                "ytsearch:Song".to_string(),
            ]
        );
        assert_eq!(
            search_queries(Some(""), "Song", "Unknown"),
            vec!["ytsearch:Song".to_string()]
        );
    }

    #[test]
    fn queries_of_an_unsearchable_track_are_empty() {
        assert!(search_queries(None, "", "unknown").is_empty());
        assert!(search_queries(Some("-"), "  ", "").is_empty());
        assert!(search_queries(None, "", "Artist").is_empty());
    }

    #[test]
    fn queries_trim_title_and_author() {
        assert_eq!(
            search_queries(None, "  Song  ", "  Artist "),
            vec!["ytsearch:Song Artist".to_string()]
        );
    }

    #[test]
    fn pick_takes_the_top_youtube_search_hit() {
        let track = result(search_result(vec![
            track_json("youtube", "vid1", "One", false),
            track_json("youtube", "vid2", "Two", false),
        ]));
        assert_eq!(pick_youtube_id(&track, 200_000), Some("vid1".to_string()));
    }

    #[test]
    fn pick_rejects_live_unknown_source_empty_and_errors() {
        let live = result(search_result(vec![track_json(
            "youtube", "live1", "LIVE", true,
        )]));
        assert_eq!(pick_youtube_id(&live, 200_000), None);
        let other = result(search_result(vec![track_json(
            "soundcloud",
            "sc1",
            "Song",
            false,
        )]));
        assert_eq!(pick_youtube_id(&other, 200_000), None);
        let no_hits = result(search_result(vec![]));
        assert_eq!(pick_youtube_id(&no_hits, 200_000), None);
        let error = result(serde_json::json!({
            "loadType": "error",
            "data": { "message": "boom", "severity": "fault", "cause": "test" }
        }));
        assert_eq!(pick_youtube_id(&error, 200_000), None);
        let empty = result(serde_json::json!({ "loadType": "empty", "data": null }));
        assert_eq!(pick_youtube_id(&empty, 200_000), None);
    }

    #[test]
    fn pick_accepts_a_single_track_result() {
        let track = result(serde_json::json!({
            "loadType": "track",
            "data": track_json("youtube", "vid1", "One", false)
        }));
        assert_eq!(pick_youtube_id(&track, 200_000), Some("vid1".to_string()));
    }

    #[test]
    fn pick_uses_the_first_track_of_a_playlist_result() {
        let track = result(serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Mix", "selectedTrack": 0 },
                "tracks": [track_json("youtube", "vid1", "One", false)],
                "pluginInfo": {}
            }
        }));
        assert_eq!(pick_youtube_id(&track, 200_000), Some("vid1".to_string()));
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
    fn pick_rejects_a_search_hit_with_the_wrong_duration() {
        // Expected 3:20 (200 s); a 4:00 hit is 40 s off and rejected.
        let wrong = result(search_result(vec![track_json_with_length(
            "youtube", "vid1", "One", false, 240_000,
        )]));
        assert_eq!(pick_youtube_id(&wrong, 200_000), None);

        // A hit inside the tolerance is accepted.
        let close = result(search_result(vec![track_json_with_length(
            "youtube", "vid2", "One", false, 205_000,
        )]));
        assert_eq!(pick_youtube_id(&close, 200_000), Some("vid2".to_string()));
    }

    #[test]
    fn pick_accepts_a_search_hit_with_an_unknown_duration() {
        // YouTube can report the DURATION_MS_UNKNOWN sentinel (i64::MAX) for a
        // hit; a valid match must not be rejected for it.
        let sentinel = result(search_result(vec![track_json_with_length(
            "youtube",
            "vid1",
            "One",
            false,
            u64::MAX,
        )]));
        assert_eq!(
            pick_youtube_id(&sentinel, 200_000),
            Some("vid1".to_string())
        );

        // A length at the sentinel threshold is also treated as unknown.
        let threshold = result(search_result(vec![track_json_with_length(
            "youtube",
            "vid2",
            "One",
            false,
            UNKNOWN_DURATION_THRESHOLD_MS,
        )]));
        assert_eq!(
            pick_youtube_id(&threshold, 200_000),
            Some("vid2".to_string())
        );

        // A zero length means missing metadata and is accepted too.
        let zero = result(search_result(vec![track_json_with_length(
            "youtube", "vid3", "One", false, 0,
        )]));
        assert_eq!(pick_youtube_id(&zero, 200_000), Some("vid3".to_string()));

        // Even so, an unknown expected duration accepts anything (early return).
        let real = result(search_result(vec![track_json_with_length(
            "youtube", "vid4", "One", false, 240_000,
        )]));
        assert_eq!(pick_youtube_id(&real, 0), Some("vid4".to_string()));

        // A known, non-zero duration that is off is still rejected.
        let wrong = result(search_result(vec![track_json_with_length(
            "youtube", "vid5", "One", false, 210_001,
        )]));
        assert_eq!(pick_youtube_id(&wrong, 200_000), None);
    }

    #[test]
    fn only_a_validated_match_is_memoised() {
        let cache = ResolveCache::new();
        let candidate = SpotifyCandidate {
            identifier: "sp1".to_string(),
            title: "One".to_string(),
            author: "Artist".to_string(),
            duration_ms: 200_000,
            isrc: Some("USRC17607839".to_string()),
        };
        // A wrong-length hit is rejected and, crucially, NOT memoised.
        let wrong = result(search_result(vec![track_json_with_length(
            "youtube", "wrong", "One", false, 400_000,
        )]));
        assert_eq!(accept_match(&wrong, &candidate, &cache), None);
        assert_eq!(cache.get("sp1"), None);
        assert_eq!(cache.len(), 0);

        // A valid hit is memoised.
        let good = result(search_result(vec![track_json_with_length(
            "youtube", "good", "One", false, 202_000,
        )]));
        assert_eq!(
            accept_match(&good, &candidate, &cache),
            Some("good".to_string())
        );
        assert_eq!(cache.get("sp1"), Some("good".to_string()));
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
}
