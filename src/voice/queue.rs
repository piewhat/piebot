//! Per-guild music queue state, plus conversion of typed Lavalink track
//! results into queue entries.
//!
//! This module is pure logic: no HTTP, no gateway, no I/O. The supervisor
//! owns one [`GuildQueue`] per guild and mutates it only through these
//! methods, so the whole queue lifecycle is unit-testable without a live
//! Lavalink server.

use std::collections::VecDeque;

use lavalink_rs::model::track::{Track, TrackData, TrackLoadData};

/// The most tracks a guild queue may hold behind the current track.
///
/// There is no playlist-length cap at decode time: a playlist is queued in
/// full (a 1000-track playlist queues all 1000). This is only a memory
/// backstop against an unbounded upstream result (a malformed or malicious
/// playlist far past any real one), set high enough that no real playlist
/// reaches it.
pub const MAX_PENDING: usize = 10_000;
/// The longest known track (in milliseconds) a load result may queue: 24 hours.
///
/// Long tracks are no longer downloaded in full before they play: a body over
/// [`crate::voice::ytdlp::STREAM_THRESHOLD_BYTES`] is streamed in chunks while
/// it decodes, so the "must download the whole thing first" ceiling this gate
/// used to guard is gone. What remains is a sanity bound on *known* durations:
/// a day-long upload is absurd enough that a reported length past this is
/// almost certainly bogus metadata, and the byte backstop
/// (`MEDIA_MAX_DOWNLOAD_BYTES`, 2 GiB ≈ 37 h of 128 kbps audio) still caps the
/// download itself. Tracks whose reported duration exceeds this are dropped at
/// decode time and counted on [`DecodedTracks::skipped_too_long`] so the reply
/// can say so. A reported duration that is really the unknown-duration
/// sentinel is not "too long" — see [`UNKNOWN_DURATION_THRESHOLD_MS`].
pub const MAX_TRACK_DURATION_MS: u64 = 24 * 60 * 60 * 1000;
/// A reported duration at or above this is Lavaplayer's "duration unknown"
/// sentinel, not a real length.
///
/// Lavaplayer fills a track whose length it could not measure with
/// `Units.DURATION_MS_UNKNOWN = Long.MAX_VALUE` (9223372036854775807 ms), and
/// youtube-source leaves playlist entries in that state when the duration
/// badge is missing from the playlist page. That value is far past any real
/// track, so it must be read as "unknown" rather than as "too long": such a
/// track is queued with a duration of `0` (see [`known_duration`]).
pub const UNKNOWN_DURATION_THRESHOLD_MS: u64 = 1 << 40;

/// The Lavalink source whose tracks Piebot mirrors to YouTube itself. Lavasrc
/// reports its Spotify tracks under this source name and only mirrors them in
/// Lavaplayer's `process()`, which Piebot never runs, so the mirror is done in
/// [`crate::voice::resolve`].
pub const SPOTIFY_SOURCE: &str = "spotify";
/// The only source this playback adapter can stream: the YouTube video id is
/// resolved to a direct media URL with yt-dlp. Other Lavalink sources are
/// rejected when the load result is decoded, not left to fail at playback.
pub const SUPPORTED_SOURCE: &str = "youtube";

/// A Spotify track awaiting its YouTube mirror. It carries the metadata the
/// YouTube search needs (the ISRC when present, the title and the author) and
/// the Spotify id used as the memo key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotifyCandidate {
    /// The Spotify track id (the memo key for the resolution).
    pub identifier: String,
    /// The track title (the search query's `%QUERY%` part).
    pub title: String,
    /// The track author/artist (part of `%QUERY%`).
    pub author: String,
    /// The track duration in milliseconds (kept for the queued track), or `0`
    /// when it is unknown (see [`known_duration`]).
    pub duration_ms: u64,
    /// The track's ISRC, when the source reported one.
    pub isrc: Option<String>,
}

/// A track as the bot cares about it. The source-specific identifier (a
/// YouTube video id) is resolved to a direct media URL with yt-dlp; the
/// encoded Lavalink track is deliberately not retained because Piebot does
/// not use Lavalink's player endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedTrack {
    /// Source-specific identifier (a YouTube video ID for YouTube tracks).
    pub identifier: String,
    /// Lavalink source name, e.g. `youtube`.
    pub source_name: String,
    /// The track title (for `!queue` and "now playing" messages).
    pub title: String,
    /// The track author/uploader (for `!queue` and "now playing" messages).
    pub author: String,
    /// The track duration in milliseconds, or `0` when it is unknown (the
    /// source reported the sentinel; see [`known_duration`]).
    pub duration_ms: u64,
    /// The display name of the user who queued the track, when known. Carried
    /// so the now-playing embed can credit the requester; it survives `!prev`
    /// and queue reshuffles because it travels with the track.
    pub requester: Option<String>,
}

/// Formats a duration in milliseconds as `m:ss` (or `h:mm:ss` for long
/// tracks), used in queue listings and "now playing" messages.
#[must_use]
pub fn format_duration(ms: u64) -> String {
    let total_seconds = ms / 1000;
    let hours = total_seconds / 3600;
    let minutes = (total_seconds % 3600) / 60;
    let seconds = total_seconds % 60;
    if hours > 0 {
        format!("{hours}:{minutes:02}:{seconds:02}")
    } else {
        format!("{minutes}:{seconds:02}")
    }
}

/// The placeholders a source uses for a track whose artist/author it did not
/// report: lavasrc's Spotify branch fills `unknown` (or `Unknown`) when the
/// artist list is empty, and other paths spell it out as `Unknown artist(s)`.
const UNKNOWN_AUTHOR_PLACEHOLDERS: [&str; 4] = [
    "unknown",
    "unknown artist",
    "unknown artists",
    "unknown artist(s)",
];

/// The track's author/artist for display, or `None` when the source did not
/// report one (empty, whitespace, or a placeholder like `unknown`): callers
/// omit the `by …` part instead of showing `by unknown`.
///
/// `QueuedTrack::author` itself is kept verbatim (it is part of the search
/// query `resolve::search_queries` builds), so only the displayed text drops
/// it.
#[must_use]
pub fn display_author(author: &str) -> Option<&str> {
    let trimmed = author.trim();
    if trimmed.is_empty() {
        return None;
    }
    if UNKNOWN_AUTHOR_PLACEHOLDERS
        .iter()
        .any(|placeholder| trimmed.eq_ignore_ascii_case(placeholder))
    {
        return None;
    }
    Some(trimmed)
}

/// The per-guild music queue state: the tracks queued behind the current one.
///
/// The current track lives in the guild's playback state, not here: this queue
/// holds only what is waiting to play, so a waiting track and a playing track
/// can never alias.
#[derive(Debug, Default)]
pub struct GuildQueue {
    /// Tracks waiting to play, in queue order.
    pending: Vec<QueuedTrack>,
}

impl GuildQueue {
    /// Creates an empty queue.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The queued tracks, in queue order.
    #[must_use]
    pub fn pending(&self) -> &[QueuedTrack] {
        &self.pending
    }

    /// Whether anything is queued.
    #[cfg(test)]
    #[must_use]
    pub fn is_active(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Whether the queue has nothing left at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Appends tracks to the end of the queue, up to [`MAX_PENDING`].
    /// Returns how many tracks were accepted and how many were dropped by
    /// the cap.
    pub fn push(&mut self, tracks: impl IntoIterator<Item = QueuedTrack>) -> PushOutcome {
        let mut accepted = 0;
        let mut dropped = 0;
        for track in tracks {
            if self.pending.len() >= MAX_PENDING {
                dropped += 1;
            } else {
                self.pending.push(track);
                accepted += 1;
            }
        }
        PushOutcome { accepted, dropped }
    }

    /// Puts `track` back at the front of the queue. Used when a track could
    /// not be started for a reason that says nothing about the track itself
    /// (a broken yt-dlp or a network failure): the track must not be dropped,
    /// and it must keep its place ahead of the tracks queued behind it.
    pub fn requeue_front(&mut self, track: QueuedTrack) {
        self.pending.insert(0, track);
    }

    /// Removes every pending track, in queue order. Used to hold the queue
    /// aside while a fresh `!play` is started ahead of it (a channel move
    /// with a pending play).
    pub fn drain_pending(&mut self) -> Vec<QueuedTrack> {
        std::mem::take(&mut self.pending)
    }

    /// Removes and returns the front pending track so the caller can start it.
    pub fn take_next(&mut self) -> Option<QueuedTrack> {
        if self.pending.is_empty() {
            None
        } else {
            Some(self.pending.remove(0))
        }
    }

    /// Drops all queued tracks (the `!stop` action). Returns the number of
    /// tracks dropped, for the reply message.
    pub fn clear(&mut self) -> usize {
        let dropped = self.pending.len();
        self.pending.clear();
        dropped
    }
}

/// How many tracks a [`GuildQueue::push`] accepted and how many it dropped
/// because the queue was at [`MAX_PENDING`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PushOutcome {
    pub accepted: usize,
    pub dropped: usize,
}

/// The most tracks remembered per guild for `!prev`, so the memory stays
/// bounded no matter how long a session runs.
pub const MAX_HISTORY: usize = 10;

/// A bounded record of the tracks that finished playing in a guild, oldest
/// first. Only the tray matters for `!prev`: the most recent entry is the one
/// `!prev` replays, and it is removed when replayed so a second `!prev` walks
/// further back.
#[derive(Debug, Default)]
pub struct TrackHistory {
    entries: VecDeque<QueuedTrack>,
}

impl TrackHistory {
    /// A history that remembers at most `MAX_HISTORY` tracks.
    //
    // Only the tests construct an empty history explicitly; the guild state
    // uses `Default`.
    #[cfg(test)]
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a track that finished playing, dropping the oldest entry when
    /// the history is full.
    pub fn record(&mut self, track: QueuedTrack) {
        if self.entries.len() >= MAX_HISTORY {
            self.entries.pop_front();
        }
        self.entries.push_back(track);
    }

    /// Takes the most recently finished track out of the history, for `!prev`
    /// to replay. Removing it means a second `!prev` walks further back
    /// instead of replaying the same track forever.
    pub fn pop(&mut self) -> Option<QueuedTrack> {
        self.entries.pop_back()
    }

    /// The history entries, oldest first (for tests and diagnostics).
    #[cfg(test)]
    pub fn entries(&self) -> impl Iterator<Item = &QueuedTrack> {
        self.entries.iter()
    }

    /// Whether the history is empty.
    #[cfg(test)]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Drops the whole history (a `!prev`-less leave starts a fresh session).
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

/// The tracks decoded from one Lavalink load result, plus what the decoder
/// had to leave out so the caller can say so in its reply.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedTracks {
    /// The result's playable entries in playlist order: ready YouTube tracks
    /// plus the Spotify ones still awaiting their YouTube mirror.
    pub entries: Vec<DecodedEntry>,
    /// Live streams dropped from the result (this playback path downloads a
    /// finite track; a live stream never ends and cannot be ranged-fetched).
    pub skipped_live: usize,
    /// Tracks dropped from the result because they are longer than
    /// [`MAX_TRACK_DURATION_MS`].
    pub skipped_too_long: usize,
}

/// One playable entry from a load result: a YouTube track ready to queue, or
/// a Spotify track that still needs the async YouTube mirror (see
/// [`crate::voice::resolve`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodedEntry {
    /// A ready-to-stream YouTube track.
    Ready(QueuedTrack),
    /// A Spotify track awaiting its YouTube mirror.
    Spotify(SpotifyCandidate),
}

impl DecodedTracks {
    /// The Spotify candidates that need the async YouTube mirror, in playlist
    /// order. Empty for a pure YouTube result.
    #[must_use]
    pub fn spotify_candidates(&self) -> Vec<SpotifyCandidate> {
        self.entries
            .iter()
            .filter_map(|entry| match entry {
                DecodedEntry::Spotify(candidate) => Some(candidate.clone()),
                DecodedEntry::Ready(_) => None,
            })
            .collect()
    }

    /// Folds the resolved `spotify id -> youtube id` map into the ordered
    /// entries: ready tracks pass through untouched, a Spotify entry whose id
    /// resolved becomes a YouTube track carrying the Spotify metadata, and one
    /// that did not resolve is dropped and counted. Order is preserved.
    #[must_use]
    pub fn into_queue(
        self,
        resolved: &std::collections::HashMap<String, String>,
    ) -> (Vec<QueuedTrack>, usize) {
        let mut tracks = Vec::new();
        let mut unresolved = 0;
        for entry in self.entries {
            match entry {
                DecodedEntry::Ready(track) => tracks.push(track),
                DecodedEntry::Spotify(candidate) => match resolved.get(&candidate.identifier) {
                    Some(youtube_id) => tracks.push(candidate.into_queued(youtube_id.clone())),
                    None => unresolved += 1,
                },
            }
        }
        (tracks, unresolved)
    }
}

impl SpotifyCandidate {
    /// Builds the queued YouTube track for a resolved Spotify candidate: the
    /// Spotify metadata is kept (title, author, duration is what the user
    /// asked for, and a YouTube hit often carries a decorated title like
    /// `Song (Official Video)`); only the identifier and source change.
    #[must_use]
    pub fn into_queued(self, youtube_id: String) -> QueuedTrack {
        QueuedTrack {
            identifier: youtube_id,
            source_name: SUPPORTED_SOURCE.to_string(),
            title: self.title,
            author: self.author,
            duration_ms: self.duration_ms,
            requester: None,
        }
    }
}

/// Converts a typed Lavalink v4 load result into the tracks Piebot queues.
///
/// Lavalink v4 separates the result kind (`load_type`) from its payload.
/// Track, search, and playlist results are supported; an empty result or
/// server-side extraction error is returned as a user-facing message.
///
/// A search only queues its top match: `!play <text>` is a request for one
/// song, not for the whole search result list. A playlist is queued in full:
/// there is no playlist-length cap (the queue has only a high memory
/// backstop, [`MAX_PENDING`]).
///
/// Only YouTube tracks can be streamed (their video id is resolved with
/// yt-dlp). Spotify tracks are not rejected: they are returned as
/// [`SpotifyCandidate`]s for the async YouTube mirror in
/// [`crate::voice::resolve`], since lavasrc only mirrors them in Lavaplayer's
/// `process()` and not in the `loadtracks` response. Any other source is
/// filtered out here, and live streams are dropped because this path fetches a
/// finite media file. A result containing only unsupported or live tracks is
/// an error rather than a queue entry that fails at playback time.
pub fn decode_load_result(result: Track) -> Result<DecodedTracks, String> {
    let Some(data) = result.data else {
        return match result.load_type {
            lavalink_rs::model::track::TrackLoadType::Empty => Err("No results found.".to_string()),
            _ => Err("The music server returned no track data.".to_string()),
        };
    };

    let tracks: Vec<TrackData> = match data {
        TrackLoadData::Track(track) => vec![track],
        TrackLoadData::Search(tracks) => tracks.into_iter().take(1).collect(),
        TrackLoadData::Playlist(playlist) => playlist.tracks,
        TrackLoadData::Error(error) => return Err(error.message),
    };

    if tracks.is_empty() {
        return Err("No results found.".to_string());
    }

    let mut entries = Vec::new();
    let mut unsupported = Vec::new();
    let mut live = Vec::new();
    let mut too_long = Vec::new();
    for track in tracks {
        let spotify = is_spotify_source(&track.info.source_name);
        if !spotify && !is_supported_source(&track.info.source_name) {
            unsupported.push(track);
            continue;
        }
        if track.info.is_stream {
            live.push(track);
            continue;
        }
        if duration_exceeds_limit(track.info.length) {
            too_long.push(track);
            continue;
        }
        if spotify {
            entries.push(DecodedEntry::Spotify(spotify_candidate(track)));
        } else {
            entries.push(DecodedEntry::Ready(queued_track(track)));
        }
    }

    if entries.is_empty() {
        let mut reasons = Vec::new();
        if !unsupported.is_empty() {
            reasons.push(unsupported_source_message(&unsupported));
        }
        if !live.is_empty() {
            reasons.push(live_stream_message(&live));
        }
        if !too_long.is_empty() {
            reasons.push(too_long_message(&too_long));
        }
        return Err(reasons.join(" "));
    }

    Ok(DecodedTracks {
        entries,
        skipped_live: live.len(),
        skipped_too_long: too_long.len(),
    })
}

/// Whether `source_name` is the Spotify source whose tracks Piebot mirrors to
/// YouTube itself (see [`crate::voice::resolve`]).
#[must_use]
pub fn is_spotify_source(source_name: &str) -> bool {
    source_name.eq_ignore_ascii_case(SPOTIFY_SOURCE)
}

/// The reported duration in milliseconds, with the unknown-duration sentinel
/// (see [`UNKNOWN_DURATION_THRESHOLD_MS`]) mapped to `0`.
///
/// `0` is this module's "duration unknown" value: live streams never reach the
/// queue (they are dropped at decode), so no queued track has a real zero
/// length. A Spotify candidate with `0` also accepts any YouTube duration in
/// [`crate::voice::resolve`]'s tolerance check instead of poisoning it with
/// `9.2e18`.
#[must_use]
fn known_duration(length_ms: u64) -> u64 {
    if length_ms < UNKNOWN_DURATION_THRESHOLD_MS {
        length_ms
    } else {
        0
    }
}

/// Whether a reported duration is a known length over [`MAX_TRACK_DURATION_MS`].
/// The unknown-duration sentinel reads as `0`, so it is never rejected here.
#[must_use]
fn duration_exceeds_limit(length_ms: u64) -> bool {
    known_duration(length_ms) > MAX_TRACK_DURATION_MS
}

fn spotify_candidate(track: TrackData) -> SpotifyCandidate {
    SpotifyCandidate {
        identifier: track.info.identifier,
        title: track.info.title,
        author: track.info.author,
        duration_ms: known_duration(track.info.length),
        isrc: track.info.isrc.filter(|isrc| !isrc.trim().is_empty()),
    }
}

/// Whether this playback adapter can stream a track from `source_name`.
#[must_use]
pub fn is_supported_source(source_name: &str) -> bool {
    source_name.eq_ignore_ascii_case(SUPPORTED_SOURCE)
}

fn live_stream_message(tracks: &[TrackData]) -> String {
    format!(
        "Live streams cannot be played ({}); only recorded tracks can be streamed.",
        match tracks {
            [] => "an unsupported result".to_string(),
            [track] => format!("`{}` is live", track.info.title),
            tracks => format!("{} of the results are live", tracks.len()),
        }
    )
}

fn too_long_message(tracks: &[TrackData]) -> String {
    format!(
        "Tracks longer than {} cannot be played ({}); only tracks up to {} long can be streamed.",
        format_duration(MAX_TRACK_DURATION_MS),
        match tracks {
            [] => "an unsupported result".to_string(),
            [track] => format!(
                "`{}` is {}",
                track.info.title,
                format_duration(track.info.length)
            ),
            tracks => format!("{} of the results are too long", tracks.len()),
        },
        format_duration(MAX_TRACK_DURATION_MS),
    )
}

fn unsupported_source_message(tracks: &[TrackData]) -> String {
    let sources: Vec<&str> = tracks
        .iter()
        .map(|track| track.info.source_name.as_str())
        .collect();
    format!(
        "Only YouTube tracks can be played; the result came from {}.",
        match sources.as_slice() {
            [] => "an unsupported source".to_string(),
            [source] => format!("the `{source}` source"),
            sources => format!("{sources:?}"),
        }
    )
}

fn queued_track(track: TrackData) -> QueuedTrack {
    QueuedTrack {
        identifier: track.info.identifier,
        source_name: track.info.source_name,
        title: track.info.title,
        author: track.info.author,
        duration_ms: known_duration(track.info.length),
        requester: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(value: serde_json::Value) -> Track {
        serde_json::from_value(value).expect("valid Lavalink track response")
    }

    /// Folds a decoded result into queue tracks, resolving every Spotify
    /// candidate to a deterministic `yt-<spotify id>` video id.
    fn resolved_tracks(decoded: DecodedTracks) -> Vec<QueuedTrack> {
        let resolved: std::collections::HashMap<String, String> = decoded
            .spotify_candidates()
            .into_iter()
            .map(|candidate| {
                let youtube_id = format!("yt-{}", candidate.identifier);
                (candidate.identifier, youtube_id)
            })
            .collect();
        let (tracks, unresolved) = decoded.into_queue(&resolved);
        assert_eq!(unresolved, 0);
        tracks
    }

    fn spotify_json(identifier: &str, title: &str, author: &str, isrc: &str) -> serde_json::Value {
        let mut track = source_track_json("spotify", identifier, title, author, 180_000);
        track["info"]["isrc"] = serde_json::json!(isrc);
        track
    }

    fn track_json(identifier: &str, title: &str, author: &str, length: u64) -> serde_json::Value {
        source_track_json("youtube", identifier, title, author, length)
    }

    fn source_track_json(
        source: &str,
        identifier: &str,
        title: &str,
        author: &str,
        length: u64,
    ) -> serde_json::Value {
        serde_json::json!({
            "encoded": format!("encoded-{identifier}"),
            "info": {
                "identifier": identifier,
                "isSeekable": true,
                "author": author,
                "length": length,
                "isStream": false,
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

    fn single_result(track: serde_json::Value) -> serde_json::Value {
        serde_json::json!({ "loadType": "track", "data": track })
    }

    #[test]
    fn format_duration_units() {
        assert_eq!(format_duration(0), "0:00");
        assert_eq!(format_duration(59_000), "0:59");
        assert_eq!(format_duration(60_000), "1:00");
        assert_eq!(format_duration(61_500), "1:01");
        assert_eq!(format_duration(10 * 60_000 + 5_000), "10:05");
        assert_eq!(format_duration(3_600_000), "1:00:00");
        assert_eq!(format_duration(3_661_000), "1:01:01");
    }

    #[test]
    fn queue_push_and_pending() {
        let mut queue = GuildQueue::new();
        assert!(queue.is_empty());
        assert!(!queue.is_active());

        let outcome = queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);
        assert_eq!(
            outcome,
            PushOutcome {
                accepted: 2,
                dropped: 0
            }
        );
        assert!(!queue.is_empty());
        assert!(queue.is_active());
        assert_eq!(queue.pending().len(), 2);
        assert_eq!(queue.pending()[0].title, "b");
    }

    #[test]
    fn push_caps_pending_and_reports_dropped_tracks() {
        let mut queue = GuildQueue::new();
        queue.push([queued_track_from_test("first")]);
        // One slot is already taken, so the cap accepts one fewer track.
        let mut tracks: Vec<QueuedTrack> = (1..MAX_PENDING)
            .map(|i| queued_track_from_test(&format!("t{i}")))
            .collect();
        // One more than the remaining capacity.
        tracks.push(queued_track_from_test("overflow"));

        let outcome = queue.push(tracks);
        assert_eq!(outcome.accepted, MAX_PENDING - 1);
        assert_eq!(outcome.dropped, 1);
        assert_eq!(queue.pending().len(), MAX_PENDING);

        // A full queue accepts nothing.
        let outcome = queue.push([queued_track_from_test("full")]);
        assert_eq!(
            outcome,
            PushOutcome {
                accepted: 0,
                dropped: 1
            }
        );
    }

    fn queued_track_from_test(title: &str) -> QueuedTrack {
        QueuedTrack {
            identifier: title.to_string(),
            source_name: "youtube".to_string(),
            title: title.to_string(),
            author: "author".to_string(),
            duration_ms: 60_000,
            requester: None,
        }
    }

    #[test]
    fn take_next_moves_through_the_queue() {
        let mut queue = GuildQueue::new();
        queue.push([
            queued_track_from_test("a"),
            queued_track_from_test("b"),
            queued_track_from_test("c"),
        ]);

        assert_eq!(queue.take_next().map(|t| t.title), Some("a".to_string()));
        assert_eq!(queue.pending().len(), 2);
        assert_eq!(queue.take_next().map(|t| t.title), Some("b".to_string()));
        assert_eq!(queue.take_next().map(|t| t.title), Some("c".to_string()));
        assert!(queue.take_next().is_none());
        assert!(queue.is_empty());
        assert!(!queue.is_active());
    }

    #[test]
    fn drain_pending_returns_the_queued_tracks() {
        let mut queue = GuildQueue::new();
        queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);
        let drained: Vec<String> = queue.drain_pending().into_iter().map(|t| t.title).collect();
        assert_eq!(drained, ["b", "c"]);
        assert!(queue.pending().is_empty());
        // Draining an empty queue is harmless.
        assert!(queue.drain_pending().is_empty());
    }

    #[test]
    fn clear_drops_the_queued_tracks() {
        let mut queue = GuildQueue::new();
        queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);
        assert_eq!(queue.clear(), 2);
        assert!(queue.is_empty());
        assert_eq!(queue.clear(), 0);
    }

    #[test]
    fn history_is_bounded_and_prev_pops_the_most_recent() {
        let mut history = TrackHistory::new();
        assert!(history.is_empty());
        assert!(history.pop().is_none());

        for i in 0..=MAX_HISTORY {
            history.record(queued_track_from_test(&format!("t{i}")));
        }
        // Recorded MAX_HISTORY + 1 tracks: the oldest was dropped.
        assert_eq!(history.entries().count(), MAX_HISTORY);
        assert_eq!(
            history.entries().next().map(|t| t.title.as_str()),
            Some("t1")
        );

        // `!prev` pops the most recent and walks back through the rest.
        assert_eq!(history.pop().map(|t| t.title), Some("t10".to_string()));
        assert_eq!(history.pop().map(|t| t.title), Some("t9".to_string()));
        assert_eq!(history.entries().count(), MAX_HISTORY - 2);

        // `clear` empties the history.
        history.clear();
        assert!(history.is_empty());
        assert!(history.pop().is_none());
    }

    #[test]
    fn take_next_returns_the_track_and_leaves_the_rest() {
        let mut queue = GuildQueue::new();
        queue.push([queued_track_from_test("a"), queued_track_from_test("b")]);
        assert_eq!(queue.take_next().map(|t| t.title), Some("a".to_string()));
        assert_eq!(queue.pending().len(), 1);
        assert_eq!(queue.take_next().map(|t| t.title), Some("b".to_string()));
        assert!(queue.take_next().is_none());
    }

    #[test]
    fn requeue_front_keeps_the_track_ahead_of_the_queue() {
        let mut queue = GuildQueue::new();
        queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);
        let next = queue.take_next().expect("takes b");
        queue.requeue_front(next);
        let titles: Vec<&str> = queue.pending().iter().map(|t| t.title.as_str()).collect();
        assert_eq!(titles, ["b", "c"]);
        assert_eq!(queue.pending().len(), 2);
    }

    #[test]
    fn decode_single_track_keeps_source_identifier() {
        let decoded = decode_load_result(result(single_result(track_json(
            "video123", "Song", "Artist", 210_000,
        ))))
        .expect("decodes");
        assert_eq!(decoded.skipped_live, 0);
        let tracks = resolved_tracks(decoded);
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].identifier, "video123");
        assert_eq!(tracks[0].source_name, "youtube");
        assert_eq!(tracks[0].title, "Song");
        assert_eq!(tracks[0].author, "Artist");
        assert_eq!(tracks[0].duration_ms, 210_000);
    }

    #[test]
    fn decode_live_stream_is_rejected_with_a_clear_message() {
        let mut live = track_json("live1", "LIVE NOW", "Streamer", 0);
        live["info"]["isStream"] = serde_json::json!(true);
        let message =
            decode_load_result(result(single_result(live))).expect_err("a live stream is an error");
        assert!(message.contains("Live streams"), "message was: {message}");
        assert!(message.contains("LIVE NOW"), "message was: {message}");
    }

    #[test]
    fn decode_playlist_drops_live_entries_and_counts_them() {
        let mut live = source_track_json("youtube", "live1", "LIVE", "Streamer", 0);
        live["info"]["isStream"] = serde_json::json!(true);
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Mix", "selectedTrack": 0 },
                "tracks": [track_json("a", "One", "x", 1), live],
                "pluginInfo": {}
            }
        });
        let decoded = decode_load_result(result(value)).expect("decodes");
        assert_eq!(decoded.skipped_live, 1);
        assert_eq!(decoded.entries.len(), 1);
        assert_eq!(resolved_tracks(decoded).len(), 1);
    }

    #[test]
    fn decode_search_keeps_only_the_top_match() {
        let value = serde_json::json!({
            "loadType": "search",
            "data": [
                track_json("a", "One", "x", 1),
                track_json("b", "Two", "y", 2)
            ]
        });
        let tracks = resolved_tracks(decode_load_result(result(value)).expect("decodes"));
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].title, "One");
    }

    #[test]
    fn decode_playlist_preserves_order() {
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Mix", "selectedTrack": 0 },
                "tracks": [
                    track_json("a", "One", "x", 1),
                    track_json("b", "Two", "y", 2)
                ],
                "pluginInfo": {}
            }
        });
        let tracks = resolved_tracks(decode_load_result(result(value)).expect("decodes"));
        assert_eq!(tracks.len(), 2);
        assert_eq!(tracks[0].identifier, "a");
        assert_eq!(tracks[1].identifier, "b");
    }

    #[test]
    fn decode_filters_non_youtube_tracks_from_a_playlist() {
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Mix", "selectedTrack": 0 },
                "tracks": [
                    track_json("a", "One", "x", 1),
                    source_track_json("soundcloud", "sc1", "Two", "y", 2),
                    track_json("b", "Three", "z", 3)
                ],
                "pluginInfo": {}
            }
        });
        let tracks = resolved_tracks(decode_load_result(result(value)).expect("decodes"));
        assert_eq!(tracks.len(), 2);
        assert_eq!(tracks[0].identifier, "a");
        assert_eq!(tracks[1].identifier, "b");
    }

    #[test]
    fn decode_only_non_youtube_is_an_actionable_error() {
        let value = single_result(source_track_json("soundcloud", "sc1", "Song", "A", 1));
        let message =
            decode_load_result(result(value)).expect_err("unsupported source is an error");
        assert!(message.contains("soundcloud"), "message was: {message}");
        assert!(message.contains("YouTube"), "message was: {message}");
    }

    #[test]
    fn decode_playlist_is_not_capped() {
        // There is no playlist-length cap: every track of the playlist is
        // decoded and queued, well past the old 100-track limit.
        let count = 1_000;
        let tracks: Vec<_> = (0..count)
            .map(|i| track_json(&format!("t{i}"), "Song", "Artist", 1))
            .collect();
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Big", "selectedTrack": 0 },
                "tracks": tracks,
                "pluginInfo": {}
            }
        });
        let decoded = decode_load_result(result(value)).expect("decodes");
        assert_eq!(decoded.entries.len(), count);
    }

    #[test]
    fn decode_spotify_single_becomes_a_candidate_with_its_isrc() {
        let value = single_result(spotify_json("sp1", "Song", "Artist", "US-RC1-76-07839"));
        let decoded = decode_load_result(result(value)).expect("decodes");
        let candidates = decoded.spotify_candidates();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].identifier, "sp1");
        assert_eq!(candidates[0].title, "Song");
        assert_eq!(candidates[0].author, "Artist");
        assert_eq!(candidates[0].duration_ms, 180_000);
        assert_eq!(candidates[0].isrc.as_deref(), Some("US-RC1-76-07839"));
    }

    #[test]
    fn decode_spotify_playlist_keeps_order_and_mixes_with_youtube() {
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Mix", "selectedTrack": 0 },
                "tracks": [
                    spotify_json("sp1", "One", "Artist", "ISRC1"),
                    track_json("y1", "Two", "Artist", 1),
                    spotify_json("sp2", "Three", "Artist", "ISRC2")
                ],
                "pluginInfo": {}
            }
        });
        let decoded = decode_load_result(result(value)).expect("decodes");
        assert_eq!(decoded.spotify_candidates().len(), 2);
        let tracks = resolved_tracks(decoded);
        assert_eq!(tracks.len(), 3);
        assert_eq!(tracks[0].identifier, "yt-sp1");
        assert_eq!(tracks[0].source_name, "youtube");
        assert_eq!(tracks[0].title, "One");
        assert_eq!(tracks[1].identifier, "y1");
        assert_eq!(tracks[2].identifier, "yt-sp2");
    }

    #[test]
    fn unresolved_spotify_candidates_are_dropped_and_counted() {
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Mix", "selectedTrack": 0 },
                "tracks": [
                    spotify_json("sp1", "One", "Artist", "ISRC1"),
                    spotify_json("sp2", "Two", "Artist", "ISRC2")
                ],
                "pluginInfo": {}
            }
        });
        let decoded = decode_load_result(result(value)).expect("decodes");
        let resolved = std::collections::HashMap::from([("sp1".to_string(), "yt-sp1".to_string())]);
        let (tracks, unresolved) = decoded.into_queue(&resolved);
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].identifier, "yt-sp1");
        assert_eq!(unresolved, 1);
    }

    #[test]
    fn decode_drops_spotify_live_streams_as_live() {
        let mut live = spotify_json("sp1", "LIVE", "Artist", "ISRC1");
        live["info"]["isStream"] = serde_json::json!(true);
        let message = decode_load_result(result(single_result(live)))
            .expect_err("a live spotify stream is an error");
        assert!(message.contains("Live streams"), "message was: {message}");
    }

    #[test]
    fn decode_spotify_without_isrc_has_no_isrc_and_blank_is_none() {
        let mut blank = spotify_json("sp1", "Song", "Artist", "");
        blank["info"]["isrc"] = serde_json::json!(null);
        let decoded = decode_load_result(result(single_result(blank))).expect("decodes");
        assert_eq!(decoded.spotify_candidates()[0].isrc, None);
        let blank_isrc = single_result(spotify_json("sp2", "Song", "Artist", "  "));
        let decoded = decode_load_result(result(blank_isrc)).expect("decodes");
        assert_eq!(decoded.spotify_candidates()[0].isrc, None);
    }

    #[test]
    fn decode_rejects_a_track_over_the_duration_limit() {
        let too_long = track_json("long1", "Ten Days", "Uploader", MAX_TRACK_DURATION_MS + 1);
        let message = decode_load_result(result(single_result(too_long)))
            .expect_err("a track over the limit is an error");
        assert!(
            message.contains("longer than 24:00:00"),
            "message was: {message}"
        );
        assert!(message.contains("Ten Days"), "message was: {message}");
    }

    #[test]
    fn decode_accepts_a_track_at_the_duration_limit() {
        // The boundary is inclusive: exactly MAX_TRACK_DURATION_MS is allowed.
        let at_limit = track_json("long1", "Three Hours", "Uploader", MAX_TRACK_DURATION_MS);
        let decoded = decode_load_result(result(single_result(at_limit))).expect("decodes");
        assert_eq!(decoded.skipped_too_long, 0);
        assert_eq!(decoded.entries.len(), 1);
    }

    #[test]
    fn decode_drops_too_long_playlist_entries_and_counts_them() {
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Mix", "selectedTrack": 0 },
                "tracks": [
                    track_json("a", "One", "x", 60_000),
                    track_json("long", "Ten Hours", "x", MAX_TRACK_DURATION_MS + 1),
                    spotify_json("sp1", "Two", "Artist", "ISRC1")
                ],
                "pluginInfo": {}
            }
        });
        let decoded = decode_load_result(result(value)).expect("decodes");
        assert_eq!(decoded.skipped_too_long, 1);
        assert_eq!(decoded.entries.len(), 2);
    }

    /// Lavaplayer's `Units.DURATION_MS_UNKNOWN`, as youtube-source sends it for
    /// playlist entries whose duration badge is missing.
    const UNKNOWN_DURATION_SENTINEL: u64 = i64::MAX as u64;

    #[test]
    fn decode_playlist_treats_the_unknown_duration_sentinel_as_unknown() {
        // A whole playlist of entries with the sentinel length must all decode,
        // not be flagged as "too long", and carry an unknown (0) duration.
        let count = 150;
        let tracks: Vec<_> = (0..count)
            .map(|i| {
                track_json(
                    &format!("t{i}"),
                    &format!("Song {i}"),
                    "Artist",
                    UNKNOWN_DURATION_SENTINEL,
                )
            })
            .collect();
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Playlist", "selectedTrack": 0 },
                "tracks": tracks,
                "pluginInfo": {}
            }
        });
        let decoded = decode_load_result(result(value)).expect("decodes");
        assert_eq!(decoded.skipped_too_long, 0);
        assert_eq!(decoded.entries.len(), count);
        let tracks = resolved_tracks(decoded);
        assert!(tracks.iter().all(|track| track.duration_ms == 0));
    }

    #[test]
    fn decode_sentinel_duration_is_not_rejected_for_a_single_track() {
        let unknown = track_json("u1", "Unknown Length", "Artist", UNKNOWN_DURATION_SENTINEL);
        let decoded = decode_load_result(result(single_result(unknown))).expect("decodes");
        assert_eq!(decoded.skipped_too_long, 0);
        assert_eq!(resolved_tracks(decoded)[0].duration_ms, 0);
    }

    #[test]
    fn decode_spotify_candidate_with_the_sentinel_duration_has_none() {
        let mut unknown = spotify_json("sp1", "Song", "Artist", "ISRC1");
        unknown["info"]["length"] = serde_json::json!(UNKNOWN_DURATION_SENTINEL);
        let decoded = decode_load_result(result(single_result(unknown))).expect("decodes");
        assert_eq!(decoded.skipped_too_long, 0);
        let candidates = decoded.spotify_candidates();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].duration_ms, 0);
        assert_eq!(resolved_tracks(decoded)[0].duration_ms, 0);
    }

    #[test]
    fn known_duration_maps_only_the_sentinel_to_zero() {
        assert_eq!(known_duration(0), 0);
        assert_eq!(known_duration(210_000), 210_000);
        assert_eq!(known_duration(MAX_TRACK_DURATION_MS), MAX_TRACK_DURATION_MS);
        assert_eq!(known_duration(UNKNOWN_DURATION_SENTINEL), 0);
        // A known length stays over the limit; the sentinel never does.
        assert!(duration_exceeds_limit(MAX_TRACK_DURATION_MS + 1));
        assert!(!duration_exceeds_limit(MAX_TRACK_DURATION_MS));
        assert!(!duration_exceeds_limit(UNKNOWN_DURATION_SENTINEL));
    }

    #[test]
    fn decode_filters_a_too_long_spotify_candidate() {
        let mut long = spotify_json("sp1", "Long", "Artist", "ISRC1");
        long["info"]["length"] = serde_json::json!(MAX_TRACK_DURATION_MS + 1);
        let decoded = decode_load_result(result(single_result(long.clone())))
            .expect_err("a too-long spotify track is an error");
        assert!(decoded.contains("24:00:00"), "message was: {decoded}");
        // A too-long Spotify candidate is dropped from a playlist but the
        // short candidate is still queued.
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Mix", "selectedTrack": 0 },
                "tracks": [
                    long.clone(),
                    spotify_json("sp2", "Short", "Artist", "ISRC2")
                ],
                "pluginInfo": {}
            }
        });
        let decoded = decode_load_result(result(value)).expect("decodes");
        assert_eq!(decoded.skipped_too_long, 1);
        assert_eq!(decoded.spotify_candidates().len(), 1);
    }

    #[test]
    fn decode_empty_is_a_user_facing_error() {
        let value = serde_json::json!({ "loadType": "empty", "data": null });
        assert!(
            decode_load_result(result(value))
                .expect_err("empty is an error")
                .contains("No results")
        );
    }

    #[test]
    fn unknown_artist_placeholders_are_not_displayed() {
        // A real artist is shown (trimmed).
        assert_eq!(display_author("Rick Astley"), Some("Rick Astley"));
        assert_eq!(display_author("  Rick Astley "), Some("Rick Astley"));
        // Missing/placeholder artists are dropped so no `by unknown` is shown.
        assert_eq!(display_author(""), None);
        assert_eq!(display_author("   "), None);
        assert_eq!(display_author("unknown"), None);
        assert_eq!(display_author("Unknown"), None);
        assert_eq!(display_author("Unknown Artist"), None);
        assert_eq!(display_author("Unknown artists"), None);
        assert_eq!(display_author("unknown artist(s)"), None);
    }

    #[test]
    fn decode_server_error_passes_the_message_through() {
        let value = serde_json::json!({
            "loadType": "error",
            "data": { "message": "Something exploded", "severity": "fault", "cause": "test" }
        });
        assert!(
            decode_load_result(result(value))
                .expect_err("error is an error")
                .contains("Something exploded")
        );
    }
}
