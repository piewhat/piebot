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

/// Where a queued track's audio comes from.
///
/// A YouTube track is ready to download with yt-dlp. A Spotify track carries
/// the Spotify id and ISRC the YouTube search needs: it is matched to a
/// YouTube video id lazily, in the prepare task just before it plays (see
/// [`crate::voice::resolve`]), so queueing a playlist never searches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrackSource {
    /// A ready-to-stream YouTube track, identified by its video id.
    YouTube {
        /// The YouTube video id yt-dlp resolves to a media stream.
        video_id: String,
    },
    /// A Spotify track awaiting its YouTube mirror. The metadata the search
    /// needs (title, author, duration) lives on the [`QueuedTrack`].
    Spotify {
        /// The Spotify track id: the search memo key.
        track_id: String,
        /// The track's ISRC, when the source reported one.
        isrc: Option<String>,
    },
}

/// A track as the bot cares about it. The source (a YouTube video id, or a
/// Spotify track id not yet matched) is resolved to a direct media URL with
/// yt-dlp in the prepare task; the encoded Lavalink track is deliberately not
/// retained because Piebot does not use Lavalink's player endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedTrack {
    /// Where the track's audio comes from: a YouTube video id to download, or
    /// a Spotify track to match to one first.
    pub source: TrackSource,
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

impl QueuedTrack {
    /// A stable identity for this track: the YouTube video id, or the Spotify
    /// track id while it is still unmatched. Used to tie a `SourceClosed`
    /// recovery to the track it interrupted. The source prefix keeps a
    /// Spotify id from colliding with a video id.
    #[must_use]
    pub fn identity(&self) -> String {
        match &self.source {
            TrackSource::YouTube { video_id } => format!("youtube:{video_id}"),
            TrackSource::Spotify { track_id, .. } => format!("spotify:{track_id}"),
        }
    }

    /// The YouTube video id this track is fetched from, once it has one: a
    /// Spotify track has no video id until its prepare matches it.
    #[must_use]
    pub fn video_id(&self) -> Option<&str> {
        match &self.source {
            TrackSource::YouTube { video_id } => Some(video_id),
            TrackSource::Spotify { .. } => None,
        }
    }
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

    /// Shuffles the pending tracks in place, returning how many were shuffled.
    ///
    /// The current track is not in this queue (it lives in the playback
    /// state), so it is never touched: only the tracks waiting behind it are
    /// permuted, and a shuffle cannot stop the track that is playing.
    ///
    /// A queue holding fewer than two pending tracks is left as it is and
    /// reports `0`: shuffling one track (or nothing) has no observable effect,
    /// so the caller can tell the user there was nothing to shuffle.
    pub fn shuffle(&mut self) -> usize {
        if self.pending.len() < 2 {
            return 0;
        }
        let mut rng = ShuffleRng::from_entropy();
        fisher_yates(&mut self.pending, |bound| rng.below(bound));
        self.pending.len()
    }
}

/// Shuffles `items` in place with Fisher–Yates, drawing each index from
/// `below(n)` (which must return a value in `0..n`).
///
/// The generator is a closure rather than a concrete RNG so the permutation
/// is unit-testable with a deterministic sequence; [`GuildQueue::shuffle`]
/// passes the process-entropy [`ShuffleRng`]. Fisher–Yates (rather than a
/// random sort key) gives every permutation the same probability in one pass.
fn fisher_yates<T>(items: &mut [T], mut below: impl FnMut(usize) -> usize) {
    for i in (1..items.len()).rev() {
        let j = below(i + 1);
        items.swap(i, j);
    }
}

/// A tiny splitmix64 generator for the queue shuffle.
///
/// `rand` is not a dependency of this crate, and one shuffle per control tap
/// needs neither cryptographic quality nor a new dependency: splitmix64 is a
/// tiny, well-known generator seeded from
/// [`std::collections::hash_map::RandomState`] (OS entropy per process plus a
/// per-instance counter) mixed with the clock, so repeated shuffles in the
/// same process do not repeat a sequence.
struct ShuffleRng {
    state: u64,
}

impl ShuffleRng {
    /// Seeds a generator from process entropy mixed with the clock.
    fn from_entropy() -> Self {
        use std::hash::{BuildHasher, Hasher};

        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos() as u64);
        hasher.write_u64(nanos);
        let seed = hasher.finish();
        // splitmix64 is well-defined on 0, but an all-zero state is ugly to
        // read in a debugger; the constant is the golden-ratio increment.
        Self {
            state: if seed == 0 {
                0x9E37_79B9_7F4A_7C15
            } else {
                seed
            },
        }
    }

    /// The next 64 bits of the splitmix64 stream.
    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A uniform value in `0..bound`, with rejection sampling so a small
    /// `bound` is not biased by the byte-width of the stream.
    fn below(&mut self, bound: usize) -> usize {
        debug_assert!(bound > 0, "bound must be positive");
        let bound = bound as u64;
        let limit = u64::MAX - (u64::MAX % bound);
        loop {
            let value = self.next_u64();
            if value < limit {
                return (value % bound) as usize;
            }
        }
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
    /// plus the Spotify ones still awaiting their YouTube match.
    pub entries: Vec<QueuedTrack>,
    /// Live streams dropped from the result (this playback path downloads a
    /// finite track; a live stream never ends and cannot be ranged-fetched).
    pub skipped_live: usize,
    /// Tracks dropped from the result because they are longer than
    /// [`MAX_TRACK_DURATION_MS`].
    pub skipped_too_long: usize,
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
/// yt-dlp). Spotify tracks are not rejected and are not searched here: they
/// are queued as [`TrackSource::Spotify`] entries and matched to a YouTube
/// video lazily, just before they play, in the prepare task (see
/// [`crate::voice::resolve`]), since lavasrc only mirrors them in Lavaplayer's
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
            entries.push(spotify_track(track));
        } else {
            entries.push(queued_track(track));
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

/// Builds the queued track for a Spotify source entry: it stays unmatched
/// (no search happens at queue time) and keeps the Spotify id and ISRC the
/// prepare task's match needs.
fn spotify_track(track: TrackData) -> QueuedTrack {
    QueuedTrack {
        source: TrackSource::Spotify {
            track_id: track.info.identifier,
            isrc: track.info.isrc.filter(|isrc| !isrc.trim().is_empty()),
        },
        title: track.info.title,
        author: track.info.author,
        duration_ms: known_duration(track.info.length),
        requester: None,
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
        source: TrackSource::YouTube {
            video_id: track.info.identifier,
        },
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

    fn decoded_tracks(decoded: DecodedTracks) -> Vec<QueuedTrack> {
        decoded.entries
    }

    /// The unmatched Spotify source for `track_id`.
    fn spotify_source(track_id: &str, isrc: Option<&str>) -> TrackSource {
        TrackSource::Spotify {
            track_id: track_id.to_string(),
            isrc: isrc.map(str::to_string),
        }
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
            source: TrackSource::YouTube {
                video_id: title.to_string(),
            },
            title: title.to_string(),
            author: "author".to_string(),
            duration_ms: 60_000,
            requester: None,
        }
    }

    fn youtube_id(track: &QueuedTrack) -> Option<&str> {
        track.video_id()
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
    fn fisher_yates_permutes_every_element_for_any_index_sequence() {
        // A deterministic index stream: the generator is injected, so the
        // permutation is reproducible and the assertion is about the shuffle
        // (a permutation of the same elements), not about randomness.
        let mut items: Vec<u32> = (0..8).collect();
        let draws = [0usize, 1, 0, 2, 1, 0, 0, 0];
        let mut next = 0usize;
        fisher_yates(&mut items, |bound| {
            let draw = draws[next % draws.len()] % bound;
            next += 1;
            draw
        });
        assert_eq!(items.len(), 8, "shuffle must not add or drop elements");
        let mut sorted = items.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, (0..8).collect::<Vec<u32>>());
    }

    #[test]
    fn shuffle_reorders_a_multi_track_queue_and_leaves_the_current_track_alone() {
        let mut queue = GuildQueue::new();
        // The current track lives in the playback state, not the queue: only
        // the pending tracks are shuffled.
        let titles: Vec<String> = (0..24).map(|i| format!("t{i}")).collect();
        queue.push(titles.iter().map(|t| queued_track_from_test(t)));
        let before: Vec<String> = queue.pending().iter().map(|t| t.title.clone()).collect();

        assert_eq!(queue.shuffle(), 24);
        let after: Vec<String> = queue.pending().iter().map(|t| t.title.clone()).collect();
        assert_eq!(after.len(), before.len());
        let mut sorted = after.clone();
        sorted.sort();
        let mut expected = before.clone();
        expected.sort();
        assert_eq!(sorted, expected, "shuffle must permute the same tracks");
        // A 24-element shuffle landing back in the original order has
        // probability 1/24! — effectively impossible.
        assert_ne!(after, before, "a 24-track queue must be reordered");
    }

    #[test]
    fn shuffle_is_a_noop_for_fewer_than_two_pending_tracks() {
        let mut queue = GuildQueue::new();
        assert_eq!(queue.shuffle(), 0, "an empty queue has nothing to shuffle");

        queue.push([queued_track_from_test("only")]);
        assert_eq!(queue.shuffle(), 0, "one track cannot be reordered");
        let titles: Vec<&str> = queue.pending().iter().map(|t| t.title.as_str()).collect();
        assert_eq!(titles, ["only"]);
    }

    #[test]
    fn shuffle_rng_stays_within_the_requested_bound() {
        let mut rng = ShuffleRng::from_entropy();
        for bound in [1usize, 2, 3, 7, 64] {
            for _ in 0..100 {
                assert!(rng.below(bound) < bound);
            }
        }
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
        let tracks = decoded_tracks(decoded);
        assert_eq!(tracks.len(), 1);
        assert_eq!(youtube_id(&tracks[0]), Some("video123"));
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
        let tracks = decoded_tracks(decode_load_result(result(value)).expect("decodes"));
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
        let tracks = decoded_tracks(decode_load_result(result(value)).expect("decodes"));
        assert_eq!(tracks.len(), 2);
        assert_eq!(youtube_id(&tracks[0]), Some("a"));
        assert_eq!(youtube_id(&tracks[1]), Some("b"));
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
        let tracks = decoded_tracks(decode_load_result(result(value)).expect("decodes"));
        assert_eq!(tracks.len(), 2);
        assert_eq!(youtube_id(&tracks[0]), Some("a"));
        assert_eq!(youtube_id(&tracks[1]), Some("b"));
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
    fn decode_spotify_single_becomes_an_unmatched_spotify_track_with_its_isrc() {
        let value = single_result(spotify_json("sp1", "Song", "Artist", "US-RC1-76-07839"));
        let decoded = decode_load_result(result(value)).expect("decodes");
        assert_eq!(decoded.entries.len(), 1);
        let track = &decoded.entries[0];
        assert_eq!(
            track.source,
            TrackSource::Spotify {
                track_id: "sp1".to_string(),
                isrc: Some("US-RC1-76-07839".to_string()),
            }
        );
        assert_eq!(track.title, "Song");
        assert_eq!(track.author, "Artist");
        assert_eq!(track.duration_ms, 180_000);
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
        let tracks = decoded_tracks(decoded);
        assert_eq!(tracks.len(), 3);
        // The Spotify entries stay queued, unmatched, with their metadata;
        // the YouTube entry keeps its video id.
        assert_eq!(tracks[0].source, spotify_source("sp1", Some("ISRC1")));
        assert_eq!(tracks[0].title, "One");
        assert_eq!(youtube_id(&tracks[1]), Some("y1"));
        assert_eq!(tracks[2].source, spotify_source("sp2", Some("ISRC2")));
    }

    #[test]
    fn decode_queues_every_spotify_entry_without_matching_it() {
        // A big Spotify playlist is queued in full, every entry unmatched and
        // carrying its own metadata: no entry is dropped for lacking a match
        // and nothing searches at decode time.
        let count = 1_000;
        let tracks: Vec<_> = (0..count)
            .map(|i| spotify_json(&format!("sp{i}"), &format!("Song {i}"), "Artist", "ISRC"))
            .collect();
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Big Spotify", "selectedTrack": 0 },
                "tracks": tracks,
                "pluginInfo": {}
            }
        });
        let decoded = decode_load_result(result(value)).expect("decodes");
        assert_eq!(decoded.entries.len(), count);
        assert!(
            decoded
                .entries
                .iter()
                .all(|track| matches!(track.source, TrackSource::Spotify { .. })),
            "every entry stays an unmatched Spotify track"
        );
        assert_eq!(decoded.entries[0].title, "Song 0");
        assert_eq!(decoded.entries[count - 1].title, "Song 999");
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
        assert_eq!(decoded.entries[0].source, spotify_source("sp1", None));
        let blank_isrc = single_result(spotify_json("sp2", "Song", "Artist", "  "));
        let decoded = decode_load_result(result(blank_isrc)).expect("decodes");
        assert_eq!(decoded.entries[0].source, spotify_source("sp2", None));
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
        assert!(decoded.entries.iter().all(|track| track.duration_ms == 0));
    }

    #[test]
    fn decode_sentinel_duration_is_not_rejected_for_a_single_track() {
        let unknown = track_json("u1", "Unknown Length", "Artist", UNKNOWN_DURATION_SENTINEL);
        let decoded = decode_load_result(result(single_result(unknown))).expect("decodes");
        assert_eq!(decoded.skipped_too_long, 0);
        assert_eq!(decoded_tracks(decoded)[0].duration_ms, 0);
    }

    #[test]
    fn decode_spotify_track_with_the_sentinel_duration_has_none() {
        let mut unknown = spotify_json("sp1", "Song", "Artist", "ISRC1");
        unknown["info"]["length"] = serde_json::json!(UNKNOWN_DURATION_SENTINEL);
        let decoded = decode_load_result(result(single_result(unknown))).expect("decodes");
        assert_eq!(decoded.skipped_too_long, 0);
        assert_eq!(decoded.entries.len(), 1);
        assert_eq!(decoded.entries[0].duration_ms, 0);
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
        assert_eq!(decoded.entries.len(), 1);
        assert_eq!(
            decoded.entries[0].source,
            spotify_source("sp2", Some("ISRC2"))
        );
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
