//! Per-guild music queue state and the track types it holds.

use std::collections::VecDeque;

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
/// yt-dlp in the prepare task; the lookup response is deliberately not
/// retained because Piebot does not use a player server.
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

/// The tracks decoded from one lookup, plus what the decoder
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
