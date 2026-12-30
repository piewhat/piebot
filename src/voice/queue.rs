//! Per-guild music queue state, plus conversion of typed Lavalink track
//! results into queue entries.
//!
//! This module is pure logic: no HTTP, no gateway, no I/O. The supervisor
//! owns one [`GuildQueue`] per guild and mutates it only through these
//! methods, so the whole queue lifecycle is unit-testable without a live
//! Lavalink server.

use std::collections::VecDeque;

use lavalink_rs::model::track::{Track, TrackData, TrackLoadData};

/// The most tracks a guild queue may hold behind the current track. A
/// playlist load returns an unbounded list, so the queue caps what it accepts
/// instead of trusting the upstream result size.
pub const MAX_PENDING: usize = 500;
/// The most tracks taken from one playlist load result; the rest are dropped
/// rather than silently ballooning a single `!play` into hundreds of tracks.
pub const MAX_PLAYLIST_TRACKS: usize = 100;
/// The only source this playback adapter can stream: the YouTube video id is
/// resolved to a direct media URL with yt-dlp. Other Lavalink sources are
/// rejected when the load result is decoded, not left to fail at playback.
pub const SUPPORTED_SOURCE: &str = "youtube";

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
    /// The track duration in milliseconds (0 for live streams).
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

/// The per-guild music state: the track currently playing (if any) and the
/// tracks queued behind it.
#[derive(Debug, Default)]
pub struct GuildQueue {
    /// The track currently playing, if any.
    now_playing: Option<QueuedTrack>,
    /// Tracks waiting behind `now_playing`, in queue order.
    pending: Vec<QueuedTrack>,
}

impl GuildQueue {
    /// Creates an empty queue.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The track currently playing, if any.
    #[must_use]
    pub fn now_playing(&self) -> Option<&QueuedTrack> {
        self.now_playing.as_ref()
    }

    /// The queued tracks, in queue order (not including the current one).
    #[must_use]
    pub fn pending(&self) -> &[QueuedTrack] {
        &self.pending
    }

    /// Whether anything is playing or queued.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.now_playing.is_some() || !self.pending.is_empty()
    }

    /// Whether the queue has nothing left at all (nothing playing, nothing
    /// pending).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.now_playing.is_none() && self.pending.is_empty()
    }

    /// Starts `track` as the current track, replacing whatever was playing
    /// (the replaced track is dropped, not requeued).
    pub fn start(&mut self, track: QueuedTrack) {
        self.now_playing = Some(track);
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

    /// Clears the current track without touching the pending queue (the
    /// current track ended or failed to start).
    pub fn clear_current(&mut self) {
        self.now_playing = None;
    }

    /// Puts `track` back at the front of the queue. Used when a track could
    /// not be started for a reason that says nothing about the track itself
    /// (a broken yt-dlp or a network failure): the track must not be dropped,
    /// and it must keep its place ahead of the tracks queued behind it.
    pub fn requeue_front(&mut self, track: QueuedTrack) {
        self.pending.insert(0, track);
    }

    /// Removes every pending track, in queue order, leaving the current track
    /// untouched. Used to hold the queue aside while a fresh `!play` is
    /// started ahead of it (a channel move with a pending play).
    pub fn drain_pending(&mut self) -> Vec<QueuedTrack> {
        std::mem::take(&mut self.pending)
    }

    /// Removes and returns the front pending track without marking it as
    /// currently playing, so a caller that must do async work before the track
    /// actually plays does not display (or pin) a track it has not started.
    pub fn take_next(&mut self) -> Option<QueuedTrack> {
        if self.pending.is_empty() {
            None
        } else {
            Some(self.pending.remove(0))
        }
    }

    /// Finishes the current track and returns the next one, if any (the
    /// "track end → advance" transition).
    //
    // The supervisor starts tracks asynchronously, so it uses `take_next`,
    // `start` and `clear_current` instead of marking a track current before it
    // actually plays; only the tests use this composite.
    #[cfg(test)]
    pub fn advance(&mut self) -> Option<QueuedTrack> {
        self.clear_current();
        let next = self.take_next()?;
        self.now_playing = Some(next.clone());
        Some(next)
    }

    /// Drops the current track and all queued tracks (the `!stop` action).
    /// Returns the number of tracks dropped, for the reply message.
    pub fn clear(&mut self) -> usize {
        let dropped = self.pending.len() + usize::from(self.now_playing.is_some());
        self.now_playing = None;
        self.pending.clear();
        dropped
    }

    /// The total number of tracks (current + pending).
    //
    // Only the tests call this today; it is the natural companion to
    // `clear`/`push` and keeps the queue API complete.
    #[cfg(test)]
    #[must_use]
    pub fn len(&self) -> usize {
        self.pending.len() + usize::from(self.now_playing.is_some())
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
    /// The playable tracks, in queue order.
    pub tracks: Vec<QueuedTrack>,
    /// Playlist entries beyond [`MAX_PLAYLIST_TRACKS`], not decoded.
    pub truncated: usize,
    /// Live streams dropped from the result (this playback path downloads a
    /// finite track; a live stream never ends and cannot be ranged-fetched).
    pub skipped_live: usize,
}

/// Converts a typed Lavalink v4 load result into the tracks Piebot queues.
///
/// Lavalink v4 separates the result kind (`load_type`) from its payload.
/// Track, search, and playlist results are supported; an empty result or
/// server-side extraction error is returned as a user-facing message.
///
/// A search only queues its top match: `!play <text>` is a request for one
/// song, not for the whole search result list. A playlist queues at most
/// [`MAX_PLAYLIST_TRACKS`] tracks, since a single `!play` should not enqueue
/// an arbitrarily large list; the number left out is reported on the
/// returned [`DecodedTracks`] so the reply can mention it.
///
/// Only YouTube tracks can be streamed (their video id is resolved with
/// yt-dlp), so other sources are filtered out here, and live streams are
/// dropped because this path fetches a finite media file. A result containing
/// only unsupported or live tracks is an error rather than a queue entry that
/// fails at playback time.
pub fn decode_load_result(result: Track) -> Result<DecodedTracks, String> {
    let Some(data) = result.data else {
        return match result.load_type {
            lavalink_rs::model::track::TrackLoadType::Empty => Err("No results found.".to_string()),
            _ => Err("The music server returned no track data.".to_string()),
        };
    };

    let mut truncated = 0;
    let tracks: Vec<TrackData> = match data {
        TrackLoadData::Track(track) => vec![track],
        TrackLoadData::Search(tracks) => tracks.into_iter().take(1).collect(),
        TrackLoadData::Playlist(playlist) => {
            let mut tracks = playlist.tracks;
            if tracks.len() > MAX_PLAYLIST_TRACKS {
                truncated = tracks.len() - MAX_PLAYLIST_TRACKS;
                tracks.truncate(MAX_PLAYLIST_TRACKS);
            }
            tracks
        }
        TrackLoadData::Error(error) => return Err(error.message),
    };

    if tracks.is_empty() {
        return Err("No results found.".to_string());
    }

    let mut supported = Vec::new();
    let mut unsupported = Vec::new();
    let mut live = Vec::new();
    for track in tracks {
        if !is_supported_source(&track.info.source_name) {
            unsupported.push(track);
        } else if track.info.is_stream {
            live.push(track);
        } else {
            supported.push(track);
        }
    }

    if supported.is_empty() {
        let mut reasons = Vec::new();
        if !unsupported.is_empty() {
            reasons.push(unsupported_source_message(&unsupported));
        }
        if !live.is_empty() {
            reasons.push(live_stream_message(&live));
        }
        return Err(reasons.join(" "));
    }

    Ok(DecodedTracks {
        tracks: supported.into_iter().map(queued_track).collect(),
        truncated,
        skipped_live: live.len(),
    })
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
        duration_ms: track.info.length,
        requester: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(value: serde_json::Value) -> Track {
        serde_json::from_value(value).expect("valid Lavalink track response")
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
    fn queue_start_and_pending() {
        let mut queue = GuildQueue::new();
        assert!(queue.is_empty());
        assert!(!queue.is_active());

        queue.start(queued_track_from_test("a"));
        assert!(!queue.is_empty());
        assert!(queue.is_active());
        assert_eq!(queue.now_playing().map(|t| t.title.as_str()), Some("a"));
        assert!(queue.pending().is_empty());

        let outcome = queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);
        assert_eq!(
            outcome,
            PushOutcome {
                accepted: 2,
                dropped: 0
            }
        );
        assert_eq!(queue.len(), 3);
        assert_eq!(queue.pending().len(), 2);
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
    fn advance_moves_through_the_queue() {
        let mut queue = GuildQueue::new();
        queue.start(queued_track_from_test("a"));
        queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);

        let next = queue.advance();
        assert_eq!(next.map(|t| t.title), Some("b".to_string()));
        assert_eq!(queue.now_playing().map(|t| t.title.as_str()), Some("b"));
        assert_eq!(queue.len(), 2);

        queue.advance();
        assert_eq!(queue.now_playing().map(|t| t.title.as_str()), Some("c"));
        assert!(queue.advance().is_none());
        assert!(queue.is_empty());
        assert!(!queue.is_active());
    }

    #[test]
    fn drain_pending_returns_the_queue_and_leaves_the_current_track() {
        let mut queue = GuildQueue::new();
        queue.start(queued_track_from_test("a"));
        queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);
        let drained: Vec<String> = queue.drain_pending().into_iter().map(|t| t.title).collect();
        assert_eq!(drained, ["b", "c"]);
        assert!(queue.pending().is_empty());
        // The current track is untouched.
        assert_eq!(queue.now_playing().map(|t| t.title.as_str()), Some("a"));
        // Draining an empty queue is harmless.
        assert!(queue.drain_pending().is_empty());
    }

    #[test]
    fn start_replaces_the_current_track() {
        let mut queue = GuildQueue::new();
        queue.start(queued_track_from_test("a"));
        queue.start(queued_track_from_test("b"));
        assert_eq!(queue.now_playing().map(|t| t.title.as_str()), Some("b"));
        assert_eq!(queue.len(), 1);
    }

    #[test]
    fn clear_drops_everything() {
        let mut queue = GuildQueue::new();
        queue.start(queued_track_from_test("a"));
        queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);
        assert_eq!(queue.clear(), 3);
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
    fn take_next_does_not_mark_the_track_as_playing() {
        let mut queue = GuildQueue::new();
        queue.start(queued_track_from_test("playing"));
        queue.push([queued_track_from_test("a"), queued_track_from_test("b")]);
        assert_eq!(queue.take_next().map(|t| t.title), Some("a".to_string()));
        assert_eq!(
            queue.now_playing().map(|t| t.title.as_str()),
            Some("playing")
        );
        assert_eq!(queue.pending().len(), 1);
        assert_eq!(queue.take_next().map(|t| t.title), Some("b".to_string()));
        assert!(queue.take_next().is_none());
    }

    #[test]
    fn requeue_front_keeps_the_track_ahead_of_the_queue() {
        let mut queue = GuildQueue::new();
        queue.start(queued_track_from_test("a"));
        queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);
        let next = queue.take_next().expect("takes b");
        queue.clear_current();
        queue.requeue_front(next);
        assert!(queue.now_playing().is_none());
        let titles: Vec<&str> = queue.pending().iter().map(|t| t.title.as_str()).collect();
        assert_eq!(titles, ["b", "c"]);
        assert_eq!(queue.len(), 2);
    }

    #[test]
    fn clear_current_keeps_pending_tracks() {
        let mut queue = GuildQueue::new();
        queue.start(queued_track_from_test("a"));
        queue.push([queued_track_from_test("b")]);
        queue.clear_current();
        assert!(queue.now_playing().is_none());
        assert_eq!(queue.pending()[0].title, "b");
        assert!(queue.is_active());
    }

    #[test]
    fn decode_single_track_keeps_source_identifier() {
        let decoded = decode_load_result(result(single_result(track_json(
            "video123", "Song", "Artist", 210_000,
        ))))
        .expect("decodes");
        assert_eq!(decoded.truncated, 0);
        assert_eq!(decoded.skipped_live, 0);
        let tracks = decoded.tracks;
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
        assert_eq!(decoded.tracks.len(), 1);
        assert_eq!(decoded.skipped_live, 1);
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
        let tracks = decode_load_result(result(value)).expect("decodes").tracks;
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
        let tracks = decode_load_result(result(value)).expect("decodes").tracks;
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
        let tracks = decode_load_result(result(value)).expect("decodes").tracks;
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
    fn decode_playlist_is_capped_at_max_playlist_tracks() {
        let extra = 5;
        let tracks: Vec<_> = (0..MAX_PLAYLIST_TRACKS + extra)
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
        assert_eq!(decoded.tracks.len(), MAX_PLAYLIST_TRACKS);
        assert_eq!(decoded.truncated, extra);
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
