//! Per-guild music queue state, plus conversion of typed Lavalink track
//! results into queue entries.
//!
//! This module is pure logic: no HTTP, no gateway, no I/O. The supervisor
//! owns one [`GuildQueue`] per guild and mutates it only through these
//! methods, so the whole queue lifecycle is unit-testable without a live
//! Lavalink server.

use lavalink_rs::model::track::{Track, TrackData, TrackLoadData};

/// A track as the bot cares about it. The source-specific identifier is
/// used to request media from the YouTube Source plugin; the encoded
/// Lavalink track is deliberately not retained because Piebot does not use
/// Lavalink's player endpoint.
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

    /// Appends tracks to the end of the queue.
    pub fn push(&mut self, tracks: impl IntoIterator<Item = QueuedTrack>) {
        self.pending.extend(tracks);
    }

    /// Finishes the current track and returns the next one, if any (the
    /// "track end → advance" transition).
    pub fn advance(&mut self) -> Option<QueuedTrack> {
        self.now_playing = None;
        if self.pending.is_empty() {
            None
        } else {
            let next = self.pending.remove(0);
            self.now_playing = Some(next.clone());
            Some(next)
        }
    }

    /// Drops the current track and all queued tracks (the `!stop` action).
    /// Returns the number of tracks dropped, for the reply message.
    pub fn clear(&mut self) -> usize {
        let dropped = self.pending.len() + usize::from(self.now_playing.is_some());
        self.now_playing = None;
        self.pending.clear();
        dropped
    }

    /// Requeues a track that failed to start at the front of the pending
    /// queue (after the current track, if any). Used when a track ends
    /// with no successor or a skip fails to advance the queue.
    pub fn requeue_front(&mut self, track: QueuedTrack) {
        self.pending.insert(0, track);
    }

    /// Returns a failed-to-start current track to the front of the pending
    /// queue so it can be retried later without falsely displaying it as
    /// currently playing.
    pub fn retry_front(&mut self, track: QueuedTrack) {
        self.now_playing = None;
        self.pending.insert(0, track);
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

/// Converts a typed Lavalink v4 load result into the tracks Piebot queues.
///
/// Lavalink v4 separates the result kind (`load_type`) from its payload.
/// Track, search, and playlist results are supported; an empty result or
/// server-side extraction error is returned as a user-facing message.
pub fn decode_load_result(result: Track) -> Result<Vec<QueuedTrack>, String> {
    let Some(data) = result.data else {
        return match result.load_type {
            lavalink_rs::model::track::TrackLoadType::Empty => {
                Err("No results found.".to_string())
            }
            _ => Err("The music server returned no track data.".to_string()),
        };
    };

    let tracks = match data {
        TrackLoadData::Track(track) => vec![track],
        TrackLoadData::Search(tracks) => tracks,
        TrackLoadData::Playlist(playlist) => playlist.tracks,
        TrackLoadData::Error(error) => return Err(error.message),
    };

    if tracks.is_empty() {
        return Err("No results found.".to_string());
    }

    Ok(tracks.into_iter().map(queued_track).collect())
}

fn queued_track(track: TrackData) -> QueuedTrack {
    QueuedTrack {
        identifier: track.info.identifier,
        source_name: track.info.source_name,
        title: track.info.title,
        author: track.info.author,
        duration_ms: track.info.length,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(value: serde_json::Value) -> Track {
        serde_json::from_value(value).expect("valid Lavalink track response")
    }

    fn track_json(identifier: &str, title: &str, author: &str, length: u64) -> serde_json::Value {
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
                "uri": format!("https://www.youtube.com/watch?v={identifier}"),
                "artworkUrl": null,
                "isrc": null,
                "sourceName": "youtube"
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

        queue.push([queued_track_from_test("b"), queued_track_from_test("c")]);
        assert_eq!(queue.len(), 3);
        assert_eq!(queue.pending().len(), 2);
    }

    fn queued_track_from_test(title: &str) -> QueuedTrack {
        QueuedTrack {
            identifier: title.to_string(),
            source_name: "youtube".to_string(),
            title: title.to_string(),
            author: "author".to_string(),
            duration_ms: 60_000,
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
    fn requeue_front_inserts_at_the_head() {
        let mut queue = GuildQueue::new();
        queue.start(queued_track_from_test("a"));
        queue.push([queued_track_from_test("c")]);
        queue.requeue_front(queued_track_from_test("b"));
        assert_eq!(queue.pending()[0].title, "b");
        assert_eq!(queue.pending()[1].title, "c");
        assert_eq!(queue.len(), 3);
        assert_eq!(queue.advance().map(|t| t.title), Some("b".to_string()));
    }

    #[test]
    fn retry_front_clears_current_and_keeps_pending_order() {
        let mut queue = GuildQueue::new();
        queue.start(queued_track_from_test("failed"));
        queue.push([queued_track_from_test("next")]);
        queue.retry_front(queued_track_from_test("failed"));
        assert!(queue.now_playing().is_none());
        assert_eq!(queue.pending()[0].title, "failed");
        assert_eq!(queue.pending()[1].title, "next");
    }

    #[test]
    fn requeue_front_on_empty_queue_starts_next() {
        let mut queue = GuildQueue::new();
        queue.requeue_front(queued_track_from_test("x"));
        assert!(queue.now_playing().is_none());
        assert_eq!(queue.pending()[0].title, "x");
        assert_eq!(queue.len(), 1);
    }

    #[test]
    fn decode_single_track_keeps_source_identifier() {
        let tracks = decode_load_result(result(single_result(track_json(
            "video123", "Song", "Artist", 210_000,
        ))))
        .expect("decodes");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].identifier, "video123");
        assert_eq!(tracks[0].source_name, "youtube");
        assert_eq!(tracks[0].title, "Song");
        assert_eq!(tracks[0].author, "Artist");
        assert_eq!(tracks[0].duration_ms, 210_000);
    }

    #[test]
    fn decode_search_results_preserves_order() {
        let value = serde_json::json!({
            "loadType": "search",
            "data": [
                track_json("a", "One", "x", 1),
                track_json("b", "Two", "y", 2)
            ]
        });
        let tracks = decode_load_result(result(value)).expect("decodes");
        assert_eq!(tracks.len(), 2);
        assert_eq!(tracks[0].title, "One");
        assert_eq!(tracks[1].title, "Two");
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
        let tracks = decode_load_result(result(value)).expect("decodes");
        assert_eq!(tracks.len(), 2);
        assert_eq!(tracks[0].identifier, "a");
        assert_eq!(tracks[1].identifier, "b");
    }

    #[test]
    fn decode_empty_is_a_user_facing_error() {
        let value = serde_json::json!({ "loadType": "empty", "data": null });
        assert!(decode_load_result(result(value))
            .expect_err("empty is an error")
            .contains("No results"));
    }

    #[test]
    fn decode_server_error_passes_the_message_through() {
        let value = serde_json::json!({
            "loadType": "error",
            "data": { "message": "Something exploded", "severity": "fault", "cause": "test" }
        });
        assert!(decode_load_result(result(value))
            .expect_err("error is an error")
            .contains("Something exploded"));
    }
}
