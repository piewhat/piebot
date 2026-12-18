//! Per-guild music queue state, plus decoding of NodeLink `loadtracks`
//! responses into it.
//!
//! This module is pure logic: no HTTP, no gateway, no I/O. The supervisor
//! owns one [`GuildQueue`] per guild and mutates it only through these
//! methods, so the whole queue lifecycle is unit-testable without a live
//! NodeLink.

use serde::Deserialize;

/// A track as the bot cares about it: the encoded payload (opaque to us —
/// it is forwarded back to NodeLink for resolution and for `loadstream`)
/// plus the display metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedTrack {
    /// The base64-encoded track string, forwarded to NodeLink verbatim.
    pub encoded: String,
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

/// The subset of NodeLink's `loadtracks` response the bot needs.
///
/// NodeLink returns `{loadType, data}` where `data` varies by load type:
///
/// - `track` / `episode`: a single track object
/// - `search`: an array of track objects
/// - `playlist` / `album` / `artist` / `station` / `podcast` / `show`:
///   `{info, tracks: [...]}`
/// - `empty`: no result
/// - `error`: `{exception: {message}}`
#[derive(Debug, Deserialize)]
pub struct LoadResult {
    /// The kind of result (see the module docs for the variants).
    #[serde(rename = "loadType")]
    pub load_type: String,
    /// The payload; shape depends on `load_type`.
    #[serde(default)]
    pub data: serde_json::Value,
}

/// One track object inside a `LoadResult`.
#[derive(Debug, Deserialize)]
struct TrackJson {
    /// The base64-encoded track string.
    encoded: String,
    /// Track metadata.
    info: TrackInfoJson,
}

/// The track metadata the bot displays.
#[derive(Debug, Deserialize)]
struct TrackInfoJson {
    /// The track title.
    title: String,
    /// The track author/uploader.
    author: String,
    /// The track duration in milliseconds.
    length: u64,
}

/// The error payload of an `error` load result: NodeLink nests the
/// message under `exception`.
#[derive(Debug, Deserialize)]
struct LoadErrorJson {
    /// The exception wrapper from NodeLink.
    exception: LoadExceptionJson,
}

/// The exception body of a NodeLink `error` load result.
#[derive(Debug, Deserialize)]
struct LoadExceptionJson {
    /// The human-readable error message from NodeLink.
    message: String,
}

/// Decodes a `loadtracks` response body into the tracks to enqueue.
///
/// Returns `Err(message)` for `empty` results and NodeLink `error` results;
/// the message is suitable to show the user verbatim.
pub fn decode_load_result(body: &serde_json::Value) -> Result<Vec<QueuedTrack>, String> {
    let result: LoadResult = serde_json::from_value(body.clone())
        .map_err(|err| format!("Unexpected response from the music server: {err}"))?;

    match result.load_type.as_str() {
        "track" | "episode" => {
            let track: TrackJson = serde_json::from_value(result.data)
                .map_err(|err| format!("Unexpected track in the response: {err}"))?;
            Ok(vec![QueuedTrack {
                encoded: track.encoded,
                title: track.info.title,
                author: track.info.author,
                duration_ms: track.info.length,
            }])
        }
        "search" => {
            let tracks: Vec<TrackJson> = serde_json::from_value(result.data)
                .map_err(|err| format!("Unexpected search results: {err}"))?;
            if tracks.is_empty() {
                return Err("No results found.".to_string());
            }
            Ok(tracks
                .into_iter()
                .map(|track| QueuedTrack {
                    encoded: track.encoded,
                    title: track.info.title,
                    author: track.info.author,
                    duration_ms: track.info.length,
                })
                .collect())
        }
        "playlist" | "album" | "artist" | "station" | "podcast" | "show" => {
            let playlist: PlaylistJson = serde_json::from_value(result.data)
                .map_err(|err| format!("Unexpected playlist in the response: {err}"))?;
            Ok(playlist
                .tracks
                .into_iter()
                .map(|track| QueuedTrack {
                    encoded: track.encoded,
                    title: track.info.title,
                    author: track.info.author,
                    duration_ms: track.info.length,
                })
                .collect())
        }
        "empty" => Err("No results found.".to_string()),
        "error" => {
            let err = serde_json::from_value::<LoadErrorJson>(result.data).ok();
            match err {
                Some(err) => Err(err.exception.message),
                None => Err("The music server returned an error.".to_string()),
            }
        }
        other => Err(format!(
            "The music server returned an unknown load type: {other}"
        )),
    }
}

/// The playlist-shaped payload of playlist/album/artist/... load results.
#[derive(Debug, Deserialize)]
struct PlaylistJson {
    /// The playlist's tracks, in order.
    #[serde(default)]
    tracks: Vec<TrackJson>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track(title: &str) -> QueuedTrack {
        QueuedTrack {
            encoded: format!("enc-{title}"),
            title: title.to_string(),
            author: "author".to_string(),
            duration_ms: 60_000,
        }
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

        queue.start(track("a"));
        assert!(!queue.is_empty());
        assert!(queue.is_active());
        assert_eq!(queue.now_playing().map(|t| t.title.as_str()), Some("a"));
        assert!(queue.pending().is_empty());

        queue.push([track("b"), track("c")]);
        assert_eq!(queue.len(), 3);
        assert_eq!(queue.pending().len(), 2);
    }

    #[test]
    fn advance_moves_through_the_queue() {
        let mut queue = GuildQueue::new();
        queue.start(track("a"));
        queue.push([track("b"), track("c")]);

        let next = queue.advance();
        assert_eq!(next.map(|t| t.title), Some("b".to_string()));
        assert_eq!(queue.now_playing().map(|t| t.title.as_str()), Some("b"));
        assert_eq!(queue.len(), 2); // b + c

        queue.advance();
        assert_eq!(queue.now_playing().map(|t| t.title.as_str()), Some("c"));

        // Last track: advance returns None and the queue goes quiet.
        assert!(queue.advance().is_none());
        assert!(queue.now_playing().is_none());
        assert!(queue.is_empty());
        assert!(!queue.is_active());
    }

    #[test]
    fn start_replaces_the_current_track() {
        let mut queue = GuildQueue::new();
        queue.start(track("a"));
        queue.start(track("b"));
        assert_eq!(queue.now_playing().map(|t| t.title.as_str()), Some("b"));
        assert_eq!(queue.len(), 1); // the replaced track is dropped
    }

    #[test]
    fn clear_drops_everything() {
        let mut queue = GuildQueue::new();
        queue.start(track("a"));
        queue.push([track("b"), track("c")]);
        assert_eq!(queue.clear(), 3);
        assert!(queue.is_empty());
        assert_eq!(queue.clear(), 0); // idempotent
    }

    #[test]
    fn requeue_front_inserts_at_the_head() {
        let mut queue = GuildQueue::new();
        queue.start(track("a"));
        queue.push([track("c")]);
        queue.requeue_front(track("b"));
        // The requeued track goes to the front of pending (after now_playing).
        assert_eq!(queue.pending()[0].title, "b");
        assert_eq!(queue.pending()[1].title, "c");
        assert_eq!(queue.len(), 3);
        // Advancing returns the requeued track first.
        let next = queue.advance();
        assert_eq!(next.map(|t| t.title), Some("b".to_string()));
    }

    #[test]
    fn requeue_front_on_empty_queue_starts_next() {
        let mut queue = GuildQueue::new();
        queue.requeue_front(track("x"));
        assert!(queue.now_playing().is_none());
        assert_eq!(queue.pending()[0].title, "x");
        assert_eq!(queue.len(), 1);
    }

    #[test]
    fn decode_single_track() {
        let body = serde_json::json!({
            "loadType": "track",
            "data": {
                "encoded": "abc123",
                "info": {"title": "Song", "author": "Artist", "length": 210_000}
            }
        });
        let tracks = decode_load_result(&body).expect("decodes");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].title, "Song");
        assert_eq!(tracks[0].author, "Artist");
        assert_eq!(tracks[0].duration_ms, 210_000);
        assert_eq!(tracks[0].encoded, "abc123");
    }

    #[test]
    fn decode_search_results() {
        let body = serde_json::json!({
            "loadType": "search",
            "data": [
                {"encoded": "a", "info": {"title": "One", "author": "x", "length": 1}},
                {"encoded": "b", "info": {"title": "Two", "author": "y", "length": 2}}
            ]
        });
        let tracks = decode_load_result(&body).expect("decodes");
        assert_eq!(tracks.len(), 2);
        assert_eq!(tracks[0].title, "One");
        assert_eq!(tracks[1].title, "Two");
    }

    #[test]
    fn decode_playlist() {
        let body = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": {"name": "Mix"},
                "tracks": [
                    {"encoded": "a", "info": {"title": "One", "author": "x", "length": 1}},
                    {"encoded": "b", "info": {"title": "Two", "author": "y", "length": 2}}
                ]
            }
        });
        let tracks = decode_load_result(&body).expect("decodes");
        assert_eq!(tracks.len(), 2);
    }

    #[test]
    fn decode_empty_is_an_error_message() {
        let body = serde_json::json!({"loadType": "empty", "data": null});
        let err = decode_load_result(&body).expect_err("empty is an error");
        assert!(err.contains("No results"));
    }

    #[test]
    fn decode_server_error_passes_the_message_through() {
        let body = serde_json::json!({
            "loadType": "error",
            "data": {"exception": {"message": "Something exploded"}}
        });
        let err = decode_load_result(&body).expect_err("error is an error");
        assert!(err.contains("Something exploded"));
    }

    #[test]
    fn decode_garbage_is_an_error() {
        let body = serde_json::json!({"nonsense": true});
        assert!(decode_load_result(&body).is_err());
    }
}
