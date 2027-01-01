//! One guild's voice state and the pure decisions made from it.
//!
//! [`GuildState`] is owned by that guild's actor task, so no lock is ever held
//! across an `.await`. It holds the live session, the pending join, the
//! playback slot (idle / preparing / playing / paused), the queue, the volume
//! and the now-playing bookkeeping. The free functions at the bottom are the
//! pure rules the actor applies to it (the voice-presence gate, the blast
//! volume overlay, which channel a note belongs in), kept pure so they are
//! unit-testable without a live session.

use std::sync::Arc;

use fluxer_neptunium::model::{
    channel::message::embed::RichEmbed,
    guild::Emoji,
    id::{
        Id,
        marker::{ChannelMarker, MessageMarker},
    },
};
use tokio::sync::oneshot;
use tokio::task::AbortHandle;

use super::commands::PendingPlay;
use super::connection::{ActiveSession, PendingJoin};
use crate::voice::{
    ffmpeg::{
        BLAST_VOLUME_PERCENT, DEFAULT_VOLUME_PERCENT, MAX_VOLUME_PERCENT, PlaybackControl,
        PlaybackSpec,
    },
    now_playing::{self, ControlAction, NowPlayingMessage, NowPlayingView},
    queue::{GuildQueue, QueuedTrack, TrackHistory},
    ytdlp::{MediaCache, MediaSource},
};

/// How many queued tracks may fail to start in a row before the actor stops
/// trying and leaves the rest pending. One bad track must not stall the queue,
/// but a broken media path must not hammer yt-dlp for every queued track
/// either.
pub(super) const MAX_CONSECUTIVE_START_FAILURES: usize = 3;

/// A track preparation running off the actor: the track is waiting for its
/// media stream to be resolved and downloaded, and the actor is free to
/// answer commands meanwhile.
pub(super) struct Preparing {
    /// The generation this prepare was spawned for.
    pub(super) generation: u64,
    /// The track being prepared.
    pub(super) track: QueuedTrack,
    /// Where in the track the decode starts (0 for a fresh start, the current
    /// position for a retry whose media file disappeared or whose stream was
    /// interrupted).
    pub(super) spec: PlaybackSpec,
    /// Whether this prepare is the retry of an interrupted track (carried into
    /// the new [`ActiveTrack`] so a second interruption advances the queue).
    pub(super) retried: bool,
    /// Whether the started track should come up paused (a `SourceClosed`
    /// recovery of a track the user had paused).
    pub(super) paused: bool,
    /// Aborted by `!skip`, `!stop`, `!leave`, or a newer start.
    pub(super) abort: AbortHandle,
}

/// What a finished `!play` lookup resolved to: the tracks to queue plus the
/// notes the reply should carry (skipped live/long tracks). The requester is
/// already stamped on every track.
pub(super) struct LookupTracks {
    /// The tracks to queue, in load order.
    pub(super) tracks: Vec<QueuedTrack>,
    /// The notes appended to the queue reply.
    pub(super) notes: String,
    /// The playlist's name when the result was a playlist (used by the
    /// queue reply: "Queued N tracks from <name>."). `None` for a single
    /// track or a search.
    pub(super) playlist: Option<String>,
}

/// A `!play` lookup running off the actor: the track lookup is in flight and
/// the actor is free to answer `!skip`/`!stop`/`!leave` meanwhile. The result
/// comes back as [`GuildCommand::LookupDone`] and is applied by
/// [`GuildActor::handle_lookup_done`].
///
/// [`GuildCommand::LookupDone`]: super::commands::GuildCommand::LookupDone
/// [`GuildActor::handle_lookup_done`]: super::actor::GuildActor::handle_lookup_done
pub(super) struct Lookup {
    /// The generation this lookup was spawned for.
    pub(super) generation: u64,
    /// The configured command prefix of the `!play` that asked, interpolated
    /// into the cancel/supersede reply.
    pub(super) prefix: String,
    /// Where to send the reply once the resolved tracks have been queued (or
    /// the lookup is cancelled or fails).
    pub(super) reply: oneshot::Sender<String>,
    /// Tracks held aside while this lookup runs: a channel move with a pending
    /// `!play` drains the queue so the requested track starts immediately, and
    /// puts the held tracks back behind it once the lookup resolves (or when
    /// it is cancelled).
    pub(super) held: Vec<QueuedTrack>,
    /// Aborted by `!skip`, `!stop`, `!leave`, a room loss, or a newer
    /// `!play`.
    pub(super) abort: AbortHandle,
}

/// A track that has its media file and a live decoder: the shared core of the
/// `Playing` and `Paused` playback states.
///
/// The [`MediaFile`] is owned here, so the temp file lives exactly as long as
/// the track is current: pause/resume/volume/restart keep it, and dropping
/// this struct (track end, skip, stop, leave, room loss) deletes it.
///
/// [`MediaFile`]: crate::voice::ytdlp::MediaFile
pub(super) struct ActiveTrack {
    /// The generation the pump reports under.
    pub(super) generation: u64,
    /// The track being played.
    pub(super) track: QueuedTrack,
    /// The downloaded temp file (or the chunked stream's temp file), kept
    /// across pause/resume/volume; a File is also kept across restart.
    pub(super) media: MediaSource,
    /// Pause flag, volume, and position shared with the pump task.
    pub(super) control: Arc<PlaybackControl>,
    /// The running decode task; aborted when the track is replaced or stopped.
    pub(super) pump: AbortHandle,
    /// Whether an interruption has already been retried for this track.
    pub(super) retried: bool,
}

/// What this guild is playing: the single source of truth for the current
/// track. The variants are mutually exclusive, so a track can never be both
/// "preparing" and "playing", or both "paused" and "playing".
#[derive(Default)]
pub(super) enum Playback {
    /// Nothing is playing (the silence pump, if a session is live, covers the
    /// gap).
    #[default]
    Idle,
    /// The current track's media is being resolved and downloaded.
    Preparing(Preparing),
    /// The current track is decoding and publishing to LiveKit.
    Playing(ActiveTrack),
    /// The current track is paused: the decoder and its temp file are kept,
    /// and the pump publishes silence until resumed.
    Paused(ActiveTrack),
}

impl Playback {
    /// The current track, in any non-idle state.
    pub(super) fn track(&self) -> Option<&QueuedTrack> {
        match self {
            Self::Idle => None,
            Self::Preparing(preparing) => Some(&preparing.track),
            Self::Playing(active) | Self::Paused(active) => Some(&active.track),
        }
    }

    /// The current track if it has actually started (playing or paused), as
    /// opposed to still being prepared. A skip records only a started track
    /// in the history.
    pub(super) fn started_track(&self) -> Option<&QueuedTrack> {
        match self {
            Self::Playing(active) | Self::Paused(active) => Some(&active.track),
            Self::Idle | Self::Preparing(_) => None,
        }
    }

    /// The generation of the in-flight prepare or pump, if any.
    pub(super) fn generation(&self) -> Option<u64> {
        match self {
            Self::Idle => None,
            Self::Preparing(preparing) => Some(preparing.generation),
            Self::Playing(active) | Self::Paused(active) => Some(active.generation),
        }
    }

    /// Whether the current track is paused.
    pub(super) fn is_paused(&self) -> bool {
        matches!(self, Self::Paused(_))
    }

    /// Whether nothing is playing.
    pub(super) fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }
}

/// How a pump task ended, reported back to the guild actor.
pub(super) enum PumpReport {
    /// The track decoded to its end.
    Finished,
    /// The LiveKit source rejected a frame; the session is unusable.
    SourceClosed,
    /// The decode stopped before the track ended (a decoder stall or a read
    /// error); the actor retries once from the current position.
    Interrupted(String),
    /// A genuine decode failure (FFmpeg missing, a dead pipe, a non-zero
    /// exit); retrying would repeat it, so the queue advances.
    Failed(String),
}

/// A guild's playback volume in percent, clamped to `0..=MAX_VOLUME_PERCENT`.
/// A newtype so the guild state's `Default` is 100% rather than 0%.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GuildVolume(u8);

impl Default for GuildVolume {
    fn default() -> Self {
        Self(DEFAULT_VOLUME_PERCENT)
    }
}

impl GuildVolume {
    /// The volume in percent.
    pub(super) const fn percent(self) -> u8 {
        self.0
    }

    /// A volume clamped to the decoder's supported range.
    pub(super) fn clamped(percent: u8) -> Self {
        Self(percent.min(MAX_VOLUME_PERCENT))
    }
}

/// A bounded auto-recovery from a closed audio source: the track that was
/// interrupted and where it stopped, so a rejoin can resume it from there.
///
/// One is recorded per interrupted track and only ever one at a time. The
/// record outlives the rejoin's grant (with `pending` cleared) so a second
/// `SourceClosed` for the same track is recognised as a failure instead of
/// looping: a recovery never resets its own bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SourceRecovery {
    /// The identifier of the track the source closed under.
    pub(super) identifier: String,
    /// Where the track stopped, to resume from on the new session.
    pub(super) offset_ms: u64,
    /// Whether the track was paused when its source closed: the recovered
    /// start restores the pause instead of playing a track the user paused.
    pub(super) was_paused: bool,
    /// Whether the rejoin's grant has not arrived yet (the offset is still
    /// owed to the next start). Cleared once the recovered start launches.
    pub(super) pending: bool,
}

/// Where a recovered start resumes from: the offset the track stopped at and
/// whether it was paused there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct RecoveryResume {
    /// Milliseconds into the track to start the decode at.
    pub(super) offset_ms: u64,
    /// Whether the track was paused when its source closed.
    pub(super) paused: bool,
}

/// What a `SourceClosed` report should do, decided from the guild state:
/// try to rejoin and resume, or give up and tell the user.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SourceClosedAction {
    /// Rejoin this channel and resume the track from the captured offset.
    Recover(Id<ChannelMarker>),
    /// Give up (the track already spent its recovery, or there is no channel
    /// to rejoin) and post the note.
    GiveUp,
}

/// Decides whether a `SourceClosed` for `track_identifier` may attempt a
/// recovery. Pure so the bound is unit-testable without a live session: at
/// most one recovery per track, and none when there is no channel to rejoin.
#[must_use]
pub(super) fn source_closed_action(
    recovery: Option<&SourceRecovery>,
    track_identifier: &str,
    channel_id: Option<Id<ChannelMarker>>,
) -> SourceClosedAction {
    let Some(channel_id) = channel_id else {
        return SourceClosedAction::GiveUp;
    };
    match recovery {
        // A recovery was already spent on this track: no second attempt.
        Some(record) if record.identifier == track_identifier => SourceClosedAction::GiveUp,
        _ => SourceClosedAction::Recover(channel_id),
    }
}

/// One guild's session state, owned by that guild's actor task (so no lock
/// is ever held across an `.await`).
#[derive(Default)]
pub(super) struct GuildState {
    /// The live session, if any.
    pub(super) session: Option<ActiveSession>,
    /// A pending join waiting for its `VOICE_SERVER_UPDATE` grant.
    pub(super) pending: Option<PendingJoin>,
    /// The reply for the pending join, kept separate so the actor can take it
    /// while `pending` is still borrowed.
    pub(super) pending_reply: Option<oneshot::Sender<String>>,
    /// A `!play` or `!playlist play` request waiting on a pending join
    /// (auto-join): run as soon as the join completes, or answered with an
    /// error if it fails.
    pub(super) pending_play: Option<PendingPlay>,
    /// What this guild is playing: the single source of truth for the current
    /// track (idle, preparing, playing, or paused). The pending queue holds
    /// only the tracks waiting behind it.
    pub(super) playback: Playback,
    /// The music queue for this guild.
    pub(super) queue: GuildQueue,
    /// The bounded record of tracks that finished playing, for `!prev`.
    pub(super) history: TrackHistory,
    /// This guild's playback volume.
    pub(super) volume: GuildVolume,
    /// Whether the 💥 easter-egg burst is active: the effective gain is
    /// [`BLAST_VOLUME_PERCENT`] (above the `!volume` cap) instead of `volume`.
    /// Set by a 💥 reaction on the now-playing message and cleared when the
    /// last 💥 is removed (or a manual `!volume` overrides it). The `volume`
    /// setting is never touched by the burst, so ending it restores the
    /// pre-burst level with no snapshot.
    pub(super) blast: bool,
    /// Incremented every time a track start (or prepare) is launched; pump
    /// tasks and prepare results carry their generation so stale notifications
    /// are discarded.
    pub(super) track_generation: u64,
    /// A `!play` lookup (a track lookup) running off the actor, if any. The
    /// actor stays free to answer commands meanwhile; the resolved tracks come
    /// back as [`GuildCommand::LookupDone`].
    ///
    /// [`GuildCommand::LookupDone`]: super::commands::GuildCommand::LookupDone
    pub(super) lookup: Option<Lookup>,
    /// Incremented for every lookup, so a result from a cancelled
    /// (`!skip`/`!stop`/`!leave`) or superseded lookup is discarded.
    pub(super) lookup_generation: u64,
    /// How many tracks in a row have failed to start at the track level
    /// (a prepare error that says the track itself cannot play). Reset when a
    /// track starts successfully. Bounds how far a queue of broken tracks can
    /// burn before the actor stops trying.
    pub(super) consecutive_start_failures: usize,
    /// Incremented for every pending join, so an old join timer cannot expire
    /// a newer join.
    pub(super) join_generation: u64,
    /// Incremented for every live session, so a room-event watcher from a
    /// replaced room cannot tear down its successor.
    pub(super) session_generation: u64,
    /// The text channel the last `!play` command arrived in: the guild's
    /// now-playing message is posted there. `None` until a `!play` names one,
    /// or after a leave.
    pub(super) notify_channel: Option<Id<ChannelMarker>>,
    /// The now-playing message currently posted for this guild, if any.
    pub(super) now_playing_message: Option<NowPlayingMessage>,
    /// What the now-playing message currently shows (compared against the
    /// wanted state so an unchanged view does not cause an edit).
    pub(super) now_playing_rendered: NowPlayingShown,
    /// The prefix of the last command seen in this guild, used in
    /// reaction-control replies and the idle card. Set on the first `!play`.
    pub(super) prefix: String,
    /// The media cache, shared with the actor's resolver: used to pin the
    /// playing track's file against eviction and to invalidate a cached file
    /// that FFmpeg could not decode.
    pub(super) media_cache: MediaCache,
    /// The cached-media path currently pinned against eviction, if the
    /// playing track's file lives in the cache. Unpinned by `clear_playback`.
    pub(super) pinned_media: Option<std::path::PathBuf>,
    /// Whether the current track has already been re-prepared once after a
    /// decode failure of its cached file (so a persistently bad file advances
    /// the queue instead of looping).
    pub(super) cache_retry_used: bool,
    /// The bounded `SourceClosed` recovery for the current track, if any (see
    /// [`SourceRecovery`]). `None` until a source closes, and dropped once a
    /// different track starts or the track finishes normally.
    pub(super) source_recovery: Option<SourceRecovery>,
}

/// What a guild's now-playing message currently shows.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) enum NowPlayingShown {
    /// No message exists yet (never posted, or deleted on leave).
    #[default]
    Nothing,
    /// The message shows the idle/stopped card (nothing is playing).
    Idle,
    /// The message shows a track.
    Track(NowPlayingView),
}

impl NowPlayingShown {
    /// The embed for this state, if the bot is connected and the message exists.
    pub(super) fn embed(&self, prefix: &str) -> Option<RichEmbed> {
        match self {
            Self::Nothing => None,
            Self::Idle => Some(now_playing::build_idle_embed(prefix)),
            Self::Track(view) => Some(now_playing::build_embed(view)),
        }
    }
}

impl GuildState {
    /// Whether a live voice session exists in this guild.
    pub(super) fn is_live(&self) -> bool {
        self.session.is_some()
    }

    /// The voice channel the live session is in, if any. `None` when there is
    /// no live session, or when its grant arrived without a recorded channel.
    pub(super) fn session_channel(&self) -> Option<Id<ChannelMarker>> {
        self.session.as_ref().and_then(|session| session.channel_id)
    }

    /// Whether a join is waiting for its grant.
    pub(super) fn is_joining(&self) -> bool {
        self.pending.is_some()
    }

    /// Whether a fresh grant should resume the queue: nothing is playing or
    /// being prepared, but tracks are waiting (the queue kept across a
    /// room-side disconnect, or a track suspended by a channel move).
    pub(super) fn can_resume_queue(&self) -> bool {
        self.playback.is_idle() && !self.queue.pending().is_empty()
    }

    /// The track-finish transition: records the finished (current) track in
    /// the history for `!prev` and returns it to idle. Returns the finished
    /// track, if there was one.
    pub(super) fn record_finished_track(&mut self) -> Option<QueuedTrack> {
        let finished = self.playback.track().cloned()?;
        self.history.record(finished.clone());
        self.clear_playback();
        Some(finished)
    }

    /// Records one track-level start failure and reports whether the actor may
    /// try another track: false once
    /// [`MAX_CONSECUTIVE_START_FAILURES`] tracks in a row have failed, so a
    /// queue of broken tracks cannot burn through the whole queue.
    pub(super) fn record_start_failure(&mut self) -> bool {
        self.consecutive_start_failures += 1;
        self.consecutive_start_failures < MAX_CONSECUTIVE_START_FAILURES
    }

    /// Resets the consecutive start-failure count (a track started
    /// successfully).
    pub(super) fn reset_start_failures(&mut self) {
        self.consecutive_start_failures = 0;
    }

    /// Whether a track is being prepared off the actor.
    #[cfg(test)]
    pub(super) fn is_preparing(&self) -> bool {
        matches!(self.playback, Playback::Preparing(_))
    }

    /// The current track, in any non-idle state.
    pub(super) fn current_track(&self) -> Option<&QueuedTrack> {
        self.playback.track()
    }

    /// The playback position of the current track, if it has a live decoder
    /// (playing or paused); `0` when nothing has been started.
    pub(super) fn live_position_ms(&self) -> u64 {
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => active.control.position_ms(),
            Playback::Idle | Playback::Preparing(_) => 0,
        }
    }

    /// The playback position of the current track, if it has a live decoder
    /// (playing or paused).
    #[cfg(test)]
    pub(super) fn position_ms(&self) -> Option<u64> {
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => {
                Some(active.control.position_ms())
            }
            Playback::Idle | Playback::Preparing(_) => None,
        }
    }

    /// Whether a `SourceClosed` recovery is waiting for its rejoin grant.
    pub(super) fn is_recovering(&self) -> bool {
        self.source_recovery
            .as_ref()
            .is_some_and(|recovery| recovery.pending)
    }

    /// Where a start for `track_identifier` should resume from: the in-flight
    /// `SourceClosed` recovery's offset and paused flag when it is for this
    /// track, and `0` / not paused otherwise. The pending flag is cleared
    /// either way, so a stale offset can never leak onto a later start.
    pub(super) fn take_recovery_resume_for(&mut self, track_identifier: &str) -> RecoveryResume {
        let Some(recovery) = self.source_recovery.as_mut() else {
            return RecoveryResume::default();
        };
        if !recovery.pending {
            return RecoveryResume::default();
        }
        recovery.pending = false;
        if recovery.identifier == track_identifier {
            RecoveryResume {
                offset_ms: recovery.offset_ms,
                paused: recovery.was_paused,
            }
        } else {
            RecoveryResume::default()
        }
    }

    /// Records that the in-flight prepare is a recovered track that was paused
    /// when its source closed, so the started track is restored paused (and
    /// does not play until the user resumes it).
    pub(super) fn mark_preparing_paused(&mut self, paused: bool) {
        if let Playback::Preparing(preparing) = &mut self.playback {
            preparing.paused = paused;
        }
    }

    /// Drops any `SourceClosed` recovery record (its rejoin failed, or the
    /// user left).
    pub(super) fn clear_source_recovery(&mut self) {
        self.source_recovery = None;
    }

    /// Records that `track_identifier` just started playing: a recovery spent
    /// on a different track is stale and is dropped. The same track keeps its
    /// record, so an automatic recovery never resets its own bound.
    pub(super) fn note_track_started(&mut self, track_identifier: &str) {
        if self
            .source_recovery
            .as_ref()
            .is_some_and(|recovery| recovery.identifier != track_identifier)
        {
            self.source_recovery = None;
        }
    }

    /// The playback spec for a decode starting at `offset_ms`.
    pub(super) fn current_spec(&self, offset_ms: u64) -> PlaybackSpec {
        PlaybackSpec { offset_ms }
    }

    /// Resets the `SourceClosed` recovery bound for a user-initiated restart of
    /// the current track: a fresh user command is allowed its own attempt.
    pub(super) fn reset_source_recovery(&mut self) {
        self.clear_source_recovery();
    }

    /// Starts a new track generation, invalidating any completion
    /// notification from the previous pump and any in-flight prepare result.
    pub(super) fn next_generation(&mut self) -> u64 {
        self.track_generation += 1;
        self.track_generation
    }

    /// Whether `generation` is the current track generation (a notification
    /// from an older pump or prepare is stale and must not advance the queue).
    pub(super) fn is_current_generation(&self, generation: u64) -> bool {
        generation == self.track_generation
    }

    /// Starts a new lookup generation, invalidating any result notification
    /// from the previous lookup.
    pub(super) fn next_lookup_generation(&mut self) -> u64 {
        self.lookup_generation += 1;
        self.lookup_generation
    }

    /// Whether `generation` is the in-flight lookup's generation (a result
    /// from an older lookup was cancelled or superseded and is stale).
    pub(super) fn is_current_lookup(&self, generation: u64) -> bool {
        self.lookup
            .as_ref()
            .is_some_and(|lookup| lookup.generation == generation)
    }

    /// Cancels the in-flight lookup, if any: aborts its task, bumps the lookup
    /// generation so a result already queued behind this is discarded, answers
    /// its waiting command handler with `message`, and puts any tracks a
    /// channel move held aside for it back at the front of the queue. Returns
    /// whether there was a lookup to cancel.
    pub(super) fn cancel_lookup(&mut self, message: impl FnOnce(&str) -> String) -> bool {
        let Some(lookup) = self.lookup.take() else {
            return false;
        };
        lookup.abort.abort();
        self.next_lookup_generation();
        let _ = lookup.reply.send(message(&lookup.prefix));
        // The held tracks were drained from the front of the queue: put them
        // back there in order.
        for track in lookup.held.into_iter().rev() {
            self.queue.requeue_front(track);
        }
        true
    }

    /// Cancels the in-flight lookup, if any, answering its handler as
    /// superseded by a newer play request (the same text a superseded
    /// `pending_play` gets).
    pub(super) fn supersede_lookup(&mut self) {
        self.cancel_lookup(|previous_prefix| {
            format!(
                "Superseded by a newer play request; please run `{previous_prefix}play <query>` again in a moment."
            )
        });
    }

    /// Aborts whatever the current playback is (a prepare or a decoder) and
    /// returns to idle, dropping the temp file. Bumps the generation so a
    /// notification already queued for delivery is discarded. Returns the
    /// track that was displaced, if any.
    pub(super) fn clear_playback(&mut self) -> Option<QueuedTrack> {
        let track = self.playback.track().cloned();
        match std::mem::replace(&mut self.playback, Playback::Idle) {
            Playback::Idle => {}
            Playback::Preparing(preparing) => preparing.abort.abort(),
            Playback::Playing(active) | Playback::Paused(active) => active.pump.abort(),
        }
        // The file is no longer the active track: eviction may reclaim it.
        self.unpin_media();
        self.next_generation();
        track
    }

    /// The media path of the current started track (playing or paused) when
    /// it has a live decoder, for cache pinning/invalidation. `None` while
    /// idle or still preparing, and for a chunked stream (a per-play temp file,
    /// never a cache entry).
    pub(super) fn track_media_path(&self) -> Option<std::path::PathBuf> {
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => match &active.media {
                MediaSource::File(file) => Some(file.path().to_path_buf()),
                MediaSource::Stream(_) => None,
            },
            Playback::Idle | Playback::Preparing(_) => None,
        }
    }

    /// Whether `path` is the media-cache entry for the current track (as
    /// opposed to a per-play temp file): only a cache entry is a reusable,
    /// possibly corrupt, download. A temp file is dropped on failure and the
    /// queue advances.
    pub(super) fn is_cache_entry(&self, path: &std::path::Path) -> bool {
        self.current_track()
            .and_then(|track| {
                track
                    .video_id()
                    .and_then(|video_id| self.media_cache.path_for(video_id))
            })
            .is_some_and(|cached| cached == path)
    }

    /// Unpins the media file pinned for the current track, if any.
    pub(super) fn unpin_media(&mut self) {
        if let Some(path) = self.pinned_media.take() {
            self.media_cache.unpin(&path);
        }
    }

    /// Pins the current track's media file against cache eviction, replacing
    /// any previous pin. A file that is not a cache entry is simply tracked
    /// and unpinned later (a no-op for the cache).
    pub(super) fn pin_media(&mut self, path: &std::path::Path) {
        self.unpin_media();
        self.media_cache.pin(path);
        self.pinned_media = Some(path.to_path_buf());
    }

    /// Puts the current track back at the front of the queue and returns to
    /// idle, dropping the temp file. Returns whether anything was put back.
    /// This is the shared core of `!prev` and of a room-side disconnect/move.
    pub(super) fn displace_playback(&mut self) -> bool {
        match self.clear_playback() {
            Some(track) => {
                self.queue.requeue_front(track);
                true
            }
            None => false,
        }
    }

    /// Puts any playing or preparing track back at the front of the queue (a
    /// room-side disconnect or a channel move interrupted it) so it can be
    /// restarted on the next/current room. Returns whether anything was put
    /// back.
    pub(super) fn suspend_playback(&mut self) -> bool {
        self.displace_playback()
    }

    /// Whether `join_id` is the current pending join.
    pub(super) fn is_current_join(&self, join_id: u64) -> bool {
        self.pending.as_ref().is_some_and(|j| j.id == join_id)
    }

    /// Allocates the next pending join id and the next session id.
    pub(super) fn next_join_id(&mut self) -> u64 {
        self.join_generation += 1;
        self.join_generation
    }

    /// Allocates the next live-session id.
    pub(super) fn next_session_id(&mut self) -> u64 {
        self.session_generation += 1;
        self.session_generation
    }

    /// Whether `session_id` is the live session's id (a disconnect event from
    /// a replaced room carries an older id and must be ignored).
    pub(super) fn is_current_session(&self, session_id: u64) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.id == session_id)
    }

    /// Applies the effective gain (the `!volume` setting, or the 💥 blast gain
    /// while a burst is active) to the current track's pump, if one is playing
    /// or paused. No-op when nothing is playing: the next track reads the
    /// effective gain when its control is created.
    pub(super) fn apply_effective_volume(&mut self) {
        let percent = self.effective_volume_percent();
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => {
                active.control.set_volume_percent(percent);
            }
            Playback::Preparing(_) | Playback::Idle => {}
        }
    }

    /// The gain the pump should apply right now: the 💥 blast gain while a
    /// burst is active, otherwise the guild's `!volume` setting.
    pub(super) fn effective_volume_percent(&self) -> u16 {
        effective_volume_percent(self.volume, self.blast)
    }

    /// Starts a 💥 burst if none is active. Returns whether it actually
    /// started: a second 💥 while already blasting changes nothing (the
    /// pre-burst level is the `!volume` setting, never re-snapshotted).
    pub(super) fn start_blast(&mut self) -> bool {
        if self.blast {
            return false;
        }
        self.blast = true;
        self.apply_effective_volume();
        true
    }

    /// Ends a 💥 burst if one is active, restoring the guild's `!volume`
    /// setting as the effective gain. Returns whether a burst was ended.
    pub(super) fn end_blast(&mut self) -> bool {
        if !self.blast {
            return false;
        }
        self.blast = false;
        self.apply_effective_volume();
        true
    }

    /// The `!leave` transition: drops the pending join and clears the queue,
    /// returning the pending join/play replies so the caller can signal that
    /// the join was cancelled. The live session (if any) is ended by the
    /// caller, because closing the LiveKit room is async.
    pub(super) fn clear_for_leave(
        &mut self,
    ) -> (Option<oneshot::Sender<String>>, Option<PendingPlay>) {
        // Invalidate any in-flight track before the queue is dropped, so a
        // `TrackFinished` already queued behind this `!leave` is discarded
        // rather than advancing a session that no longer exists.
        self.clear_playback();
        // A lookup in flight belongs to the session that is ending: cancel it
        // (its held tracks die with the queue below).
        let _ = self.cancel_lookup(|_| "Join cancelled: left the voice channel.".to_string());
        self.pending = None;
        self.queue = GuildQueue::new();
        self.history.clear();
        // A recovery belongs to the session that is ending.
        self.source_recovery = None;
        // The now-playing message belongs to the session that is ending: the
        // caller deletes it and these slots start fresh. Its 💥 reactions go
        // with it, so any burst ends too (the volume setting itself is kept).
        self.notify_channel = None;
        self.now_playing_message = None;
        self.now_playing_rendered = NowPlayingShown::Nothing;
        self.blast = false;
        (self.pending_reply.take(), self.pending_play.take())
    }

    /// Builds the now-playing view from the current playback state. `None`
    /// when nothing is playing, paused, or loading (the idle view).
    pub(super) fn now_playing_view(&self) -> Option<NowPlayingView> {
        let (track, paused_position_ms, loading) = match &self.playback {
            Playback::Idle => return None,
            Playback::Preparing(preparing) => (preparing.track.clone(), None, true),
            Playback::Playing(active) => (active.track.clone(), None, false),
            Playback::Paused(active) => (
                active.track.clone(),
                Some(active.control.position_ms()),
                false,
            ),
        };
        Some(NowPlayingView {
            track,
            paused: paused_position_ms.is_some(),
            loading,
            paused_position_ms,
            volume_percent: self.volume.percent(),
            blasting: self.blast,
            queue_depth: self.queue.pending().len(),
        })
    }

    /// The content the now-playing message should show right now: the track
    /// view while something is playing or loading, the idle card while the
    /// bot is connected with nothing to play, and `Nothing` (no message) when
    /// the bot is not connected or no channel is known.
    pub(super) fn wanted_now_playing(&self) -> NowPlayingShown {
        if !self.is_live() || self.notify_channel.is_none() {
            return NowPlayingShown::Nothing;
        }
        match self.now_playing_view() {
            Some(view) => NowPlayingShown::Track(view),
            None => NowPlayingShown::Idle,
        }
    }
}

/// The channel a playback note belongs in: the last command channel when one
/// is known (the `!play` channel), otherwise the guild's system channel.
/// Pure so the preference order is unit-testable without a gateway cache.
#[must_use]
pub(super) fn note_channel_for(
    command_channel: Option<Id<ChannelMarker>>,
    system_channel: Option<Id<ChannelMarker>>,
) -> Option<Id<ChannelMarker>> {
    command_channel.or(system_channel)
}

/// The gain a pump applies right now: the 💥 blast gain while a burst is
/// active, otherwise the guild's `!volume` setting. Pure so the blast overlay
/// is unit-testable without an actor.
#[must_use]
pub(super) fn effective_volume_percent(volume: GuildVolume, blast: bool) -> u16 {
    if blast {
        BLAST_VOLUME_PERCENT
    } else {
        u16::from(volume.percent())
    }
}

/// Whether removing a 💥 from the now-playing message ends the burst: only
/// when none are left on the message. Pure so the restore decision is
/// unit-testable.
#[must_use]
pub(super) fn blast_ends(remaining: u32) -> bool {
    remaining == 0
}

/// Whether a user in `user_channel` may act on the bot's voice session in
/// `bot_channel`: they must be in the same voice channel as the bot.
///
/// This is the single voice-presence rule — used for reactions here and for
/// the voice commands in `commands/voice.rs` — with no admin or permission
/// bypass. It is pure so the decision is unit-testable without a live session.
#[must_use]
pub fn same_voice_channel(
    user_channel: Option<Id<ChannelMarker>>,
    bot_channel: Option<Id<ChannelMarker>>,
) -> bool {
    match (user_channel, bot_channel) {
        (Some(user), Some(bot)) => user == bot,
        // No live session (no bot channel): there is nothing to control. A
        // user not in voice can never be in the bot's channel.
        _ => false,
    }
}

/// Whether a reaction belongs to this guild's now-playing message and, if so,
/// which control action it stands for. Pure, so the "is this my message, and
/// is this a control?" gate is unit-testable without an actor. Includes the
/// hidden easter eggs ([`now_playing::reaction_action`]), so 💥 is recognised
/// on the player message without being one of the controls the bot adds.
pub(super) fn control_action_for(
    current: Option<NowPlayingMessage>,
    message_id: Id<MessageMarker>,
    channel_id: Id<ChannelMarker>,
    emoji: &Emoji,
) -> Option<ControlAction> {
    let current = current?;
    if current.message_id != message_id || current.channel_id != channel_id {
        return None;
    }
    now_playing::reaction_action(emoji)
}
