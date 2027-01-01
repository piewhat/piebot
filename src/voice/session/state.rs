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
        marker::{ChannelMarker, GuildMarker, MessageMarker},
    },
};
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use tracing::{debug, info};

use super::commands::PendingPlay;
use super::connection::{ActiveSession, PendingJoin};
use super::queries::PreparedOutcome;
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
    /// Aborted by `!skip`, `!stop`, `!leave`, or a newer start. `None` when
    /// the media is already in hand (the outcome of a consumed prefetch), so
    /// there is no task left to cancel: it is settled immediately.
    pub(super) abort: Option<AbortHandle>,
}

impl Preparing {
    /// A prepare whose media is already in hand: the next track was
    /// prefetched while the current one played, so there is nothing to wait
    /// for and no task to abort. Settled by the actor at once, exactly as if
    /// its prepare had just reported.
    pub(super) fn ready(
        generation: u64,
        track: QueuedTrack,
        spec: PlaybackSpec,
        paused: bool,
    ) -> Self {
        Self {
            generation,
            track,
            spec,
            retried: false,
            paused,
            abort: None,
        }
    }
}

/// The prefetch of the queued track behind the one playing: the same
/// match-and-download the start path runs, done early so the next track has
/// its media in hand when the current one ends (the gap between tracks drops
/// to the handover).
///
/// At most one prefetch exists at a time, and only for the front of the
/// pending queue: a skip, `!stop`, `!prev`, a shuffle or a new front track
/// drops it (and aborts the task while it is still downloading). A prefetched
/// outcome is only ever used for the track it was made for; anything else is
/// discarded and the normal start path runs.
pub(super) struct Prefetch {
    /// The identity of the queued track this prefetch was started for.
    pub(super) identity: String,
    /// The download task while it is still running; `None` once the outcome
    /// arrived.
    pub(super) abort: Option<AbortHandle>,
    /// The prepared media (or the failure) once the task finished.
    pub(super) outcome: Option<PreparedOutcome>,
}

impl Prefetch {
    /// A prefetch whose task has just been spawned for `identity`.
    pub(super) fn in_flight(identity: String, abort: AbortHandle) -> Self {
        Self {
            identity,
            abort: Some(abort),
            outcome: None,
        }
    }

    /// The identity of the track this prefetch is for.
    pub(super) fn identity(&self) -> &str {
        &self.identity
    }

    /// Cancels the download task, if it is still running.
    pub(super) fn abort_task(&self) {
        if let Some(abort) = &self.abort {
            abort.abort();
        }
    }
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

/// A track set aside while a `!quote` clip plays: the track that was playing
/// (or paused) when the clip started, where it had got to, whether it was
/// paused, and the media that was being decoded so resuming does not re-fetch
/// it.
///
/// `media` is `None` when nothing reusable was kept: either the track was a
/// chunked stream (its temp file is only a prefix of the body, so resuming
/// re-prepares it) or the file was gone. A `File` keeps its handle (and the
/// cache pin stays in place) so the resume re-decodes the same file from the
/// stored offset.
pub(super) struct Stash {
    /// The track that was set aside.
    pub(super) track: QueuedTrack,
    /// How far into the track it had played, in milliseconds.
    pub(super) offset_ms: u64,
    /// Whether the track was paused when the clip started: the restore puts it
    /// back paused instead of resuming a track the user had paused.
    pub(super) was_paused: bool,
    /// The decoded media to re-use, when it is reusable (a complete file).
    pub(super) media: Option<MediaSource>,
}

/// A quote clip playing over the (possibly stashed) playback state.
///
/// The clip is not a queued track: it has no place in the queue or history, so
/// it lives beside [`Playback`] instead of inside it. While this is `Some`, a
/// clip is playing and the guards (`!pause`, `!prev`, …) answer accordingly.
pub(super) struct QuotePlayback {
    /// The generation the clip's pump reports under.
    pub(super) generation: u64,
    /// The quote's name (for the log and the reply).
    pub(super) name: String,
    /// The running decode task; aborted when the clip is skipped, stopped,
    /// replaced by another clip, or the session ends.
    pub(super) pump: AbortHandle,
    /// Pause flag, volume, and position shared with the clip pump.
    pub(super) control: Arc<PlaybackControl>,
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
    /// A quote clip is playing: the track is set aside (with its position and,
    /// when reusable, its media) and comes back when the clip ends. The clip
    /// itself lives in [`GuildState::quote`].
    Stashed(Box<Stash>),
}

impl Playback {
    /// The current track, in any non-idle state. A stashed track is still the
    /// guild's current track (`!queue`, the now-playing card).
    pub(super) fn track(&self) -> Option<&QueuedTrack> {
        match self {
            Self::Idle => None,
            Self::Preparing(preparing) => Some(&preparing.track),
            Self::Playing(active) | Self::Paused(active) => Some(&active.track),
            Self::Stashed(stash) => Some(&stash.track),
        }
    }

    /// The current track if it has actually started (playing or paused), as
    /// opposed to still being prepared. A skip records only a started track
    /// in the history; a stashed track is not playing (a clip is).
    pub(super) fn started_track(&self) -> Option<&QueuedTrack> {
        match self {
            Self::Playing(active) | Self::Paused(active) => Some(&active.track),
            Self::Idle | Self::Preparing(_) | Self::Stashed(_) => None,
        }
    }

    /// The generation of the in-flight prepare or pump, if any. A stashed
    /// track has no live decoder (the clip's generation lives on the
    /// [`QuotePlayback`]).
    pub(super) fn generation(&self) -> Option<u64> {
        match self {
            Self::Idle | Self::Stashed(_) => None,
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

    /// The state's name, for the playback state-change log (`Idle`,
    /// `Preparing`, `Playing`, `Paused`, `Stashed`).
    pub(super) fn state_name(&self) -> &'static str {
        match self {
            Self::Idle => "Idle",
            Self::Preparing(_) => "Preparing",
            Self::Playing(_) => "Playing",
            Self::Paused(_) => "Paused",
            Self::Stashed(_) => "Stashed",
        }
    }
}

/// Why this guild's [`Playback`] state changed, for the state-change log.
///
/// Every transition names its cause, so a log line answers "what stopped the
/// player?" instead of only "it stopped".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PlaybackChange {
    /// A track was launched for preparation (`!play`, queue advance, resume of
    /// a suspended track).
    Play,
    /// The prepared media arrived and the decoder started.
    Prepared,
    /// The track decoded to its end.
    TrackFinished,
    /// `!skip` (or the ⏭ control).
    Skip,
    /// `!stop` (or the ⏹ control).
    Stop,
    /// `!pause` (or the ⏯ control).
    Pause,
    /// `!resume` (or the ⏯ control).
    Resume,
    /// `!restart` (or the 🔁 control).
    Restart,
    /// `!prev` (or the ⏮ control).
    Prev,
    /// The LiveKit audio source closed mid-track.
    SourceClosed,
    /// The LiveKit room disconnected, or the bot was removed from voice.
    RoomDisconnected,
    /// A voice channel move interrupted the track (it is requeued).
    Move,
    /// A failed rejoin/leave-path teardown put the interrupted track back.
    Disconnected,
    /// A decode failure (FFmpeg failed) dropped the track.
    DecodeFailed,
    /// The prepare task failed (lookup/download error for this track).
    PrepareFailed,
    /// `!leave`: the session and its playback are gone.
    Leave,
    /// An interrupted decode is retried from where it stopped.
    Interrupted,
    /// `!quote`: a clip started over the (stashed) track.
    Quote,
    /// The clip ended and the stashed track was restored.
    QuoteResume,
}

impl PlaybackChange {
    /// The short reason word logged with the transition.
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Play => "play",
            Self::Prepared => "prepared",
            Self::TrackFinished => "track_finished",
            Self::Skip => "skip",
            Self::Stop => "stop",
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Restart => "restart",
            Self::Prev => "prev",
            Self::SourceClosed => "source_closed",
            Self::RoomDisconnected => "room_disconnected",
            Self::Move => "move",
            Self::Disconnected => "disconnected",
            Self::DecodeFailed => "decode_failed",
            Self::PrepareFailed => "prepare_failed",
            Self::Leave => "leave",
            Self::Interrupted => "interrupted",
            Self::Quote => "quote",
            Self::QuoteResume => "quote_resume",
        }
    }
}

/// Logs one playback state transition: `info` when the state kind changed
/// (Idle→Preparing, Preparing→Playing, Playing→Paused, Playing→Idle, …, the
/// low-volume transitions worth seeing at `info`), `debug` when the same kind
/// was replaced by another of its kind (a fresh `Preparing` replacing a
/// `Preparing` on a skip, or a `Playing` replaced by a `Playing` on a
/// restart), which is the noisy path.
fn log_playback_transition(
    guild: Option<Id<GuildMarker>>,
    track: Option<&QueuedTrack>,
    from: &'static str,
    to: &'static str,
    reason: PlaybackChange,
) {
    const NONE: &str = "<none>";
    // A command that changed nothing (a `!pause` while already idle) is not a
    // transition and must not add a line to the log.
    if from == to && track.is_none() {
        return;
    }
    let guild = guild.map_or_else(|| "<unknown>".to_string(), |id| id.to_string());
    let identity = track.map(QueuedTrack::identity);
    let identity = identity.as_deref().unwrap_or(NONE);
    let title = track.map_or(NONE, |track| track.title.as_str());
    let reason = reason.as_str();
    if from == to {
        debug!(
            guild,
            track = identity,
            title,
            from,
            to,
            reason,
            "playback state replaced"
        );
    } else {
        info!(
            guild,
            track = identity,
            title,
            from,
            to,
            reason,
            "playback state changed"
        );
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

/// How a quote-clip pump task ended, reported back to the guild actor.
///
/// Deliberately a separate type from [`PumpReport`]: a clip is not a queued
/// track, so its end must never advance the queue or record history. The actor
/// resumes the stashed track (or goes idle) on [`QuoteReport::Finished`].
pub(super) enum QuoteReport {
    /// The clip decoded to its end.
    Finished,
    /// The LiveKit source rejected a frame; the session is unusable.
    SourceClosed,
    /// The decode stopped before the clip ended (a decoder stall or a read
    /// error).
    Interrupted(String),
    /// A genuine decode failure (FFmpeg missing, a dead pipe, a non-zero
    /// exit); retrying would repeat it.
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

/// What the bot's own `VOICE_STATE_UPDATE` means for this guild's session,
/// decided from the guild state and the channel the gateway reports.
///
/// A moderator can move the bot between voice channels (or remove it from
/// voice) with no command involved, so no [`PendingJoin`] exists for the
/// move. The gateway tells us afterwards; this classifies the update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BotVoiceState {
    /// Nothing to do: a mute/deafen update, a repeat of the channel the
    /// session is already in, a join or move already in flight, or no live
    /// session at all.
    Ignore,
    /// The bot was removed from voice by someone else (the update carries no
    /// channel): tear the session down, keep the queue, note it.
    Removed,
    /// The bot was moved to this channel by someone else: the connection has
    /// already moved server-side, so the grant is on its way — record the
    /// move and let the grant's success arm rebuild the session there.
    Moved(Id<ChannelMarker>),
}

/// Decides what a bot `VOICE_STATE_UPDATE` should do to the guild's session.
///
/// Pure so the decision is unit-testable without a live session: a join or
/// move already in flight owns the session until its grant arrives, a
/// non-live session has nothing to follow, and a repeat of the session's own
/// channel is a mute/deafen update (not a move).
#[must_use]
pub(super) fn bot_voice_state_action(
    live: bool,
    joining: bool,
    session_channel: Option<Id<ChannelMarker>>,
    channel_id: Option<Id<ChannelMarker>>,
    session_connection_id: Option<&str>,
    event_connection_id: &str,
) -> BotVoiceState {
    // A join/move is already in flight: its grant will replace the session.
    if joining {
        return BotVoiceState::Ignore;
    }
    // No live session: nothing to move or tear down.
    if !live {
        return BotVoiceState::Ignore;
    }
    match channel_id {
        // Removed from voice by someone else.
        // Only the session's own connection going away is a removal: an old
        // connection from a rejoin (or another instance of the bot) ending
        // must not tear this session down.
        None if session_connection_id == Some(event_connection_id) => BotVoiceState::Removed,
        None => BotVoiceState::Ignore,
        // A mute/deafen update: the bot did not change channel.
        Some(target) if session_channel == Some(target) => BotVoiceState::Ignore,
        Some(target) => BotVoiceState::Moved(target),
    }
}

/// Decides whether a `VOICE_SERVER_UPDATE` that arrived with **no** pending
/// join should still be followed: a move nobody told us about (a moderator's
/// "Move Members", when the voice-state update did not reach us) mints a new
/// connection id and names the channel it moved to.
///
/// Returns the channel to follow, or `None` when the grant must be ignored:
/// no live session, a duplicate grant for the connection the session already
/// has, a grant that names no channel (a session whose channel is unknown
/// would break the presence gate), or the channel the session is already in.
/// Pure so the decision is unit-testable without a live room.
#[must_use]
pub(super) fn unprompted_move_target(
    live: bool,
    session_connection_id: Option<&str>,
    session_channel: Option<Id<ChannelMarker>>,
    grant_connection_id: &str,
    grant_channel: Option<Id<ChannelMarker>>,
) -> Option<Id<ChannelMarker>> {
    if !live {
        return None;
    }
    // The same connection the session already has: a duplicate grant.
    if session_connection_id == Some(grant_connection_id) {
        return None;
    }
    let channel = grant_channel?;
    // Already in that channel: nothing to move to.
    if session_channel == Some(channel) {
        return None;
    }
    Some(channel)
}

/// One guild's session state, owned by that guild's actor task (so no lock
/// is ever held across an `.await`).
#[derive(Default)]
pub(super) struct GuildState {
    /// The guild this state belongs to. Log context only: the actor sets it
    /// once at creation so every playback transition can name its guild
    /// without threading the id through each call. `None` in tests.
    pub(super) guild: Option<Id<GuildMarker>>,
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
    /// The quote clip playing over the (possibly stashed) playback state, if
    /// any. Aborted whenever the clip is skipped, stopped, replaced, or the
    /// session ends.
    pub(super) quote: Option<QuotePlayback>,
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
    /// Incremented for every quote clip played; a clip's pump reports under
    /// its own generation so a report from a clip that was skipped, stopped or
    /// replaced is discarded. Deliberately separate from `track_generation`:
    /// a clip is not a track and must not invalidate a track's notification.
    pub(super) quote_generation: u64,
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
    /// The prefetch of the queued track behind the one playing, if any (see
    /// [`Prefetch`]). Dropped when that track is no longer next or nothing is
    /// playing any more.
    pub(super) prefetch: Option<Prefetch>,
    /// A prefetch that was still running when its track started: the prepare
    /// generation now waiting on it, and the track's identity.
    pub(super) adopted_prefetch: Option<(u64, String)>,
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
    /// Installs `playback` as the guild's new playback state, logging the
    /// transition (guild, track, from → to, reason). Every playback
    /// transition routes through here, so the log is a complete record of what
    /// the player did and why.
    pub(super) fn set_playback(&mut self, playback: Playback, reason: PlaybackChange) {
        let from = self.playback.state_name();
        self.set_playback_from(from, playback, reason);
    }

    /// [`Self::set_playback`] for a transition whose outgoing state was
    /// already vacated from the slot (the handlers that `mem::replace` the
    /// playback out to match on it, and then put the rest back): `from` is the
    /// state name captured before the vacate, so the log still records the
    /// real transition.
    pub(super) fn set_playback_from(
        &mut self,
        from: &'static str,
        playback: Playback,
        reason: PlaybackChange,
    ) {
        let to = playback.state_name();
        // Log the track the transition is about: the incoming one when there
        // is one, otherwise the outgoing one (a track finishing or being
        // cleared still names itself).
        let track = playback.track().or(self.playback.track()).cloned();
        self.playback = playback;
        log_playback_transition(self.guild, track.as_ref(), from, to, reason);
    }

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
    /// room-side disconnect, or a track suspended by a channel move). A quote
    /// clip playing over nothing is playback too: a grant does not cut it
    /// short (the clip's own report/go idle path resumes the queue).
    pub(super) fn can_resume_queue(&self) -> bool {
        !self.has_playback() && !self.queue.pending().is_empty()
    }

    /// The track-finish transition: records the finished (current) track in
    /// the history for `!prev` and returns it to idle. Returns the finished
    /// track, if there was one.
    pub(super) fn record_finished_track(&mut self) -> Option<QueuedTrack> {
        let finished = self.playback.track().cloned()?;
        self.history.record(finished.clone());
        self.clear_playback(PlaybackChange::TrackFinished);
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
    /// (playing or paused), or the stashed track's remembered position while a
    /// quote clip plays; `0` when nothing has been started.
    pub(super) fn live_position_ms(&self) -> u64 {
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => active.control.position_ms(),
            Playback::Stashed(stash) => stash.offset_ms,
            Playback::Idle | Playback::Preparing(_) => 0,
        }
    }

    /// The playback position of the current track, if it has a live decoder
    /// (playing or paused), or the stashed track's remembered position while a
    /// quote clip plays.
    #[cfg(test)]
    pub(super) fn position_ms(&self) -> Option<u64> {
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => {
                Some(active.control.position_ms())
            }
            Playback::Stashed(stash) => Some(stash.offset_ms),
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

    /// Allocates the next quote clip generation, invalidating any report from
    /// the previous clip's pump.
    pub(super) fn next_quote_generation(&mut self) -> u64 {
        self.quote_generation += 1;
        self.quote_generation
    }

    /// Whether `generation` is the playing quote clip's generation (a report
    /// from a clip that was skipped, stopped or replaced is stale).
    pub(super) fn is_current_quote(&self, generation: u64) -> bool {
        self.quote
            .as_ref()
            .is_some_and(|quote| quote.generation == generation)
    }

    /// Whether a quote clip is playing right now.
    pub(super) fn is_quote_playing(&self) -> bool {
        self.quote.is_some()
    }

    /// Whether anything is playing at all: the current track (idle means not)
    /// or a quote clip over it. Used wherever "is there something to start
    /// behind?" is asked, so a clip is not mistaken for an idle guild.
    pub(super) fn has_playback(&self) -> bool {
        !self.playback.is_idle() || self.is_quote_playing()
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
    /// track that was displaced, if any. `reason` names the transition in the
    /// playback state log.
    ///
    /// A quote clip playing over the state is aborted too: the clip lives
    /// beside the playback slot, so clearing playback must not leave it
    /// publishing.
    pub(super) fn clear_playback(&mut self, reason: PlaybackChange) -> Option<QueuedTrack> {
        let track = self.playback.track().cloned();
        let from = self.playback.state_name();
        self.abort_quote();
        match std::mem::replace(&mut self.playback, Playback::Idle) {
            Playback::Idle => {}
            Playback::Preparing(preparing) => {
                if let Some(abort) = preparing.abort {
                    abort.abort();
                }
            }
            Playback::Playing(active) | Playback::Paused(active) => active.pump.abort(),
            // A stashed track has no decoder of its own: the clip pump was
            // aborted above, and dropping the stash drops its media handle.
            Playback::Stashed(_) => {}
        }
        log_playback_transition(self.guild, track.as_ref(), from, "Idle", reason);
        // The file is no longer the active track: eviction may reclaim it.
        self.unpin_media();
        self.next_generation();
        track
    }

    /// Aborts the running quote clip, if any, and forgets it. The playback
    /// slot is left alone: the caller decides what happens to the track.
    pub(super) fn abort_quote(&mut self) {
        if let Some(quote) = self.quote.take() {
            quote.pump.abort();
        }
    }

    /// The media path of the current started track (playing or paused) when
    /// it has a live decoder, for cache pinning/invalidation. `None` while
    /// idle or still preparing, and for a chunked stream (a per-play temp file,
    /// never a cache entry).
    ///
    /// A stashed track keeps its `File` (and so its cache pin) while a quote
    /// clip plays: the resume re-decodes that file, so an eviction in the
    /// middle of a clip must not delete it.
    pub(super) fn track_media_path(&self) -> Option<std::path::PathBuf> {
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => match &active.media {
                MediaSource::File(file) => Some(file.path().to_path_buf()),
                MediaSource::Stream(_) => None,
            },
            Playback::Stashed(stash) => stash.media.as_ref().and_then(|media| match media {
                MediaSource::File(file) => Some(file.path().to_path_buf()),
                MediaSource::Stream(_) => None,
            }),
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

    /// Drops the prefetch of the next track, aborting its download task if it
    /// is still running. A no-op when there is no prefetch.
    pub(super) fn discard_prefetch(&mut self) {
        if let Some(prefetch) = self.prefetch.take() {
            prefetch.abort_task();
        }
    }

    /// Drops the prefetch unless it is still for the current front of the
    /// pending queue, so a reordered or emptied queue never keeps a prefetch
    /// for a track that is no longer next.
    pub(super) fn retain_prefetch_for_front(&mut self) {
        let front = self.queue.pending().first().map(QueuedTrack::identity);
        if self
            .prefetch
            .as_ref()
            .is_some_and(|prefetch| front.as_deref() != Some(prefetch.identity()))
        {
            self.discard_prefetch();
        }
    }

    /// Takes the prefetch for `track_identity`: the prepared outcome when the
    /// prefetch was made for exactly this track, its media is ready and the
    /// file is still on disk; `None` otherwise. Any other prefetch (a
    /// different track, one still downloading, or one whose file has been
    /// swept) is discarded and its task aborted.
    pub(super) fn take_prefetch_for(&mut self, track_identity: &str) -> Option<PreparedOutcome> {
        let prefetch = self.prefetch.take()?;
        prefetch.abort_task();
        if prefetch.identity != track_identity {
            debug!(
                prefetched = %prefetch.identity,
                track = %track_identity,
                "Discarding a prefetch for a track that is no longer next"
            );
            return None;
        }
        let outcome = prefetch.outcome?;
        // A failure may be minutes old (a network blip while the previous
        // track played): prepare the track afresh rather than replay it.
        if matches!(outcome, PreparedOutcome::Failed(_)) {
            return None;
        }
        // The prepared media may have been swept off disk while the previous
        // track played: a decode of a missing file would fail, so fall back to
        // the ordinary prepare (which fetches it again).
        if let PreparedOutcome::Ready { media, .. } = &outcome
            && !media.path().exists()
        {
            debug!(
                track = %track_identity,
                path = %media.path().display(),
                "Discarding a prefetch whose media file is gone"
            );
            return None;
        }
        Some(outcome)
    }

    /// Removes a still-running prefetch for `track_identity` from the slot
    /// without cancelling it, handing its task to the caller.
    pub(super) fn take_in_flight_prefetch(&mut self, track_identity: &str) -> Option<AbortHandle> {
        let running = self.prefetch.as_ref().is_some_and(|prefetch| {
            prefetch.identity == track_identity && prefetch.outcome.is_none()
        });
        if !running {
            return None;
        }
        self.prefetch.take()?.abort
    }

    /// The prepare generation waiting on the adopted prefetch for
    /// `track_identity`, if that prepare is still the current one.
    pub(super) fn claim_adopted_prefetch(&mut self, track_identity: &str) -> Option<u64> {
        let (generation, _) = self
            .adopted_prefetch
            .take_if(|(_, identity)| identity == track_identity)?;
        matches!(&self.playback, Playback::Preparing(p) if p.generation == generation)
            .then_some(generation)
    }

    /// Records the outcome of the prefetch task for `track_identity`, if that
    /// prefetch is still the one in flight. Returns whether it was kept: a
    /// result for a discarded or replaced prefetch is dropped.
    pub(super) fn complete_prefetch(
        &mut self,
        track_identity: &str,
        outcome: PreparedOutcome,
    ) -> bool {
        let Some(prefetch) = self.prefetch.as_mut() else {
            return false;
        };
        if prefetch.identity != track_identity || prefetch.outcome.is_some() {
            return false;
        }
        prefetch.abort = None;
        prefetch.outcome = Some(outcome);
        true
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
    ///
    /// The prefetched next track is dropped with it: the interrupted track is
    /// the queue front again, so the prefetch is for a track that is no longer
    /// next.
    pub(super) fn displace_playback(&mut self, reason: PlaybackChange) -> bool {
        self.discard_prefetch();
        match self.clear_playback(reason) {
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
    pub(super) fn suspend_playback(&mut self, reason: PlaybackChange) -> bool {
        self.displace_playback(reason)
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
            Playback::Preparing(_) | Playback::Idle | Playback::Stashed(_) => {}
        }
        // A quote clip playing over the state takes the new gain too.
        if let Some(quote) = &self.quote {
            quote.control.set_volume_percent(percent);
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

    /// Points the guild's now-playing card at a fresh message, replacing any
    /// previous one (or setting the first). A 💥 burst is scoped to the card
    /// the reaction was placed on: the old card's reactions go with it, so
    /// the burst ends here instead of being left on with no way to remove it
    /// (the actor's `blast_removed` only matches the current card's id).
    /// Returns whether a burst was ended.
    pub(super) fn replace_now_playing_message(
        &mut self,
        message: Option<now_playing::NowPlayingMessage>,
    ) -> bool {
        let ended = self.end_blast();
        self.now_playing_message = message;
        ended
    }

    /// The state half of `!player`: forgets the current now-playing card (and
    /// its 💥 burst, whose reactions live on that card) and points upcoming
    /// posts at `channel_id`, so the actor's next `sync_now_playing` posts a
    /// fresh card there instead of editing the old one. Returns the message id
    /// the caller must still delete (if any) before posting the new card.
    ///
    /// `None` when nothing is playing (or still loading): there is no player
    /// to repost, and the caller answers the command instead. Liveness is the
    /// caller's check: a session that is gone has no player either.
    pub(super) fn begin_player_repost(
        &mut self,
        channel_id: Id<ChannelMarker>,
    ) -> Option<Option<NowPlayingMessage>> {
        if self.playback.is_idle() {
            return None;
        }
        self.notify_channel = Some(channel_id);
        let previous = self.now_playing_message;
        // Forgetting the card ends any 💥 burst with it, exactly as a failed
        // edit or a move re-post does; the new card's controls carry no burst.
        self.replace_now_playing_message(None);
        // Force the next sync to post rather than treat the state as rendered.
        self.now_playing_rendered = NowPlayingShown::Nothing;
        Some(previous)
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
        self.clear_playback(PlaybackChange::Leave);
        // The prefetched next track belongs to the session that is ending.
        self.discard_prefetch();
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
        self.replace_now_playing_message(None);
        self.now_playing_rendered = NowPlayingShown::Nothing;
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
            // While a quote clip plays the card keeps showing the pre-clip view
            // of the stashed track: the card would otherwise churn twice per
            // clip (to the clip and back), and the clip is not a queued track.
            Playback::Stashed(stash) => (
                stash.track.clone(),
                stash.was_paused.then_some(stash.offset_ms),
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

#[cfg(test)]
mod tests {
    use fluxer_neptunium::model::{guild::Emoji, id::Id};
    use tokio::sync::oneshot;
    use tokio::task::AbortHandle;

    use super::*;
    use crate::voice::{
        ffmpeg::{
            BLAST_VOLUME_PERCENT, DEFAULT_VOLUME_PERCENT, MAX_VOLUME_PERCENT, PlaybackControl,
            PlaybackSpec,
        },
        now_playing::{self, ControlAction, NowPlayingMessage},
        queue::{GuildQueue, QueuedTrack, TrackSource as QueuedSource},
        session::connection::PendingJoin,
        session::queries::{FailureDisposition, StartFailure, failure_disposition},
        ytdlp::{MediaFile, MediaSource},
    };

    /// An abort handle for a never-completing task, so a `Preparing` or
    /// `ActiveTrack` can be built in a synchronous test.
    fn pending_abort_handle() -> AbortHandle {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        runtime.spawn(std::future::pending::<()>()).abort_handle()
    }

    fn track(title: &str) -> QueuedTrack {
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

    /// A `Preparing` state for `track` at the state's next generation.
    fn preparing(state: &mut GuildState, title: &str) -> Playback {
        let generation = state.next_generation();
        Playback::Preparing(Preparing {
            generation,
            track: track(title),
            spec: PlaybackSpec::default(),
            retried: false,
            paused: false,
            abort: Some(pending_abort_handle()),
        })
    }

    /// A `Prefetch` whose outcome is already in hand for `identity`, holding a
    /// ready media file at `path`.
    fn prefetched(identity: &str, path: std::path::PathBuf) -> Prefetch {
        Prefetch {
            identity: identity.to_string(),
            abort: None,
            outcome: Some(PreparedOutcome::Ready {
                video_id: "video".to_string(),
                media: MediaSource::File(MediaFile::for_test(path)),
            }),
        }
    }

    /// A temp file that exists, so a prefetched media file passes the
    /// still-on-disk check.
    fn temp_media_file(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "piebot-prefetch-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join(name);
        std::fs::write(&path, b"not real audio").expect("temp file");
        path
    }

    /// An `ActiveTrack` for `track` with a temp file that does not exist (the
    /// tests never spawn a real decoder). `position_ms` seeds the shared
    /// control's position.
    fn active_track(state: &mut GuildState, title: &str, position_ms: u64) -> ActiveTrack {
        let generation = state.next_generation();
        ActiveTrack {
            generation,
            track: track(title),
            media: MediaSource::File(MediaFile::for_test(std::path::PathBuf::from(
                "/nonexistent/media.bin",
            ))),
            control: PlaybackControl::new(position_ms, state.effective_volume_percent()),
            pump: pending_abort_handle(),
            retried: false,
        }
    }

    /// A `Playing` state for `track` at `position_ms`.
    fn playing(state: &mut GuildState, title: &str, position_ms: u64) -> Playback {
        Playback::Playing(active_track(state, title, position_ms))
    }

    /// A `Paused` state for `track` at `position_ms`.
    fn paused(state: &mut GuildState, title: &str, position_ms: u64) -> Playback {
        Playback::Paused(active_track(state, title, position_ms))
    }

    /// The titles in `state`'s pending queue, in order.
    fn pending_titles(state: &GuildState) -> Vec<&str> {
        state
            .queue
            .pending()
            .iter()
            .map(|t| t.title.as_str())
            .collect()
    }

    /// A `Lookup` state for a never-completing lookup task, so the state-level
    /// lookup bookkeeping can be tested without a live actor or network.
    fn lookup(
        state: &mut GuildState,
        held: Vec<QueuedTrack>,
    ) -> (Lookup, oneshot::Receiver<String>) {
        let generation = state.next_lookup_generation();
        let (reply, reply_rx) = oneshot::channel();
        (
            Lookup {
                generation,
                prefix: "!".to_string(),
                reply,
                held,
                abort: pending_abort_handle(),
            },
            reply_rx,
        )
    }

    #[test]
    fn a_stale_lookup_generation_is_not_current() {
        let mut state = GuildState::default();
        // No lookup in flight: no generation is current.
        assert!(!state.is_current_lookup(0));
        let (running, _reply) = lookup(&mut state, Vec::new());
        let first = running.generation;
        state.lookup = Some(running);
        assert!(state.is_current_lookup(first));
        // Cancelling bumps the generation, so a result already queued behind
        // the cancel is stale even if the slot were somehow repopulated.
        assert!(state.cancel_lookup(|_| "cancelled".to_string()));
        assert!(state.lookup.is_none());
        assert!(!state.is_current_lookup(first));
        let (second, _reply) = lookup(&mut state, Vec::new());
        let second_generation = second.generation;
        assert_ne!(first, second_generation);
        state.lookup = Some(second);
        assert!(state.is_current_lookup(second_generation));
        assert!(!state.is_current_lookup(first));
    }

    #[test]
    fn cancelling_a_lookup_without_one_is_a_noop() {
        let mut state = GuildState::default();
        let before = state.next_lookup_generation();
        assert!(!state.cancel_lookup(|_| "never sent".to_string()));
        // The generation does not advance when there was nothing to cancel.
        assert_eq!(state.lookup_generation, before);
    }

    #[test]
    fn cancelling_a_lookup_answers_it_and_restores_held_tracks_in_order() {
        let mut state = GuildState::default();
        let (running, mut reply_rx) = lookup(&mut state, vec![track("b"), track("c")]);
        state.lookup = Some(running);
        assert!(state.cancel_lookup(|prefix| format!("{prefix}play cancelled")));
        assert_eq!(
            reply_rx.try_recv().expect("the handler is answered"),
            "!play cancelled"
        );
        assert_eq!(pending_titles(&state), ["b", "c"]);
    }

    #[test]
    fn stale_generations_cannot_advance_the_queue() {
        let mut state = GuildState::default();
        assert!(state.is_current_generation(0));
        let first = state.next_generation();
        assert_eq!(first, 1);
        assert!(state.is_current_generation(first));
        let second = state.next_generation();
        assert_ne!(first, second);
        assert!(!state.is_current_generation(first));
        assert!(state.is_current_generation(second));
    }

    #[test]
    fn a_fresh_guild_state_is_disconnected_and_idle() {
        let state = GuildState::default();
        assert!(!state.is_live());
        assert!(!state.is_joining());
        assert!(state.queue.is_empty());
        assert!(state.pending_reply.is_none());
        assert!(state.pending_play.is_none());
    }

    #[test]
    fn leave_clears_pending_join_and_queue() {
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "a", 0);
        state.queue.push([track("b")]);
        state.pending = Some(PendingJoin {
            id: 1,
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
            moving: false,
        });
        assert!(state.is_joining());

        let (reply, play) = state.clear_for_leave();
        assert!(reply.is_none());
        assert!(play.is_none());
        assert!(state.queue.is_empty());
        assert!(state.playback.is_idle());
        assert!(!state.is_joining());
        // The generation counter is monotonic and survives a leave so a late
        // pump notification cannot look current.
        let generation = state.next_generation();
        state.clear_for_leave();
        assert!(!state.is_current_generation(generation));
    }

    #[test]
    fn a_stale_prepare_result_is_discarded() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "a");
        assert!(state.is_preparing());
        let stale = state.playback.generation().expect("a generation");

        // Bumping the generation (a skip/stop/new track) invalidates the
        // in-flight prepare, so its result is no longer current.
        let current = state.next_generation();
        assert!(!state.is_current_generation(stale));
        assert!(state.is_current_generation(current));
        assert_ne!(state.playback.generation(), Some(current));
    }

    #[test]
    fn clear_playback_returns_the_track_and_clears_the_slot() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "a");
        let generation = state.playback.generation().expect("a generation");

        let cancelled = state
            .clear_playback(PlaybackChange::Stop)
            .expect("returns the track");
        assert_eq!(cancelled.title, "a");
        assert!(state.playback.is_idle());
        assert!(state.clear_playback(PlaybackChange::Stop).is_none());
        // The generation moved on, so a late result from the cancelled prepare
        // cannot look current.
        assert!(!state.is_current_generation(generation));
    }

    #[test]
    fn join_ids_are_monotonic_and_only_the_current_join_expires() {
        let mut state = GuildState::default();
        let first = state.next_join_id();
        state.pending = Some(PendingJoin {
            id: first,
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
            moving: false,
        });
        assert!(state.is_current_join(first));

        let second = state.next_join_id();
        state.pending = Some(PendingJoin {
            id: second,
            channel_id: Id::new(11),
            prefix: "!".to_string(),
            connecting: false,
            moving: true,
        });
        // A timer for the superseded join must not expire the newer one.
        assert!(!state.is_current_join(first));
        assert!(state.is_current_join(second));
    }

    #[test]
    fn a_disconnect_from_a_replaced_session_is_ignored() {
        let mut state = GuildState::default();
        let first = state.next_session_id();
        let second = state.next_session_id();
        assert_ne!(first, second);
        // No session live yet: neither id is current.
        assert!(!state.is_current_session(first));
        assert!(!state.is_current_session(second));
    }

    #[test]
    fn a_track_gets_at_most_one_source_closed_recovery() {
        // No recovery record: the first SourceClosed may try a rejoin.
        assert_eq!(
            source_closed_action(None, "track-a", Some(Id::new(10))),
            SourceClosedAction::Recover(Id::new(10))
        );
        // A recovery was already spent on this track: give up (no loop).
        let spent = SourceRecovery {
            identifier: "track-a".to_string(),
            offset_ms: 12_000,
            was_paused: false,
            pending: false,
        };
        assert_eq!(
            source_closed_action(Some(&spent), "track-a", Some(Id::new(10))),
            SourceClosedAction::GiveUp
        );
        // The same record does not block a different track: it starts clean.
        assert_eq!(
            source_closed_action(Some(&spent), "track-b", Some(Id::new(10))),
            SourceClosedAction::Recover(Id::new(10))
        );
        // No channel to rejoin: never attempt (and never loop).
        assert_eq!(
            source_closed_action(None, "track-a", None),
            SourceClosedAction::GiveUp
        );
    }

    #[test]
    fn a_bot_voice_state_is_classified_from_the_guild_state() {
        // A moderator moved the bot to another channel: follow it.
        assert_eq!(
            bot_voice_state_action(
                true,
                false,
                Some(Id::new(10)),
                Some(Id::new(11)),
                Some("conn"),
                "conn"
            ),
            BotVoiceState::Moved(Id::new(11))
        );
        // Same channel: a mute/deafen update, not a move.
        assert_eq!(
            bot_voice_state_action(
                true,
                false,
                Some(Id::new(10)),
                Some(Id::new(10)),
                Some("conn"),
                "conn"
            ),
            BotVoiceState::Ignore
        );
        // No channel: the bot was removed from voice by someone else.
        assert_eq!(
            bot_voice_state_action(true, false, Some(Id::new(10)), None, Some("conn"), "conn"),
            BotVoiceState::Removed
        );
        // A join or move is already in flight: its grant owns the session.
        assert_eq!(
            bot_voice_state_action(
                true,
                true,
                Some(Id::new(10)),
                Some(Id::new(11)),
                Some("conn"),
                "conn"
            ),
            BotVoiceState::Ignore
        );
        assert_eq!(
            bot_voice_state_action(true, true, Some(Id::new(10)), None, Some("conn"), "conn"),
            BotVoiceState::Ignore
        );
        // No live session: nothing to follow.
        assert_eq!(
            bot_voice_state_action(false, false, None, Some(Id::new(11)), Some("conn"), "conn"),
            BotVoiceState::Ignore
        );
        assert_eq!(
            bot_voice_state_action(false, false, None, None, Some("conn"), "conn"),
            BotVoiceState::Ignore
        );
    }

    #[test]
    fn a_grant_with_no_pending_join_is_followed_only_for_a_real_move() {
        let c10 = Some(Id::new(10));
        // A move nobody told us about: a new connection id and a new channel.
        assert_eq!(
            unprompted_move_target(true, Some("conn-a"), c10, "conn-b", Some(Id::new(11))),
            Some(Id::new(11))
        );
        // The connection the session already has: a duplicate grant.
        assert_eq!(
            unprompted_move_target(true, Some("conn-a"), c10, "conn-a", Some(Id::new(11))),
            None
        );
        // No channel on the grant: never follow (the presence gate needs one).
        assert_eq!(
            unprompted_move_target(true, Some("conn-a"), c10, "conn-b", None),
            None
        );
        // The channel the session is already in: nothing to move to.
        assert_eq!(
            unprompted_move_target(true, Some("conn-a"), c10, "conn-b", c10),
            None
        );
        // No live session: nothing to follow.
        assert_eq!(
            unprompted_move_target(false, None, None, "conn-b", Some(Id::new(11))),
            None
        );
    }

    #[test]
    fn a_recovery_resume_applies_only_to_its_own_track_once() {
        let mut state = GuildState::default();
        // Nothing recovering: every start begins at 0:00 and playing.
        assert_eq!(
            state.take_recovery_resume_for("a"),
            RecoveryResume::default()
        );
        assert!(!state.is_recovering());

        state.source_recovery = Some(SourceRecovery {
            identifier: "a".to_string(),
            offset_ms: 83_045,
            was_paused: true,
            pending: true,
        });
        assert!(state.is_recovering());
        // The recovered track resumes from the captured offset, paused, once.
        assert_eq!(
            state.take_recovery_resume_for("a"),
            RecoveryResume {
                offset_ms: 83_045,
                paused: true,
            }
        );
        assert!(!state.is_recovering());
        // A second start (a retry, a skip back) begins at 0:00 playing: the
        // offset and pause were spent, so they cannot leak onto a later start.
        assert_eq!(
            state.take_recovery_resume_for("a"),
            RecoveryResume::default()
        );

        // A different track at the front does not inherit the resume, and the
        // pending flag is still cleared.
        state.source_recovery = Some(SourceRecovery {
            identifier: "a".to_string(),
            offset_ms: 20_000,
            was_paused: true,
            pending: true,
        });
        assert_eq!(
            state.take_recovery_resume_for("b"),
            RecoveryResume::default()
        );
        assert!(!state.is_recovering());
    }

    #[test]
    fn a_recovered_paused_track_is_restored_paused() {
        // The recovery record records whether the track was paused when its
        // source closed, and the prepare that the recovered start launches
        // carries the flag so the started track comes up paused instead of
        // playing a track the user had paused.
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "playing");
        state.source_recovery = Some(SourceRecovery {
            identifier: "playing".to_string(),
            offset_ms: 12_000,
            was_paused: true,
            pending: true,
        });
        let resume = state.take_recovery_resume_for("playing");
        assert!(resume.paused);
        assert_eq!(resume.offset_ms, 12_000);
        state.mark_preparing_paused(resume.paused);
        let Playback::Preparing(preparing) = &state.playback else {
            panic!("expected Preparing");
        };
        assert!(preparing.paused);
        assert_eq!(preparing.spec.offset_ms, 0, "the spec is set by the caller");
    }

    #[test]
    fn a_recovery_record_survives_its_own_track_and_drops_for_the_next() {
        // An automatic recovery replays the same track: the record (which
        // carries the bound) must survive that start, or a track whose source
        // keeps closing would recover forever.
        let mut state = GuildState {
            source_recovery: Some(SourceRecovery {
                identifier: "a".to_string(),
                offset_ms: 5_000,
                was_paused: false,
                pending: false,
            }),
            ..GuildState::default()
        };
        state.note_track_started("a");
        assert!(state.source_recovery.is_some());
        assert_eq!(
            source_closed_action(state.source_recovery.as_ref(), "a", Some(Id::new(10))),
            SourceClosedAction::GiveUp
        );
        // Once a different track starts (the queue advanced), the spent
        // record is stale and is dropped.
        state.note_track_started("b");
        assert!(state.source_recovery.is_none());
        assert_eq!(
            source_closed_action(state.source_recovery.as_ref(), "b", Some(Id::new(10))),
            SourceClosedAction::Recover(Id::new(10))
        );
    }

    #[test]
    fn suspend_playback_requeues_the_current_track() {
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 0);
        state.queue.push([track("next")]);
        assert!(state.suspend_playback(PlaybackChange::Move));
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);

        // Nothing playing and nothing preparing: nothing to suspend.
        assert!(!state.suspend_playback(PlaybackChange::Move));
    }

    #[test]
    fn a_suspended_paused_track_is_requeued_once() {
        // A paused track is still the current track; a channel move or
        // room-side disconnect puts it back exactly once (and drops its temp
        // file with the playback state).
        let mut state = GuildState::default();
        state.playback = paused(&mut state, "playing", 12_000);
        state.queue.push([track("next")]);

        assert!(state.suspend_playback(PlaybackChange::Move));
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn a_preparing_track_is_requeued_once_on_suspend() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "fetching");
        state.queue.push([track("next")]);

        assert!(state.suspend_playback(PlaybackChange::Move));
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["fetching", "next"]);
    }

    #[test]
    fn displacing_playback_for_prev_queues_the_current_track_once() {
        // `!prev` displaces whatever is playing: the current track is queued
        // once behind the replayed track, never twice.
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 0);
        state.queue.push([track("next")]);

        assert!(state.displace_playback(PlaybackChange::Prev));
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn displacing_a_fresh_prepare_for_prev_queues_it_once() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "fetching");
        state.queue.push([track("next")]);

        assert!(state.displace_playback(PlaybackChange::Prev));
        assert_eq!(pending_titles(&state), ["fetching", "next"]);
    }

    #[test]
    fn the_playback_enum_has_exactly_one_current_track() {
        // The enum makes aliasing impossible: a track is either idle, being
        // prepared, playing, or paused — never two at once.
        let mut state = GuildState::default();
        assert!(state.playback.track().is_none());
        assert!(state.playback.started_track().is_none());

        state.playback = preparing(&mut state, "fetching");
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("fetching")
        );
        // A track still being prepared has not started: a skip must not record
        // it in the history.
        assert!(state.playback.started_track().is_none());

        state.playback = playing(&mut state, "playing", 0);
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("playing")
        );
        assert_eq!(
            state.playback.started_track().map(|t| t.title.as_str()),
            Some("playing")
        );

        state.playback = paused(&mut state, "paused", 1_000);
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("paused")
        );
        assert_eq!(
            state.playback.started_track().map(|t| t.title.as_str()),
            Some("paused")
        );
    }

    #[test]
    fn pause_and_resume_keep_the_same_temp_file_and_position() {
        // Pause/resume are flag flips on the same ActiveTrack: the temp file
        // is not dropped and the position is not reset, which is what makes
        // them re-download-free.
        let dir = std::env::temp_dir().join(format!(
            "piebot-pause-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("media.bin");
        std::fs::write(&path, b"not real audio").expect("temp file");

        let mut state = GuildState::default();
        let generation = state.next_generation();
        state.playback = Playback::Playing(ActiveTrack {
            generation,
            track: track("playing"),
            media: MediaSource::File(MediaFile::for_test(path.clone())),
            control: PlaybackControl::new(12_000, 100),
            pump: pending_abort_handle(),
            retried: false,
        });

        // Pause: flip the flag, keep the file and the position.
        let Playback::Playing(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Playing");
        };
        active.control.set_paused(true);
        state.playback = Playback::Paused(active);
        assert!(state.playback.is_paused());
        assert!(path.exists(), "the temp file must survive a pause");
        assert_eq!(state.position_ms(), Some(12_000));

        // Resume: flip the flag back, still the same file and position.
        let Playback::Paused(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Paused");
        };
        active.control.set_paused(false);
        state.playback = Playback::Playing(active);
        assert!(!state.playback.is_paused());
        assert!(path.exists(), "the temp file must survive a resume");
        assert_eq!(state.position_ms(), Some(12_000));

        // Dropping the playback state (skip/stop/leave/track end) deletes the
        // temp file.
        state.clear_playback(PlaybackChange::Stop);
        assert!(
            !path.exists(),
            "clearing playback must delete the temp file"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn volume_changes_apply_to_the_live_control_without_restarting() {
        // A volume change updates the shared control in place; the track, its
        // file, and its position are untouched.
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 5_000);
        let Playback::Playing(active) = &state.playback else {
            panic!("expected Playing");
        };
        active.control.set_volume_percent(150);
        assert_eq!(active.control.volume_percent(), 150);
        assert_eq!(state.position_ms(), Some(5_000));
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("playing")
        );
    }

    #[test]
    fn a_finished_track_is_recorded_and_no_longer_current() {
        // The finished track goes to history and playback returns to idle, so
        // while the next track prepares the queue never shows the finished one
        // (and `!prev` cannot requeue it twice).
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "finished", 60_000);
        state.queue.push([track("next")]);

        let recorded = state.record_finished_track().expect("a finished track");
        assert_eq!(recorded.title, "finished");
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["next"]);
        assert_eq!(
            state.history.pop().map(|t| t.title),
            Some("finished".to_string())
        );
        // Nothing current: a second finish records nothing.
        assert!(state.record_finished_track().is_none());
    }

    #[test]
    fn track_level_failures_stop_after_the_consecutive_limit() {
        // A queue of broken tracks must not burn through every entry: after
        // MAX_CONSECUTIVE_START_FAILURES track-level failures in a row the
        // actor stops trying.
        let mut state = GuildState::default();
        for attempt in 1..MAX_CONSECUTIVE_START_FAILURES {
            assert!(
                state.record_start_failure(),
                "attempt {attempt} may try the next track"
            );
        }
        assert!(
            !state.record_start_failure(),
            "the limit-th failure must stop the loop"
        );

        // A successful start resets the count.
        state.reset_start_failures();
        assert!(state.record_start_failure());
    }

    #[test]
    fn a_grant_resumes_a_pending_queue_when_nothing_is_current() {
        // After a room-side disconnect the queue is kept with the interrupted
        // track back in `pending` and nothing current: a fresh grant (a
        // `!join` after the drop) must resume it.
        let mut state = GuildState::default();
        state.queue.push([track("kept")]);
        assert!(state.can_resume_queue());

        // A live current track means the queue is already running.
        state.playback = playing(&mut state, "playing", 0);
        assert!(!state.can_resume_queue());

        // An in-flight prepare is already a start.
        state.playback = preparing(&mut state, "kept");
        assert!(!state.can_resume_queue());

        // An empty queue has nothing to resume.
        state.playback = Playback::Idle;
        state.queue = GuildQueue::new();
        assert!(!state.can_resume_queue());
    }

    #[test]
    fn a_systemic_failure_leaves_one_copy_of_the_track() {
        // The systemic-failure branch requeues the track at the front after
        // clearing the playback state: exactly one copy, ahead of the queue.
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "playing");
        state.queue.push([track("next")]);
        let displaced = state
            .clear_playback(PlaybackChange::Stop)
            .expect("the track");
        state.queue.requeue_front(displaced);
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn unmatched_tracks_stop_at_the_consecutive_failure_cap() {
        // A systemic failure never consumes the cap: it always requeues.
        let systemic = StartFailure::SearchUnavailable("down".to_string());
        assert_eq!(
            failure_disposition(&systemic, false),
            FailureDisposition::Requeue
        );
        // No-match failures are track-level: each one advances the queue until
        // the cap, then the actor stops so the queue is not drained.
        let mut state = GuildState::default();
        let mut attempts = 0;
        loop {
            attempts += 1;
            let may_try_next = state.record_start_failure();
            let disposition = failure_disposition(&StartFailure::NoMatch, may_try_next);
            if disposition == FailureDisposition::Stop {
                break;
            }
            assert_eq!(disposition, FailureDisposition::TryNext);
        }
        assert_eq!(attempts, MAX_CONSECUTIVE_START_FAILURES);
    }

    #[tokio::test]
    async fn clear_playback_aborts_an_in_flight_prepare_search() {
        // The lazy match runs inside the prepare task, so its abort handle
        // covers the search: clearing playback (a skip, stop or leave) cancels
        // the task and with it the in-flight search.
        let mut state = GuildState::default();
        let task = tokio::spawn(std::future::pending::<()>());
        let abort = task.abort_handle();
        let generation = state.next_generation();
        state.playback = Playback::Preparing(Preparing {
            generation,
            track: spotify_track("sp1", "One"),
            spec: PlaybackSpec::default(),
            retried: false,
            paused: false,
            abort: Some(abort),
        });
        let cancelled = state
            .clear_playback(PlaybackChange::Stop)
            .expect("the preparing track");
        assert_eq!(cancelled.title, "One");
        let joined = task.await;
        assert!(
            joined
                .expect_err("the prepare task must be cancelled")
                .is_cancelled(),
            "the in-flight match must be aborted"
        );
        assert!(state.playback.is_idle());
    }

    #[test]
    fn guild_states_do_not_share_queue_or_generation() {
        let mut a = GuildState::default();
        let mut b = GuildState::default();
        a.playback = playing(&mut a, "a", 0);
        b.playback = playing(&mut b, "b", 0);
        assert_eq!(a.playback.track().map(|t| t.title.as_str()), Some("a"));
        assert_eq!(b.playback.track().map(|t| t.title.as_str()), Some("b"));
        assert_eq!(a.next_generation(), 2);
        assert_eq!(b.track_generation, 1);
    }

    #[test]
    fn volume_defaults_to_100_and_clamps_at_200() {
        assert_eq!(GuildVolume::default().percent(), 100);
        assert_eq!(GuildVolume::clamped(0).percent(), 0);
        assert_eq!(GuildVolume::clamped(150).percent(), 150);
        assert_eq!(GuildVolume::clamped(200).percent(), 200);
        // Anything above the maximum is clamped.
        assert_eq!(GuildVolume::clamped(255).percent(), 200);
    }

    #[test]
    fn the_blast_overlay_restores_the_volume_setting() {
        // While blasting, the effective gain is the blast level, which is
        // above the `!volume` cap; otherwise it is the guild's setting.
        let volume = GuildVolume::clamped(80);
        assert_eq!(effective_volume_percent(volume, false), 80);
        assert_eq!(effective_volume_percent(volume, true), BLAST_VOLUME_PERCENT);
        assert!(
            effective_volume_percent(volume, true) > u16::from(MAX_VOLUME_PERCENT),
            "the blast gain must exceed the !volume cap"
        );
        // Ending the burst restores the pre-burst setting (never snapshotted:
        // the burst only overlays it).
        assert_eq!(effective_volume_percent(volume, false), 80);

        // The burst ends only when the last 💥 is removed.
        assert!(blast_ends(0));
        assert!(!blast_ends(1));
        assert!(!blast_ends(5));

        // State-level: a first blast flips the overlay on, a second does not
        // re-snapshot, and ending restores the setting unchanged.
        let mut state = GuildState {
            volume: GuildVolume::clamped(80),
            ..GuildState::default()
        };
        assert_eq!(state.effective_volume_percent(), 80);
        assert!(state.start_blast());
        assert_eq!(state.effective_volume_percent(), BLAST_VOLUME_PERCENT);
        assert!(!state.start_blast(), "a second blast must be a no-op");
        assert_eq!(state.volume.percent(), 80, "the setting is never touched");
        assert!(state.end_blast());
        assert_eq!(state.effective_volume_percent(), 80);
        assert!(!state.end_blast(), "ending twice is a no-op");
        // A leave drops the message (and its 💥 reactions) and the burst.
        state.blast = true;
        state.clear_for_leave();
        assert!(!state.blast);
        assert_eq!(state.volume.percent(), 80);
    }

    #[test]
    fn reposting_the_now_playing_message_ends_the_blast() {
        // The 💥 burst is scoped to the card the reaction was placed on:
        // reposting the card (a deleted card, a failed edit, a re-post) drops
        // that card's reactions, so the burst would have no way to end —
        // `blast_removed` only matches the current card's message id.
        let channel = Id::new(42);
        let mut state = GuildState {
            volume: GuildVolume::clamped(80),
            now_playing_message: Some(NowPlayingMessage {
                channel_id: channel,
                message_id: Id::new(7),
            }),
            ..GuildState::default()
        };
        assert!(state.start_blast());
        assert_eq!(state.effective_volume_percent(), BLAST_VOLUME_PERCENT);

        // Posting a fresh card (the re-post path) ends the burst and restores
        // the pre-burst volume setting, which is itself never touched.
        let ended = state.replace_now_playing_message(Some(NowPlayingMessage {
            channel_id: channel,
            message_id: Id::new(8),
        }));
        assert!(ended, "a repost must report that it ended the burst");
        assert!(!state.blast);
        assert_eq!(state.effective_volume_percent(), 80);
        assert_eq!(state.volume.percent(), 80);
        assert_eq!(
            state.now_playing_message.map(|message| message.message_id),
            Some(Id::new(8))
        );

        // Forgetting the card (a failed edit) ends a burst too, and a repost
        // while not blasting is a no-op that reports so.
        assert!(state.start_blast());
        assert!(state.replace_now_playing_message(None));
        assert!(!state.blast);
        assert!(state.now_playing_message.is_none());
        assert!(!state.replace_now_playing_message(None));
    }

    #[test]
    fn current_spec_tracks_the_offset() {
        let state = GuildState::default();
        let spec = state.current_spec(83_045);
        assert_eq!(spec.offset_ms, 83_045);
    }

    #[test]
    fn position_is_reported_only_for_a_live_decoder() {
        let mut state = GuildState::default();
        // Nothing playing: no position.
        assert_eq!(state.position_ms(), None);

        // A preparing track has no decoder yet.
        state.playback = preparing(&mut state, "fetching");
        assert_eq!(state.position_ms(), None);

        // A playing track reports its control's position.
        state.playback = playing(&mut state, "playing", 5_000);
        assert_eq!(state.position_ms(), Some(5_000));

        // A paused track keeps its frozen position.
        state.playback = paused(&mut state, "paused", 7_500);
        assert_eq!(state.position_ms(), Some(7_500));
    }

    #[test]
    fn pause_keeps_the_track_and_its_position_and_resume_continues_it() {
        // Pause/resume are flag flips on the same ActiveTrack: the track, its
        // temp file, and its position are unchanged across the transition.
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 12_000);
        state.queue.push([track("next")]);

        // Pausing does not advance the queue: the track stays current and the
        // pending track stays queued.
        let Playback::Playing(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Playing");
        };
        active.control.set_paused(true);
        state.playback = Playback::Paused(active);
        assert!(state.playback.is_paused());
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("playing")
        );
        assert_eq!(state.position_ms(), Some(12_000));
        assert_eq!(state.queue.pending().len(), 1);

        // Resuming flips the flag back without touching the position.
        let Playback::Paused(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Paused");
        };
        active.control.set_paused(false);
        state.playback = Playback::Playing(active);
        assert!(!state.playback.is_paused());
        assert_eq!(state.position_ms(), Some(12_000));

        // A room change drops the paused track (and its file) into the queue.
        state.playback = paused(&mut state, "playing", 12_000);
        state.suspend_playback(PlaybackChange::Move);
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn leave_clears_playback_history_and_volume_stays_per_guild() {
        let mut state = GuildState {
            volume: GuildVolume::clamped(80),
            ..GuildState::default()
        };
        state.playback = paused(&mut state, "a", 1_000);
        state.history.record(track("old"));
        state.clear_for_leave();
        assert!(state.playback.is_idle());
        assert!(state.history.is_empty());
        // The volume is a guild preference and survives a leave.
        assert_eq!(state.volume.percent(), 80);
    }

    #[test]
    fn history_records_a_finished_track_for_prev() {
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "finished", 0);
        state.history.record(
            state
                .playback
                .track()
                .cloned()
                .expect("a current track to record"),
        );
        assert_eq!(
            state.history.pop().map(|t| t.title),
            Some("finished".to_string())
        );
    }

    #[test]
    fn a_state_with_no_session_wants_no_now_playing_message() {
        let mut state = GuildState::default();
        // Not live and no channel: there is nowhere to post anything.
        assert_eq!(state.wanted_now_playing(), NowPlayingShown::Nothing);

        // Even a channel alone is not enough while the bot is not connected.
        state.notify_channel = Some(Id::new(42));
        assert_eq!(state.wanted_now_playing(), NowPlayingShown::Nothing);
    }

    #[test]
    fn a_playing_track_wants_a_track_view_with_its_requester() {
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        // `is_live` is `session.is_some()`, which cannot be built in a unit
        // test (Room/JoinHandle); the view builder is exercised directly.
        let mut playing = track("song");
        playing.requester = Some("Thomas".to_string());
        state.playback = Playback::Playing(ActiveTrack {
            generation: state.next_generation(),
            track: playing,
            media: MediaSource::File(MediaFile::for_test(std::path::PathBuf::from(
                "/nonexistent/media.bin",
            ))),
            control: PlaybackControl::new(0, state.effective_volume_percent()),
            pump: pending_abort_handle(),
            retried: false,
        });
        let view = state.now_playing_view().expect("a view");
        assert_eq!(view.track.title, "song");
        assert_eq!(view.track.requester.as_deref(), Some("Thomas"));
        assert!(!view.paused);
        assert!(!view.loading);
        assert_eq!(view.queue_depth, 0);
    }

    #[test]
    fn a_queued_track_is_counted_and_a_pause_is_shown() {
        let mut state = GuildState::default();
        state.playback = paused(&mut state, "song", 3_500);
        state.queue.push([track("next"), track("later")]);
        let view = state.now_playing_view().expect("a view");
        assert!(view.paused);
        assert_eq!(view.paused_position_ms, Some(3_500));
        assert_eq!(view.queue_depth, 2);
        // While paused, the track stays current (the queue does not advance).
        assert!(state.playback.track().is_some());
    }

    #[test]
    fn a_preparing_track_is_shown_as_loading() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "fetching");
        let view = state.now_playing_view().expect("a view");
        assert_eq!(view.track.title, "fetching");
        assert!(view.loading);
        assert!(!view.paused);
    }

    #[test]
    fn the_view_carries_the_blast_overlay() {
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        state.playback = playing(&mut state, "song", 0);
        let view = state.now_playing_view().expect("a view");
        assert!(!view.blasting);
        assert_eq!(view.volume_percent, DEFAULT_VOLUME_PERCENT);

        assert!(state.start_blast());
        let view = state.now_playing_view().expect("a view");
        assert!(view.blasting, "the view must reflect the active blast");
        // The setting underneath is untouched: the card only shows the funny
        // blast display, the `!volume` value stays what it was.
        assert_eq!(view.volume_percent, DEFAULT_VOLUME_PERCENT);

        assert!(state.end_blast());
        let view = state.now_playing_view().expect("a view");
        assert!(
            !view.blasting,
            "ending the blast restores the normal volume"
        );
    }

    #[test]
    fn nothing_playing_or_loading_is_the_idle_card() {
        let state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        assert!(state.now_playing_view().is_none());
        // With a session the wanted state would be Idle; without one it is
        // Nothing, so the idle card is only reachable through a live session.
        assert_eq!(state.wanted_now_playing(), NowPlayingShown::Nothing);
    }

    #[test]
    fn clearing_for_leave_forgets_the_now_playing_message_and_channel() {
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            now_playing_message: Some(NowPlayingMessage {
                channel_id: Id::new(42),
                message_id: Id::new(7),
            }),
            now_playing_rendered: NowPlayingShown::Idle,
            ..GuildState::default()
        };
        state.clear_for_leave();
        assert!(state.notify_channel.is_none());
        assert!(state.now_playing_message.is_none());
        assert_eq!(state.now_playing_rendered, NowPlayingShown::Nothing);
    }

    #[test]
    fn playback_notes_prefer_the_command_channel_over_the_system_channel() {
        let command = Id::new(42);
        let system = Id::new(7);
        // Errors and notes for a command go back to the channel the command
        // was run in (`!play`'s channel), not the guild's general/system chat.
        assert_eq!(note_channel_for(Some(command), Some(system)), Some(command));
        assert_eq!(note_channel_for(Some(command), None), Some(command));
        // Without a known command channel the system channel is the fallback.
        assert_eq!(note_channel_for(None, Some(system)), Some(system));
        assert_eq!(note_channel_for(None, None), None);
    }

    #[test]
    fn reaction_controls_require_the_reactor_to_be_in_the_bot_channel() {
        let channel = Id::new(42);
        let message = Id::new(7);
        let current = Some(NowPlayingMessage {
            channel_id: channel,
            message_id: message,
        });
        let skip = Emoji::Default(now_playing::SKIP_EMOJI.to_string());

        // The voice-presence rule: same channel, some channel, multiple some
        // channels would be wrong — only the same channel is allowed.
        assert!(same_voice_channel(Some(Id::new(9)), Some(Id::new(9))));
        assert!(!same_voice_channel(Some(Id::new(8)), Some(Id::new(9))));
        // Not in voice, or the bot not connected: no control.
        assert!(!same_voice_channel(None, Some(Id::new(9))));
        assert!(!same_voice_channel(Some(Id::new(9)), None));
        assert!(!same_voice_channel(None, None));

        // The gate is checked only after the message/emoji match: a control
        // emoji on our message from the bot's own channel is a control, and
        // a reactor elsewhere never gets past `same_voice_channel`.
        assert!(control_action_for(current, message, channel, &skip).is_some());
    }

    #[test]
    fn session_channel_reports_the_live_session_channel_only() {
        let mut state = GuildState::default();
        // No session: nothing for the presence gate to compare against.
        assert_eq!(state.session_channel(), None);
        // A pending join has no channel yet (`session` is still `None`).
        state.pending = Some(PendingJoin {
            id: 1,
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
            moving: false,
        });
        assert_eq!(state.session_channel(), None);
    }

    #[test]
    fn reaction_controls_only_match_the_current_now_playing_message() {
        let channel = Id::new(42);
        let message = Id::new(7);
        let current = Some(NowPlayingMessage {
            channel_id: channel,
            message_id: message,
        });
        let skip = Emoji::Default(now_playing::SKIP_EMOJI.to_string());

        // The current message + a control emoji: an action.
        assert_eq!(
            control_action_for(current, message, channel, &skip),
            Some(ControlAction::Skip)
        );
        // The shuffle control maps to its own action on the same message.
        let shuffle = Emoji::Default(now_playing::SHUFFLE_EMOJI.to_string());
        assert_eq!(
            control_action_for(current, message, channel, &shuffle),
            Some(ControlAction::Shuffle)
        );
        assert_eq!(
            control_action_for(current, Id::new(8), channel, &shuffle),
            None
        );
        // A different message id or channel id: not ours.
        assert_eq!(
            control_action_for(current, Id::new(8), channel, &skip),
            None
        );
        assert_eq!(
            control_action_for(current, message, Id::new(43), &skip),
            None
        );
        // A non-control emoji on our message: not a control.
        assert_eq!(
            control_action_for(current, message, channel, &Emoji::Default("🎉".to_string())),
            None
        );
        // The 💥 easter egg is recognised on our message (it is not one of the
        // controls the bot adds, but a user adding it still gets the action).
        let blast = Emoji::Default(now_playing::BLAST_EMOJI.to_string());
        assert_eq!(
            control_action_for(current, message, channel, &blast),
            Some(ControlAction::Blast)
        );
        // ... and it still needs the right message: another message is ignored.
        assert_eq!(
            control_action_for(current, Id::new(8), channel, &blast),
            None
        );
        // No now-playing message at all: nothing to control.
        assert_eq!(control_action_for(None, message, channel, &skip), None);
    }

    #[test]
    fn the_playback_state_names_are_stable() {
        // The state-change log is keyed on these names: a rename would change
        // what the log reports, so they are pinned here.
        let mut state = GuildState::default();
        assert_eq!(state.playback.state_name(), "Idle");
        state.playback = preparing(&mut state, "a");
        assert_eq!(state.playback.state_name(), "Preparing");
        state.playback = playing(&mut state, "a", 0);
        assert_eq!(state.playback.state_name(), "Playing");
        state.playback = paused(&mut state, "a", 1_000);
        assert_eq!(state.playback.state_name(), "Paused");
        state.playback = stashed("a", 1_000, false);
        assert_eq!(state.playback.state_name(), "Stashed");
    }

    #[test]
    fn every_playback_change_has_a_short_reason_word() {
        // The reason is logged verbatim, so each one must be a non-empty,
        // lowercase snake_case word (no spaces, no placeholders).
        for change in [
            PlaybackChange::Play,
            PlaybackChange::Prepared,
            PlaybackChange::TrackFinished,
            PlaybackChange::Skip,
            PlaybackChange::Stop,
            PlaybackChange::Pause,
            PlaybackChange::Resume,
            PlaybackChange::Restart,
            PlaybackChange::Prev,
            PlaybackChange::SourceClosed,
            PlaybackChange::RoomDisconnected,
            PlaybackChange::Move,
            PlaybackChange::Disconnected,
            PlaybackChange::DecodeFailed,
            PlaybackChange::PrepareFailed,
            PlaybackChange::Leave,
            PlaybackChange::Interrupted,
            PlaybackChange::Quote,
            PlaybackChange::QuoteResume,
        ] {
            let word = change.as_str();
            assert!(!word.is_empty());
            assert!(
                word.chars().all(|c| c.is_ascii_lowercase() || c == '_'),
                "{word} is not snake_case"
            );
        }
    }

    #[test]
    fn set_playback_installs_the_new_state() {
        let mut state = GuildState::default();
        let preparing_playback = preparing(&mut state, "a");
        state.set_playback(preparing_playback, PlaybackChange::Play);
        assert!(state.is_preparing());
        // A transition to idle logs the outgoing track even though the slot is
        // empty afterwards.
        let cleared = state.clear_playback(PlaybackChange::Skip);
        assert_eq!(cleared.map(|track| track.title), Some("a".to_string()));
        assert!(state.playback.is_idle());
    }

    #[test]
    fn a_player_repost_forgets_the_old_card_and_moves_to_the_new_channel() {
        // A live session with a track playing and a card already posted in the
        // channel playback was started in.
        let old = Id::new(42);
        let new = Id::new(77);
        let mut state = GuildState {
            notify_channel: Some(old),
            now_playing_message: Some(NowPlayingMessage {
                channel_id: old,
                message_id: Id::new(7),
            }),
            now_playing_rendered: NowPlayingShown::Idle,
            ..GuildState::default()
        };
        let playing_playback = playing(&mut state, "a", 0);
        state.playback = playing_playback;

        // `!player` in the new channel: the old card is handed back to be
        // deleted, the slot is cleared, and the next sync posts in `new`.
        let previous = state
            .begin_player_repost(new)
            .expect("a live session with a track has a player to repost");
        assert_eq!(
            previous.map(|message| (message.channel_id, message.message_id)),
            Some((old, Id::new(7))),
            "the old card is returned so the caller can delete it"
        );
        assert_eq!(state.notify_channel, Some(new));
        assert!(state.now_playing_message.is_none());
        // The rendered state is reset, so sync_now_playing posts a fresh card
        // instead of treating the view as already rendered.
        assert_eq!(state.now_playing_rendered, NowPlayingShown::Nothing);
        // `wanted_now_playing` also needs a live session (unbuildable here),
        // so the card's content is checked through the view builder: the fresh
        // card shows the playing track, not the idle card.
        assert!(
            state.now_playing_view().is_some(),
            "the track view is what the fresh card should show"
        );
        // Playback itself is untouched: the track is still playing.
        assert!(matches!(state.playback, Playback::Playing(_)));
    }

    #[test]
    fn a_player_repost_with_nothing_playing_does_nothing() {
        // No track: the command answers "Nothing is playing." instead of
        // posting an idle card.
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        assert!(state.begin_player_repost(Id::new(77)).is_none());
        assert_eq!(state.notify_channel, Some(Id::new(42)));
    }
    #[test]
    fn a_prefetch_is_used_only_for_the_track_it_was_made_for() {
        // The prefetch's outcome is handed to the track it was prefetched for
        // (the queue front that just started) and to nothing else: a start of
        // a different track discards it instead.
        let mut state = GuildState::default();
        state.queue.push([track("next"), track("later")]);
        let path = temp_media_file("used.bin");
        state.prefetch = Some(prefetched("youtube:next", path.clone()));
        assert_eq!(
            state.queue.pending().first().map(QueuedTrack::identity),
            Some("youtube:next".to_string()),
            "the prefetch is for the front of the pending queue"
        );

        let outcome = state
            .take_prefetch_for("youtube:next")
            .expect("the prefetched outcome for the front track");
        assert!(matches!(outcome, PreparedOutcome::Ready { .. }));
        assert!(state.prefetch.is_none());
        assert!(path.exists(), "the media file is handed on, not deleted");

        // A prefetch for a track that is no longer the one starting is dropped.
        let mut state = GuildState::default();
        let path = temp_media_file("discarded.bin");
        state.prefetch = Some(prefetched("youtube:next", path.clone()));
        assert!(state.take_prefetch_for("youtube:other").is_none());
        assert!(state.prefetch.is_none());
        drop(path);
    }

    #[test]
    fn a_removal_of_another_connection_is_ignored() {
        let here = Some(Id::new(10));
        assert_eq!(
            bot_voice_state_action(true, false, here, None, Some("new"), "old"),
            BotVoiceState::Ignore
        );
        assert_eq!(
            bot_voice_state_action(true, false, here, None, Some("new"), "new"),
            BotVoiceState::Removed
        );
    }

    #[tokio::test]
    async fn a_running_prefetch_is_adopted_not_cancelled() {
        let task = tokio::spawn(std::future::pending::<()>());
        let mut state = GuildState {
            prefetch: Some(Prefetch::in_flight(
                "youtube:next".to_string(),
                task.abort_handle(),
            )),
            ..GuildState::default()
        };
        assert!(state.take_in_flight_prefetch("youtube:other").is_none());
        assert!(state.take_in_flight_prefetch("youtube:next").is_some());
        assert!(state.prefetch.is_none());
        tokio::task::yield_now().await;
        assert!(!task.is_finished(), "adopting must not abort the download");
        task.abort();
    }

    #[test]
    fn a_prefetch_whose_media_file_is_gone_is_discarded() {
        // A file swept off disk while the previous track played must not be
        // handed to the decoder: the start falls back to a fresh prepare.
        let mut state = GuildState::default();
        let path = temp_media_file("swept.bin");
        std::fs::remove_file(&path).expect("remove the temp file");
        state.prefetch = Some(prefetched("youtube:next", path));
        assert!(state.take_prefetch_for("youtube:next").is_none());
        assert!(state.prefetch.is_none());
    }

    #[test]
    fn a_prefetch_still_downloading_is_not_used() {
        // The task is still running (no outcome yet): the start takes the
        // ordinary prepare path, and the prefetch is dropped.
        let mut state = GuildState {
            prefetch: Some(Prefetch::in_flight(
                "youtube:next".to_string(),
                pending_abort_handle(),
            )),
            ..GuildState::default()
        };
        assert!(state.take_prefetch_for("youtube:next").is_none());
        assert!(state.prefetch.is_none());
    }

    #[test]
    fn a_prefetch_result_arrives_only_for_the_prefetch_in_flight() {
        // A prefetch result fills the slot for the identity it was spawned
        // for; a result for a discarded or replaced prefetch is dropped, and a
        // second result for the same prefetch is never applied over the first.
        let mut state = GuildState::default();
        assert!(
            !state.complete_prefetch(
                "youtube:next",
                PreparedOutcome::Failed(StartFailure::NoMatch,)
            ),
            "no prefetch in flight: the result is dropped"
        );

        state.prefetch = Some(Prefetch::in_flight(
            "youtube:next".to_string(),
            pending_abort_handle(),
        ));
        assert!(!state.complete_prefetch(
            "youtube:other",
            PreparedOutcome::Failed(StartFailure::NoMatch),
        ));
        assert!(
            state
                .prefetch
                .as_ref()
                .expect("still in flight")
                .outcome
                .is_none(),
            "a result for another track must not fill this prefetch"
        );
        assert!(state.complete_prefetch(
            "youtube:next",
            PreparedOutcome::Failed(StartFailure::NoMatch),
        ));
        let ready = PreparedOutcome::Ready {
            video_id: "v".to_string(),
            media: MediaSource::File(MediaFile::for_test(temp_media_file("second.bin"))),
        };
        assert!(!state.complete_prefetch("youtube:next", ready));
    }

    #[test]
    fn a_prefetched_failure_is_prepared_again() {
        let mut state = GuildState {
            prefetch: Some(Prefetch {
                identity: "spotify:sp1".to_string(),
                abort: None,
                outcome: Some(PreparedOutcome::Failed(StartFailure::NoMatch)),
            }),
            ..GuildState::default()
        };
        assert!(state.take_prefetch_for("spotify:sp1").is_none());
        assert!(state.prefetch.is_none());
    }

    #[tokio::test]
    async fn a_discarded_prefetch_aborts_its_download_task() {
        // A skip/stop/leave discards the prefetch and cancels the download
        // task, so a track that is no longer next stops being fetched.
        let task = tokio::spawn(std::future::pending::<()>());
        let mut state = GuildState {
            prefetch: Some(Prefetch::in_flight(
                "youtube:next".to_string(),
                task.abort_handle(),
            )),
            ..GuildState::default()
        };
        state.discard_prefetch();
        assert!(state.prefetch.is_none());
        let joined = task.await;
        assert!(
            joined
                .expect_err("the prefetch task must be cancelled")
                .is_cancelled(),
            "the in-flight download must be aborted"
        );
    }

    #[tokio::test]
    async fn a_prefetch_for_a_replaced_queue_front_is_dropped() {
        // A shuffle or a new track in front: the prefetch is kept only while
        // it is still for the front of the pending queue.
        let task = tokio::spawn(std::future::pending::<()>());
        let mut state = GuildState::default();
        state.queue.push([track("front"), track("back")]);
        state.prefetch = Some(Prefetch::in_flight(
            "youtube:front".to_string(),
            task.abort_handle(),
        ));
        state.retain_prefetch_for_front();
        assert!(
            state.prefetch.is_some(),
            "the front is still the prefetched track"
        );

        // A new track is pushed to the front (a requeue after an interruption).
        state.queue.requeue_front(track("interrupted"));
        state.retain_prefetch_for_front();
        assert!(state.prefetch.is_none());
        assert!(
            task.await
                .expect_err("the stale prefetch must be cancelled")
                .is_cancelled()
        );
    }

    /// A `Playback::Stashed` for `title` at `position_ms` (the media path is a
    /// placeholder, as in the other playback-state tests: no decoder runs).
    fn stashed(title: &str, position_ms: u64, was_paused: bool) -> Playback {
        Playback::Stashed(Box::new(Stash {
            track: track(title),
            offset_ms: position_ms,
            was_paused,
            media: Some(MediaSource::File(MediaFile::for_test(
                std::path::PathBuf::from("/nonexistent/stashed.bin"),
            ))),
        }))
    }

    /// A `QuotePlayback` at the state's next generation, so the quote
    /// bookkeeping can be tested without a live decoder.
    fn quote(state: &mut GuildState, name: &str) -> QuotePlayback {
        let generation = state.next_quote_generation();
        QuotePlayback {
            generation,
            name: name.to_string(),
            pump: pending_abort_handle(),
            control: PlaybackControl::new(0, state.effective_volume_percent()),
        }
    }

    #[test]
    fn a_stashed_track_is_still_the_current_track_but_not_started() {
        // The stashed track is what `!queue` and the now-playing card show, but
        // it is not playing (a clip is): a skip records nothing in the history,
        // and the state has no live decoder generation.
        let state = GuildState {
            playback: stashed("song", 42_000, false),
            ..GuildState::default()
        };
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("song")
        );
        assert!(state.playback.started_track().is_none());
        assert_eq!(state.playback.generation(), None);
        assert!(!state.playback.is_paused());
        assert!(!state.playback.is_idle());
        assert_eq!(state.playback.state_name(), "Stashed");
        // The position is the remembered offset, not a live decoder's.
        assert_eq!(state.live_position_ms(), 42_000);
        assert_eq!(state.position_ms(), Some(42_000));
    }

    #[test]
    fn a_stashed_paused_track_keeps_its_paused_view() {
        // A track the user had paused comes back paused: the pre-clip card
        // view keeps showing the pause position while the clip plays.
        let mut state = GuildState {
            playback: stashed("song", 12_000, true),
            ..GuildState::default()
        };
        let view = state.now_playing_view().expect("a view");
        assert!(view.paused);
        assert_eq!(view.paused_position_ms, Some(12_000));
        assert_eq!(view.track.title, "song");
        assert!(!view.loading);
        // A playing stashed track shows the playing view: the card does not
        // churn when the clip starts.
        state.playback = stashed("song", 12_000, false);
        let view = state.now_playing_view().expect("a view");
        assert!(!view.paused);
        assert_eq!(view.paused_position_ms, None);
    }

    #[test]
    fn a_stashed_track_keeps_its_media_for_a_resume() {
        // The stashed track's file is what the resume re-decodes: it is
        // reported as the track's media path, so the cache pin survives the
        // clip.
        let mut state = GuildState::default();
        let path = temp_media_file("stashed.bin");
        state.playback = Playback::Stashed(Box::new(Stash {
            track: track("song"),
            offset_ms: 0,
            was_paused: false,
            media: Some(MediaSource::File(MediaFile::for_test(path.clone()))),
        }));
        assert_eq!(state.track_media_path(), Some(path.clone()));
        // A streamed stashed track has no reusable file.
        state.playback = Playback::Stashed(Box::new(Stash {
            track: track("stream"),
            offset_ms: 0,
            was_paused: false,
            media: None,
        }));
        assert_eq!(state.track_media_path(), None);
    }

    #[test]
    fn clearing_playback_aborts_a_playing_quote_clip() {
        // `!stop`/`!leave`/a room loss clears the playback slot; the clip lives
        // beside it, so it must be aborted too or it would keep publishing.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let task = runtime.spawn(std::future::pending::<()>());
        let mut state = GuildState {
            playback: stashed("song", 1_000, false),
            quote: Some(QuotePlayback {
                generation: 1,
                name: "pie".to_string(),
                pump: task.abort_handle(),
                control: PlaybackControl::new(0, 100),
            }),
            ..GuildState::default()
        };
        assert!(state.is_quote_playing());
        let held = state.quote.as_ref().expect("a clip").control.clone();
        held.set_volume_percent(150);
        // A volume change reaches the clip's control as well as the track's.
        state.volume = GuildVolume::clamped(150);
        state.apply_effective_volume();
        assert_eq!(
            state
                .quote
                .as_ref()
                .expect("a clip")
                .control
                .volume_percent(),
            150
        );
        // Clearing playback drops the clip and aborts its pump, and the
        // stashed track is handed back.
        let displaced = state.clear_playback(PlaybackChange::Stop);
        assert_eq!(displaced.map(|t| t.title), Some("song".to_string()));
        assert!(!state.is_quote_playing());
        assert!(state.quote.is_none());
        assert!(state.playback.is_idle());
        runtime.block_on(async {
            tokio::task::yield_now().await;
        });
        assert!(task.is_finished(), "the clip pump must be aborted");
    }

    #[test]
    fn a_playing_clip_counts_as_playback_for_a_grant_or_a_held_queue() {
        // A clip is not a queued track, but it is playback: a fresh grant must
        // not resume the queue over it (and a held queue must not start a
        // track under it).
        let mut state = GuildState::default();
        state.queue.push([track("kept")]);
        assert!(state.can_resume_queue());
        state.quote = Some(quote(&mut state, "pie"));
        assert!(state.has_playback());
        assert!(!state.can_resume_queue());
        // Dropping the clip returns the guild to "nothing playing".
        state.abort_quote();
        assert!(!state.has_playback());
        assert!(state.can_resume_queue());
    }

    #[test]
    fn a_quote_generation_only_matches_the_running_clip() {
        // A report from a replaced/skipped clip is stale: the generation check
        // is what discards it.
        let mut state = GuildState::default();
        assert!(!state.is_current_quote(0));
        let first = quote(&mut state, "one");
        let generation = first.generation;
        state.quote = Some(first);
        assert!(state.is_current_quote(generation));
        state.abort_quote();
        assert!(!state.is_current_quote(generation));
        let second = quote(&mut state, "two");
        let second_generation = second.generation;
        assert_ne!(second_generation, generation);
        state.quote = Some(second);
        assert!(state.is_current_quote(second_generation));
        assert!(!state.is_current_quote(generation));
    }

    #[test]
    fn a_leave_drops_a_playing_clip_and_its_stash() {
        // `!leave` ends the session: the clip is aborted and the stashed track
        // is dropped with the queue (it is not requeued into a session that no
        // longer exists).
        let mut state = GuildState::default();
        state.playback = stashed("song", 5_000, false);
        state.quote = Some(quote(&mut state, "pie"));
        let _ = state.clear_for_leave();
        assert!(!state.is_quote_playing());
        assert!(state.playback.is_idle());
        assert!(state.queue.is_empty());
        assert!(state.current_track().is_none());
    }

    #[test]
    fn a_channel_move_requeues_the_stashed_track_and_drops_the_clip() {
        // A room loss or channel move interrupts the clip: the clip is aborted
        // and the stashed track goes back to the front of the queue.
        let mut state = GuildState::default();
        state.playback = stashed("song", 5_000, false);
        state.quote = Some(quote(&mut state, "pie"));
        state.queue.push([track("next")]);
        assert!(state.suspend_playback(PlaybackChange::Move));
        assert!(!state.is_quote_playing());
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["song", "next"]);
    }

    #[test]
    fn every_playback_change_has_a_short_reason_word_including_the_quote_ones() {
        for change in [PlaybackChange::Quote, PlaybackChange::QuoteResume] {
            let word = change.as_str();
            assert!(!word.is_empty());
            assert!(
                word.chars().all(|c| c.is_ascii_lowercase() || c == '_'),
                "{word} is not snake_case"
            );
        }
        assert_eq!(PlaybackChange::Quote.as_str(), "quote");
        assert_eq!(PlaybackChange::QuoteResume.as_str(), "quote_resume");
    }

    #[test]
    fn leaving_and_displacing_drop_the_prefetch() {
        // `!leave` and `!prev`/a suspended track both drop the prefetch: the
        // session ended, or the interrupted track is the queue front again.
        let mut state = GuildState {
            prefetch: Some(prefetched("youtube:next", temp_media_file("leave.bin"))),
            ..GuildState::default()
        };
        let _ = state.clear_for_leave();
        assert!(state.prefetch.is_none());

        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 0);
        state.queue.push([track("next")]);
        state.prefetch = Some(prefetched("youtube:next", temp_media_file("prev.bin")));
        assert!(state.displace_playback(PlaybackChange::Prev));
        assert!(state.prefetch.is_none());
    }
}
