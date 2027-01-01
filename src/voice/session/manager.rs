//! The public voice-session API: one manager handle shared by every guild.
//!
//! [`VoiceSessionManager`] is what the command handlers and the voice-event
//! handlers hold. It routes each request (join, play, skip, volume, a
//! now-playing reaction, …) to the actor of the guild it belongs to, spawning
//! that actor lazily on the first request that needs one, and waits for the
//! actor's reply.

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use fluxer_neptunium::{
    events::context::Context,
    model::{
        gateway::payload::incoming::VoiceServerUpdate,
        guild::Emoji,
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker, MessageMarker, UserMarker},
        },
    },
};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, warn};

use super::actor::GuildActor;
use super::commands::{
    GuildCommand, JoinRequest, LeaveRequest, MusicRequest, PlayTracksRequest, QuoteRequest,
    ReactionOutcome, TrackPlayback, VolumeRequest,
};
use super::queries::{PLAY_REPLY_TIMEOUT, REPLY_TIMEOUT};
use super::state::GuildState;
use crate::voice::{
    livekit_connect::LiveKitConnectConfig, now_playing::NowPlayingMessage, resolve::ResolveCache,
    youtube::Catalog, ytdlp::YtdlpResolver,
};

/// Shared handle used by command handlers and the event handler to drive the
/// per-guild supervisors. Cloning is cheap (one `Arc`, plus cloned config).
#[derive(Clone)]
pub struct VoiceSessionManager {
    /// One actor per guild the bot has been asked to voice in, created
    /// lazily. Each actor owns that guild's whole session state.
    guilds: Arc<dashmap::DashMap<Id<GuildMarker>, mpsc::UnboundedSender<GuildCommand>>>,
    /// The gateway context, captured from the first event that reaches the
    /// bot. The first capture wins; every guild actor reads it to send
    /// gateway messages.
    ctx: Arc<OnceLock<Context>>,
    /// The track catalog, if music is configured.
    catalog: Option<Catalog>,
    /// The memo of Spotify id to YouTube video id matches, shared by every
    /// guild actor so replaying the same Spotify track skips its search.
    resolve_cache: ResolveCache,
    /// Resolves direct media stream URLs with yt-dlp.
    ytdlp: YtdlpResolver,
    /// How to pick the LiveKit endpoint/credential.
    livekit: LiveKitConnectConfig,
}

impl VoiceSessionManager {
    /// Creates the manager. No task is spawned until a guild is asked to
    /// voice: `!join`/`!play` lazily spawns that guild's actor, which then
    /// lives for the process (a panic in it only kills music for that guild,
    /// not the bot).
    ///
    /// `catalog` is `None` when music is not configured; the music
    /// commands then reply "Music is not configured on this bot."
    #[must_use]
    pub fn spawn(
        catalog: Option<Catalog>,
        ytdlp: YtdlpResolver,
        livekit: LiveKitConnectConfig,
    ) -> Self {
        Self {
            guilds: Arc::new(dashmap::DashMap::new()),
            ctx: Arc::new(OnceLock::new()),
            catalog,
            resolve_cache: ResolveCache::new(),
            ytdlp,
            livekit,
        }
    }

    /// Captures the gateway context from any event handler. The supervisor
    /// needs it to send gateway messages; the first capture wins.
    pub fn capture_context(&self, ctx: Context) {
        let _ = self.ctx.set(ctx);
    }

    /// The actor sender for `guild_id`, spawning that guild's actor on first
    /// use.
    fn sender_for(&self, guild_id: Id<GuildMarker>) -> mpsc::UnboundedSender<GuildCommand> {
        if let Some(existing) = self.guilds.get(&guild_id) {
            return existing.value().clone();
        }
        match self.guilds.entry(guild_id) {
            dashmap::mapref::entry::Entry::Occupied(entry) => entry.get().clone(),
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                let (tx, rx) = mpsc::unbounded_channel();
                // Insert before spawning so no shard guard is held across the
                // spawn, and so a concurrent `sender_for` sees the entry.
                entry.insert(tx.clone());
                let actor = GuildActor {
                    guild_id,
                    ctx: Arc::clone(&self.ctx),
                    catalog: self.catalog.clone(),
                    resolve_cache: self.resolve_cache.clone(),
                    ytdlp: self.ytdlp.clone(),
                    livekit: self.livekit.clone(),
                    tx: tx.clone(),
                    state: GuildState {
                        guild: Some(guild_id),
                        media_cache: self.ytdlp.cache().clone(),
                        ..GuildState::default()
                    },
                };
                tokio::spawn(actor.run(rx));
                tx
            }
        }
    }

    /// The actor sender for `guild_id`, if that guild has ever been voiced
    /// in. Commands that cannot start a session (`!leave`, `!skip`, `!stop`,
    /// `!queue`) use this so a stray command does not spawn an actor.
    fn existing_sender(
        &self,
        guild_id: Id<GuildMarker>,
    ) -> Option<mpsc::UnboundedSender<GuildCommand>> {
        self.guilds
            .get(&guild_id)
            .map(|entry| entry.value().clone())
    }

    /// Sends `make(reply)` to the guild's actor and waits for its answer,
    /// bounded by [`REPLY_TIMEOUT`].
    async fn request(
        &self,
        guild_id: Id<GuildMarker>,
        make: impl FnOnce(oneshot::Sender<String>) -> GuildCommand,
    ) -> String {
        let Some(tx) = self.existing_sender(guild_id) else {
            return "Not connected to voice in this server.".to_string();
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx.send(make(reply_tx)).is_err() {
            return "The voice supervisor is not running.".to_string();
        }
        await_reply(reply_rx).await
    }

    /// Asks the guild's actor to join `channel_id` in `guild_id` on behalf
    /// of `user_id`, and waits for the command reply (bounded by
    /// [`REPLY_TIMEOUT`] — the actor answers as soon as the outcome is known).
    pub async fn join(
        &self,
        guild_id: Id<GuildMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        prefix: &str,
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        let tx = self.sender_for(guild_id);
        if tx
            .send(GuildCommand::Join(Box::new(JoinRequest {
                channel_id,
                user_id,
                prefix: prefix.to_string(),
                reply: reply_tx,
            })))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        await_reply(reply_rx).await
    }

    /// Asks the supervisor to leave the current channel in `guild_id`, and
    /// waits for the command reply.
    pub async fn leave(&self, guild_id: Id<GuildMarker>) -> String {
        self.request(guild_id, |reply| {
            GuildCommand::Leave(LeaveRequest { reply })
        })
        .await
    }

    /// Forwards a `VOICE_SERVER_UPDATE` event to the actor of the guild it
    /// belongs to. A grant for a guild with no actor is ignored.
    pub fn voice_server_update(&self, event: Arc<VoiceServerUpdate>) {
        let Some(guild_id) = event.guild_id else {
            debug!("VOICE_SERVER_UPDATE without a guild id; ignoring (DM call?).");
            return;
        };
        let Some(tx) = self.existing_sender(guild_id) else {
            debug!("VOICE_SERVER_UPDATE for guild {guild_id} with no voice session; ignoring.");
            return;
        };
        if tx.send(GuildCommand::VoiceServerUpdate(event)).is_err() {
            warn!("Voice supervisor is gone; dropping a VOICE_SERVER_UPDATE event.");
        }
    }

    /// Forwards the bot's own voice-state change (channel `channel_id`, or
    /// `None` when it was removed from voice) to the actor of the guild it
    /// happened in. Guilds with no voice actor are ignored: they have no
    /// session to follow.
    ///
    /// This is how a moderator's "Move Members" move is noticed: the gateway
    /// reports the bot's new channel, and the actor follows it with the same
    /// plumbing a `!join` move uses.
    pub fn bot_voice_state(
        &self,
        guild_id: Id<GuildMarker>,
        channel_id: Option<Id<ChannelMarker>>,
        connection_id: String,
    ) {
        let Some(tx) = self.existing_sender(guild_id) else {
            debug!(
                guild = %guild_id,
                channel_id = ?channel_id,
                "Bot voice-state update for guild with no voice session; ignoring."
            );
            return;
        };
        if tx
            .send(GuildCommand::BotVoiceState {
                channel_id,
                connection_id,
            })
            .is_err()
        {
            warn!("Voice supervisor is gone; dropping a bot voice-state update.");
        }
    }

    /// Asks the supervisor to play `query` (a search query or media URL)
    /// in `guild_id`, and waits for the reply.
    ///
    /// `author_channel` is the voice channel the requesting user is in: the
    /// supervisor auto-joins it when the bot is not connected, and moves the
    /// bot there when it is connected elsewhere. If the caller is not in a
    /// voice channel the command handler refuses before reaching here.
    ///
    /// `requester` is the caller's display name, credited on the now-playing
    /// message; `notify_channel` is the text channel the command arrived in,
    /// where that message is posted and edited.
    pub async fn play(
        &self,
        guild_id: Id<GuildMarker>,
        author_channel: Option<Id<ChannelMarker>>,
        query: String,
        requester: Option<String>,
        notify_channel: Option<Id<ChannelMarker>>,
        prefix: &str,
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        let tx = self.sender_for(guild_id);
        if tx
            .send(GuildCommand::Play(MusicRequest {
                query,
                author_channel,
                requester,
                notify_channel,
                prefix: prefix.to_string(),
                reply: reply_tx,
            }))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        // A `!play` can be waiting on a join and then on resolving a Spotify
        // playlist track by track, so it gets its own longer reply budget.
        await_reply_with(reply_rx, PLAY_REPLY_TIMEOUT).await
    }

    /// Asks the guild's actor which voice channel its live session is in.
    ///
    /// `None` when the guild has no live session (no actor, never joined, or
    /// left — including a join that is still pending, which has no channel
    /// yet). Used by the voice-presence gate (see `commands/voice.rs`): the
    /// actor is the single source of truth for the bot's channel, so no
    /// parallel map can drift. Bounded by [`REPLY_TIMEOUT`]; an actor that
    /// does not answer in time is treated as "no live session".
    pub async fn current_channel(&self, guild_id: Id<GuildMarker>) -> Option<Id<ChannelMarker>> {
        let tx = self.existing_sender(guild_id)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx
            .send(GuildCommand::CurrentChannel { reply: reply_tx })
            .is_err()
        {
            return None;
        }
        match tokio::time::timeout(REPLY_TIMEOUT, reply_rx).await {
            Ok(Ok(channel)) => channel,
            _ => None,
        }
    }

    /// Asks the guild's actor for its current now-playing message, if one is
    /// posted.
    ///
    /// `None` when the guild has no actor, no now-playing message (nothing has
    /// played, or the session ended and the message was deleted), or the actor
    /// does not answer in time. The playback commands use this to reply to the
    /// player message (referencing it) instead of the command message, falling
    /// back to a normal reply when there is no player message.
    pub async fn now_playing_message(
        &self,
        guild_id: Id<GuildMarker>,
    ) -> Option<NowPlayingMessage> {
        let tx = self.existing_sender(guild_id)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx
            .send(GuildCommand::CurrentNowPlaying { reply: reply_tx })
            .is_err()
        {
            return None;
        }
        match tokio::time::timeout(REPLY_TIMEOUT, reply_rx).await {
            Ok(Ok(message)) => message,
            _ => None,
        }
    }

    /// Asks the supervisor to enqueue the tracks of a saved playlist in
    /// `guild_id` and waits for the reply (`!playlist play <name>`).
    ///
    /// `tracks` are built by the command handler from the stored playlist
    /// rows (their YouTube video id plus the saved display metadata); the
    /// supervisor queues them exactly like a `!play` result and starts
    /// playback when nothing is playing. The caller's voice channel is
    /// resolved and required by the command handler before reaching here, as
    /// for [`Self::play`].
    pub async fn play_tracks(
        &self,
        guild_id: Id<GuildMarker>,
        request: TrackPlayback,
        prefix: &str,
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        let tx = self.sender_for(guild_id);
        if tx
            .send(GuildCommand::PlayTracks(PlayTracksRequest {
                playlist_name: request.playlist_name,
                tracks: request.tracks,
                author_channel: request.author_channel,
                requester: request.requester,
                notify_channel: request.notify_channel,
                prefix: prefix.to_string(),
                reply: reply_tx,
            }))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        await_reply(reply_rx).await
    }

    /// Asks the supervisor to play `clip` as the quote `name` in `guild_id`,
    /// and waits for the reply.
    ///
    /// `clip` is the already-resolved clip file (the command handler resolved
    /// it from the row's `url` and fetched it when the quote is a URL).
    /// `author_channel` is the caller's voice channel: the supervisor
    /// auto-joins it when the bot is not connected and moves there when
    /// connected elsewhere, sharing `!play`'s join/move plumbing. A caller not
    /// in voice is refused by the command handler before reaching here.
    pub async fn play_quote(
        &self,
        guild_id: Id<GuildMarker>,
        name: String,
        clip: std::path::PathBuf,
        author_channel: Option<Id<ChannelMarker>>,
        prefix: &str,
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        let tx = self.sender_for(guild_id);
        if tx
            .send(GuildCommand::PlayQuote(QuoteRequest {
                name,
                clip,
                author_channel,
                prefix: prefix.to_string(),
                reply: reply_tx,
            }))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        await_reply(reply_rx).await
    }

    /// Forwards a reaction on a message to the guild's actor and reports
    /// whether the actor accepted it as a now-playing control.
    ///
    /// Reaction events are dispatched on their own tasks, so this is how the
    /// reaction handler reaches the guild actor that owns the voice state. A
    /// guild with no voice actor, or a reaction that is not on the current
    /// now-playing message, yields `Ignored` and no action. The reply is bounded
    /// by [`REPLY_TIMEOUT`] so a busy actor cannot hold a reaction handler.
    pub async fn reaction_control(
        &self,
        guild_id: Id<GuildMarker>,
        message_id: Id<MessageMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        reactor_channel: Option<Id<ChannelMarker>>,
        emoji: Emoji,
    ) -> ReactionOutcome {
        let Some(tx) = self.existing_sender(guild_id) else {
            return ReactionOutcome::Ignored;
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx
            .send(GuildCommand::ReactionControl {
                message_id,
                channel_id,
                user_id,
                reactor_channel,
                emoji,
                reply: reply_tx,
            })
            .is_err()
        {
            return ReactionOutcome::Ignored;
        }
        match tokio::time::timeout(REPLY_TIMEOUT, reply_rx).await {
            Ok(Ok(outcome)) => outcome,
            _ => ReactionOutcome::Ignored,
        }
    }

    /// Asks the supervisor to skip the current track in `guild_id`.
    pub async fn skip(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Skip { prefix, reply })
            .await
    }

    /// Asks the supervisor to stop playback and clear the queue in `guild_id`.
    pub async fn stop(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Stop { prefix, reply })
            .await
    }

    /// Asks the supervisor for the current queue listing in `guild_id`.
    pub async fn queue(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Queue { prefix, reply })
            .await
    }

    /// Asks the supervisor to pause the current track in `guild_id`.
    pub async fn pause(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Pause { prefix, reply })
            .await
    }

    /// Asks the supervisor to resume a paused track in `guild_id`.
    pub async fn resume(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Resume {
            prefix,
            reply,
        })
        .await
    }

    /// Asks the supervisor to restart the current track in `guild_id`.
    pub async fn restart(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Restart {
            prefix,
            reply,
        })
        .await
    }

    /// Asks the supervisor to replay the previous track in `guild_id`.
    pub async fn prev(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Prev { prefix, reply })
            .await
    }

    /// Asks the guild's actor to repost its now-playing message (and reaction
    /// controls) in `channel_id` (`!player`), deleting the previous card.
    /// Returns the actor's one-line reply; a guild with no voice actor has
    /// nothing playing, so it answers without spawning one.
    pub async fn repost_player(
        &self,
        guild_id: Id<GuildMarker>,
        channel_id: Id<ChannelMarker>,
        prefix: &str,
    ) -> String {
        let prefix = prefix.to_string();
        let Some(tx) = self.existing_sender(guild_id) else {
            return "Nothing is playing.".to_string();
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx
            .send(GuildCommand::Player {
                channel_id,
                prefix,
                reply: reply_tx,
            })
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        await_reply(reply_rx).await
    }

    /// Asks the supervisor to show or set the playback volume in `guild_id`.
    pub async fn volume(
        &self,
        guild_id: Id<GuildMarker>,
        request: VolumeRequest,
        prefix: &str,
    ) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Volume {
            request,
            prefix,
            reply,
        })
        .await
    }

    /// Tells the guild's actor that a 💥 reaction was removed from a message,
    /// with `remaining` how many 💥 reactions are still on it. The actor ends
    /// the burst (restoring the guild's `!volume` setting) only when the
    /// message is the current now-playing message, the remover is in the bot's
    /// voice channel, and none remain. A guild with no voice actor is ignored.
    pub fn blast_removed(
        &self,
        guild_id: Id<GuildMarker>,
        message_id: Id<MessageMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        reactor_channel: Option<Id<ChannelMarker>>,
        remaining: u32,
    ) {
        let Some(tx) = self.existing_sender(guild_id) else {
            return;
        };
        let _ = tx.send(GuildCommand::BlastRemoved {
            message_id,
            channel_id,
            user_id,
            reactor_channel,
            remaining,
        });
    }
}

/// Waits for a command reply, bounded by [`REPLY_TIMEOUT`].
async fn await_reply(reply_rx: oneshot::Receiver<String>) -> String {
    await_reply_with(reply_rx, REPLY_TIMEOUT).await
}

/// Waits for a command reply, bounded by `timeout`.
async fn await_reply_with(reply_rx: oneshot::Receiver<String>, timeout: Duration) -> String {
    match tokio::time::timeout(timeout, reply_rx).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(_)) => "The voice supervisor went away.".to_string(),
        Err(_) => "The voice supervisor timed out; please try again in a moment.".to_string(),
    }
}
