//! One guild's voice actor: its state, its dependencies, and its command loop.
//!
//! [`GuildActor`] owns one guild's [`GuildState`] and the gateway/lookup/
//! LiveKit handles that go with it. Commands arrive as [`GuildCommand`]
//! messages on its channel and are handled one at a time, so no lock is ever
//! held across an `.await` and slow network work in one guild never blocks
//! another guild's actor.

use std::sync::{Arc, OnceLock};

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
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use super::commands::{
    GuildCommand, JoinRequest, LeaveRequest, MusicRequest, PendingPlay, PlayTracksRequest,
    QuoteRequest, ReactionOutcome, VolumeRequest,
};
use super::connection::{
    ActiveSession, JoinStart, PendingJoin, connect_room, end_session, send_op4, watch_room,
};
use super::pump::{silence_pump, spawn_clip_pump, spawn_music_pump, spawn_stream_pump};
use super::queries::{
    FailureDisposition, JOIN_TIMEOUT, NOTE_TIMEOUT, PreparedOutcome, failure_disposition,
    prepare_track, resolve_query,
};
use super::reply::{
    escape_markdown, full_queue_note, playlist_reply_prefix, source_recovery_failed_note,
    track_byline, truncate_queue_lines,
};
use super::state::{
    ActiveTrack, BotVoiceState, GuildState, GuildVolume, Lookup, LookupTracks,
    MAX_CONSECUTIVE_START_FAILURES, NowPlayingShown, Playback, PlaybackChange, Prefetch, Preparing,
    PumpReport, QuotePlayback, QuoteReport, SourceClosedAction, SourceRecovery, Stash, blast_ends,
    bot_voice_state_action, control_action_for, note_channel_for, same_voice_channel,
    source_closed_action, unprompted_move_target,
};
use crate::voice::{
    ffmpeg::{BLAST_VOLUME_PERCENT, PlaybackControl, PlaybackSpec},
    livekit_connect::LiveKitConnectConfig,
    now_playing::{self, ControlAction, NowPlayingMessage},
    queue::{QueuedTrack, TrackSource as QueuedSource, format_duration},
    resolve::ResolveCache,
    youtube::Catalog,
    ytdlp::{MediaSource, YtdlpResolver},
};

/// One guild's actor: owns that guild's [`GuildState`], its gateway/lookup/
/// LiveKit dependencies, and its own command loop. Slow network work in one
/// guild's actor never blocks another guild's actor.
pub(super) struct GuildActor {
    /// The guild this actor serves.
    pub(super) guild_id: Id<GuildMarker>,
    /// The shared gateway context (captured once, first wins).
    pub(super) ctx: Arc<OnceLock<Context>>,
    /// The track catalog, if music is configured.
    pub(super) catalog: Option<Catalog>,
    /// The shared Spotify id to YouTube id memo (see [`crate::voice::resolve`]).
    pub(super) resolve_cache: ResolveCache,
    /// Resolves direct media stream URLs with yt-dlp.
    pub(super) ytdlp: YtdlpResolver,
    /// How to pick the LiveKit endpoint/credential.
    pub(super) livekit: LiveKitConnectConfig,
    /// The sender this guild's pump tasks report track-end through.
    pub(super) tx: mpsc::UnboundedSender<GuildCommand>,
    /// This guild's session state.
    pub(super) state: GuildState,
}

impl GuildActor {
    /// The gateway context, cloned out of the shared slot, if captured yet.
    fn ctx(&self) -> Option<Context> {
        self.ctx.get().cloned()
    }

    /// The actor loop: reacts to commands and voice events for its guild
    /// until the manager (and every sender) is gone.
    pub(super) async fn run(mut self, mut rx: mpsc::UnboundedReceiver<GuildCommand>) {
        while let Some(cmd) = rx.recv().await {
            match cmd {
                GuildCommand::Join(req) => self.handle_join(*req).await,
                GuildCommand::Leave(req) => self.handle_leave(req).await,
                GuildCommand::VoiceServerUpdate(event) => {
                    self.handle_voice_server_update(&event).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::BotVoiceState {
                    channel_id,
                    connection_id,
                } => {
                    self.handle_bot_voice_state(channel_id, &connection_id);
                    self.sync_now_playing().await;
                }
                GuildCommand::Play(req) => {
                    self.handle_play(PendingPlay::Query(req)).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::PlayTracks(req) => {
                    self.handle_play(PendingPlay::Tracks(req)).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::PlayQuote(req) => {
                    self.handle_play_quote_command(req).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::CurrentChannel { reply } => {
                    let _ = reply.send(self.state.session_channel());
                }
                GuildCommand::CurrentNowPlaying { reply } => {
                    let _ = reply.send(self.state.now_playing_message);
                }
                GuildCommand::Skip { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_skip(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Stop { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_stop(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Queue { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let _ = reply.send(self.handle_queue(&prefix));
                }
                GuildCommand::Pause { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_pause(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Resume { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_resume(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Restart { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_restart(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Prev { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_prev(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Player {
                    channel_id,
                    prefix,
                    reply,
                } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_player(channel_id, &prefix).await;
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Volume {
                    request,
                    prefix,
                    reply,
                } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_volume(request, &prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::PumpReport { generation, report } => {
                    self.handle_pump_report(generation, report).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::QuoteReport { generation, report } => {
                    self.handle_quote_report(generation, report).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::Prepared {
                    generation,
                    outcome,
                } => {
                    self.handle_prepared(generation, outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Prefetched {
                    track_identity,
                    outcome,
                } => {
                    self.handle_prefetched(track_identity, outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::LookupDone { generation, result } => {
                    self.handle_lookup_done(generation, result);
                    self.sync_now_playing().await;
                }
                GuildCommand::JoinTimeout { join_id } => self.handle_join_timeout(join_id),
                GuildCommand::RoomDisconnected { session_id, reason } => {
                    self.handle_room_disconnected(session_id, &reason);
                    self.sync_now_playing().await;
                }
                GuildCommand::ReactionControl {
                    message_id,
                    channel_id,
                    user_id,
                    reactor_channel,
                    emoji,
                    reply,
                } => {
                    let outcome = self.handle_reaction_control(
                        message_id,
                        channel_id,
                        user_id,
                        reactor_channel,
                        &emoji,
                    );
                    // Answer the reaction handler first so it can clear the
                    // user's tap without waiting on the now-playing edit.
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::BlastRemoved {
                    message_id,
                    channel_id,
                    user_id,
                    reactor_channel,
                    remaining,
                } => {
                    self.handle_blast_removed(
                        message_id,
                        channel_id,
                        user_id,
                        reactor_channel,
                        remaining,
                    );
                    self.sync_now_playing().await;
                }
            }
        }
    }

    /// Handles a join: sends op 4 and waits for the grant. The reply goes out
    /// when the session is live, when the join fails, or when a newer join
    /// replaces this one.
    async fn handle_join(&mut self, req: JoinRequest) {
        match self.begin_join(req.channel_id, &req.prefix).await {
            JoinStart::AlreadyThere => {
                let _ = req.reply.send(format!("Already in <#{}>.", req.channel_id));
            }
            JoinStart::Pending | JoinStart::Moving => self.state.pending_reply = Some(req.reply),
            JoinStart::Failed(msg) => {
                let _ = req.reply.send(msg);
            }
        }
    }

    /// Starts (or moves to) a voice join through the gateway op 4 path.
    async fn begin_join(&mut self, channel_id: Id<ChannelMarker>, prefix: &str) -> JoinStart {
        let Some(ctx) = self.ctx() else {
            return JoinStart::Failed(
                "Voice is not ready yet — try again in a moment.".to_string(),
            );
        };

        // If a session is already live in this guild, move it: the gateway
        // op 4 carries the connection id, and the grant that follows carries
        // the connection id the next move/leave must use.
        if let Some(session) = self.state.session.as_ref() {
            if session.channel_id == Some(channel_id) {
                return JoinStart::AlreadyThere;
            }
            // Moving: the gateway op 4 carries the session's current
            // connection id. The old room keeps playing until the new grant
            // arrives, which replaces it and refreshes the connection id.
            let connection_id = session.connection_id.clone();
            if let Err(err) =
                send_op4(&ctx, self.guild_id, Some(channel_id), Some(&connection_id)).await
            {
                return JoinStart::Failed(format!("Failed to move to the voice channel: {err}"));
            }
            if let Some(reply) = self.state.pending_reply.take() {
                let _ = reply.send("Superseded by a newer join request.".to_string());
            }
            let id = self.state.next_join_id();
            self.state.pending = Some(PendingJoin {
                id,
                channel_id,
                prefix: prefix.to_string(),
                connecting: false,
                moving: true,
            });
            self.arm_join_timeout(id);
            return JoinStart::Moving;
        }

        // A previous join may still be pending; drop its reply (it is replaced).
        if let Some(reply) = self.state.pending_reply.take() {
            let _ = reply.send("Superseded by a newer join request.".to_string());
        }
        if let Some(play) = self.state.pending_play.take() {
            play.send_reply("Superseded by a newer join request.".to_string());
        }

        // Send op 4: a channel with no connection ID opens a new connection.
        if let Err(err) = send_op4(&ctx, self.guild_id, Some(channel_id), None).await {
            return JoinStart::Failed(format!("Failed to join the voice channel: {err}"));
        }

        let id = self.state.next_join_id();
        self.state.pending = Some(PendingJoin {
            id,
            channel_id,
            prefix: prefix.to_string(),
            connecting: false,
            moving: false,
        });
        self.arm_join_timeout(id);
        JoinStart::Pending
    }

    /// Arms the expiry deadline for pending join `join_id`: when it fires the
    /// actor expires the join and answers its pending replies, so a lost
    /// `VOICE_SERVER_UPDATE` cannot wedge the guild.
    fn arm_join_timeout(&self, join_id: u64) {
        let tx = self.tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(JOIN_TIMEOUT).await;
            let _ = tx.send(GuildCommand::JoinTimeout { join_id });
        });
    }

    /// Expires the pending join `join_id` if it is still the current one.
    fn handle_join_timeout(&mut self, join_id: u64) {
        if !self.state.is_current_join(join_id) {
            return;
        }
        warn!(
            guild = %self.guild_id,
            "No VOICE_SERVER_UPDATE arrived for the pending join; expiring it"
        );
        let channel_id = self.state.pending.as_ref().map(|j| j.channel_id);
        self.state.pending = None;
        let message = match channel_id {
            Some(id) => {
                format!("The voice server did not respond for <#{id}>. Try again in a moment.")
            }
            None => "The voice server did not respond. Try again in a moment.".to_string(),
        };
        if let Some(reply) = self.state.pending_reply.take() {
            let _ = reply.send(message.clone());
        }
        if let Some(play) = self.state.pending_play.take() {
            let retry = play.retry_command();
            play.send_reply(format!("{message} Run {retry} again."));
        }
        // A `SourceClosed` recovery waiting on this grant has failed: post the
        // note so the user knows playback stopped and how to resume.
        if self.state.is_recovering() {
            warn!(
                guild = %self.guild_id,
                "The voice server did not answer the audio-source recovery rejoin; giving up"
            );
            self.fail_source_recovery();
        }
    }

    /// Handles a leave: stops playback, sends op 4 with the connection ID, and
    /// closes the room. Only this guild's session is affected.
    async fn handle_leave(&mut self, req: LeaveRequest) {
        if !self.state.is_live() && !self.state.is_joining() {
            let _ = req
                .reply
                .send("Not connected to voice in this server.".to_string());
            return;
        }

        let connection_id = self.state.session.as_ref().map(|s| s.connection_id.clone());
        if let Some(ctx) = self.ctx()
            && let Err(err) = send_op4(&ctx, self.guild_id, None, connection_id.as_deref()).await
        {
            warn!(
                ?err,
                guild = %self.guild_id,
                "Failed to send the voice-state update when leaving"
            );
        }

        end_session(&mut self.state.session);
        // The session (and its now-playing message) ends here: remove the
        // message before the state that names it is cleared.
        self.delete_now_playing_message().await;
        let (reply, play) = self.state.clear_for_leave();
        if let Some(reply) = reply {
            let _ = reply.send("Join cancelled: left the voice channel.".to_string());
        }
        if let Some(play) = play {
            play.send_reply("Join cancelled: left the voice channel.".to_string());
        }
        let _ = req.reply.send("Left the voice channel.".to_string());
    }

    /// Notes the configured prefix from a command, so reaction-control replies
    /// and the idle card interpolate the right one after the first `!play`.
    fn remember_prefix(&mut self, prefix: &str) {
        if !prefix.is_empty() {
            self.state.prefix = prefix.to_string();
        }
    }

    /// Brings the now-playing message in line with the guild state: posts it
    /// the first time a track is known, edits it in place when what it shows
    /// changes, and deletes it when the session ends.
    ///
    /// Runs on the guild actor (the only owner of the message id and the
    /// rendered state), awaits one bounded HTTP call at a time, and is a cheap
    /// no-op when nothing changed. A changed state that arrives while the call
    /// is in flight is picked up by the next sync.
    async fn sync_now_playing(&mut self) {
        if !self.state.is_live() {
            // A session that is gone: remove whatever message is still posted.
            self.delete_now_playing_message().await;
            return;
        }
        let wanted = self.state.wanted_now_playing();
        if wanted == self.state.now_playing_rendered {
            return; // Nothing changed: no HTTP call.
        }
        // A message can only be posted where the `!play` came from when that
        // channel is known; without one there is nowhere to show it.
        let Some(channel_id) = self.state.notify_channel else {
            return;
        };
        let Some(ctx) = self.ctx() else {
            return;
        };
        let prefix = self.state.prefix.clone();
        match &wanted {
            NowPlayingShown::Nothing => {
                self.delete_now_playing_message().await;
            }
            NowPlayingShown::Idle | NowPlayingShown::Track(_) => {
                let Some(embed) = wanted.embed(&prefix) else {
                    return;
                };
                let mut rendered = false;
                if let Some(message) = self.state.now_playing_message {
                    match tokio::time::timeout(
                        NOTE_TIMEOUT,
                        now_playing::edit_now_playing(
                            &ctx,
                            message.channel_id,
                            message.message_id,
                            embed.clone(),
                        ),
                    )
                    .await
                    {
                        Ok(Ok(())) => rendered = true,
                        Ok(Err(err)) => {
                            // The edit definitely failed (the message was
                            // deleted, or the bot lost access): forget it so
                            // the fresh post below brings the card back.
                            debug!(
                                guild = %self.guild_id,
                                ?err,
                                "Failed to edit the now-playing message; reposting it"
                            );
                            self.state.replace_now_playing_message(None);
                        }
                        Err(_) => {
                            // A timeout is ambiguous (the edit may still have
                            // landed): keep the stored message and let the next
                            // sync retry the edit rather than risk a duplicate.
                            debug!(guild = %self.guild_id, "Timed out editing the now-playing message");
                            return;
                        }
                    }
                }
                if !rendered && self.state.now_playing_message.is_none() {
                    // Post once; the controls' reactions are added by the
                    // helper (best effort). A timeout leaves no message and
                    // the next sync posts again.
                    match tokio::time::timeout(
                        NOTE_TIMEOUT,
                        now_playing::post_now_playing(&ctx, channel_id, embed),
                    )
                    .await
                    {
                        Ok(Ok(message_id)) => {
                            self.state
                                .replace_now_playing_message(Some(NowPlayingMessage {
                                    channel_id,
                                    message_id,
                                }));
                            rendered = true;
                            self.add_control_reactions(&ctx, channel_id, message_id);
                        }
                        Ok(Err(err)) => {
                            debug!(guild = %self.guild_id, ?err, "Failed to post the now-playing message");
                            return;
                        }
                        Err(_) => {
                            debug!(guild = %self.guild_id, "Timed out posting the now-playing message");
                            return;
                        }
                    }
                }
                // Only a call that actually succeeded counts as rendered: a
                // failed post or edit must be retried by the next sync.
                if rendered {
                    self.state.now_playing_rendered = wanted;
                }
            }
        }
    }

    /// Picks the reaction control action: when the reaction is on the guild's
    /// current now-playing message, the emoji is a control (or a hidden
    /// easter egg, like 💥), and the reactor is in the bot's live voice channel
    /// ([`same_voice_channel`]), performs the same action as the equivalent
    /// prefix command (through the same handler functions, so `!pause` and ⏯
    /// cannot drift apart) and reports `Handled` so the reaction handler clears
    /// the user's reaction.
    ///
    /// `user_id` carries the reactor's id (logged only; the presence rule has
    /// no admin or permission bypass). A reactor outside the bot's channel is
    /// ignored: `Ignored`, so the reaction is left in place.
    fn handle_reaction_control(
        &mut self,
        message_id: Id<MessageMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        reactor_channel: Option<Id<ChannelMarker>>,
        emoji: &Emoji,
    ) -> ReactionOutcome {
        let Some(action) = control_action_for(
            self.state.now_playing_message,
            message_id,
            channel_id,
            emoji,
        ) else {
            return ReactionOutcome::Ignored;
        };
        // The voice-presence gate: the reactor must be in the bot's live voice
        // channel. A reaction from elsewhere is ignored silently (no reply, and
        // the reaction is not cleared).
        if !same_voice_channel(reactor_channel, self.state.session_channel()) {
            debug!(
                guild = %self.guild_id,
                %user_id,
                ?reactor_channel,
                bot_channel = ?self.state.session_channel(),
                "Ignored a now-playing reaction from outside the bot's voice channel"
            );
            return ReactionOutcome::Ignored;
        }
        let prefix = self.state.prefix.clone();
        // A pause control toggles: pause when playing, resume when paused.
        let reply = match action {
            ControlAction::PauseResume => {
                if self.state.playback.is_paused() {
                    self.handle_resume(&prefix)
                } else {
                    self.handle_pause(&prefix)
                }
            }
            ControlAction::Skip => self.handle_skip(&prefix),
            ControlAction::Prev => self.handle_prev(&prefix),
            ControlAction::Restart => self.handle_restart(&prefix),
            ControlAction::Shuffle => self.handle_shuffle(&prefix),
            ControlAction::Stop => self.handle_stop(&prefix),
            // Easter egg (💥): crank the gain to the blast level, far above the
            // `!volume` cap, so the audio distorts. The guild's `!volume`
            // setting is untouched, so removing the last 💥 restores it. The
            // reaction stays in place (`HandledKept`) because the burst lasts
            // as long as the reaction is on the message.
            ControlAction::Blast => {
                let started = self.state.start_blast();
                debug!(
                    guild = %self.guild_id,
                    %user_id,
                    started,
                    volume = self.state.effective_volume_percent(),
                    "💥 Volume blasted to the maximum"
                );
                format!("Volume cranked to {BLAST_VOLUME_PERCENT}%")
            }
        };
        debug!(
            guild = %self.guild_id,
            %user_id,
            ?action,
            %reply,
            "Now-playing reaction control acted"
        );
        if action == ControlAction::Blast {
            ReactionOutcome::HandledKept
        } else {
            ReactionOutcome::Handled
        }
    }

    /// Handles a 💥 reaction being removed from a message: when it was on the
    /// guild's current now-playing message, the remover is in the bot's voice
    /// channel ([`same_voice_channel`]), and none remain, the burst ends and
    /// the guild's `!volume` setting is restored. Anything else is ignored.
    fn handle_blast_removed(
        &mut self,
        message_id: Id<MessageMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        reactor_channel: Option<Id<ChannelMarker>>,
        remaining: u32,
    ) {
        let Some(current) = self.state.now_playing_message else {
            return;
        };
        if current.message_id != message_id || current.channel_id != channel_id {
            return;
        }
        if !same_voice_channel(reactor_channel, self.state.session_channel()) {
            debug!(
                guild = %self.guild_id,
                %user_id,
                ?reactor_channel,
                bot_channel = ?self.state.session_channel(),
                "Ignored a 💥 reaction removal from outside the bot's voice channel"
            );
            return;
        }
        if !blast_ends(remaining) {
            return;
        }
        if self.state.end_blast() {
            debug!(
                guild = %self.guild_id,
                %user_id,
                volume = self.state.effective_volume_percent(),
                "The last 💥 was removed; volume restored"
            );
        }
    }

    /// Adds the control reactions to a freshly posted now-playing message,
    /// best effort: a failed add only means one control is missing. The
    /// message id is already stored, so a failure here never orphans the
    /// message.
    ///
    /// The adds run one after another, in [`now_playing::CONTROL_EMOJIS`]
    /// order, inside a detached task under one overall [`NOTE_TIMEOUT`]
    /// budget. Sequential adds make the reaction order deterministic (a
    /// concurrent set let five racing calls land in arbitrary order), while
    /// the detached task still keeps posting the card from holding the guild
    /// actor for five serial round-trips. Dropping the timeout's future
    /// cancels the remaining adds, so a stuck HTTP call cannot leak a task.
    fn add_control_reactions(
        &self,
        ctx: &Context,
        channel_id: Id<ChannelMarker>,
        message_id: Id<MessageMarker>,
    ) {
        let guild_id = self.guild_id;
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let adds = async {
                for emoji in now_playing::CONTROL_EMOJIS {
                    now_playing::add_control_reaction(&ctx, channel_id, message_id, emoji).await;
                }
            };
            if tokio::time::timeout(NOTE_TIMEOUT, adds).await.is_err() {
                debug!(guild = %guild_id, "Timed out adding the now-playing control reactions");
            }
        });
    }

    /// Deletes the guild's now-playing message, if one is posted, and forgets
    /// it. Used when the session ends (`!leave`, a room disconnect); a failure
    /// is only logged, since the message may already be gone.
    async fn delete_now_playing_message(&mut self) {
        let message = self.state.now_playing_message;
        // Forgetting the card ends any 💥 burst with it: the reactions that
        // keep it going live on that card.
        self.state.replace_now_playing_message(None);
        self.state.now_playing_rendered = NowPlayingShown::Nothing;
        let Some(message) = message else {
            return;
        };
        let Some(ctx) = self.ctx() else {
            return;
        };
        let _ = tokio::time::timeout(NOTE_TIMEOUT, now_playing::delete_now_playing(&ctx, message))
            .await;
    }

    /// Handles the bot's own voice-state change, which arrives with no
    /// command behind it: a moderator moved the bot to another channel, or
    /// removed it from voice. Both leave the session pointing at a room the
    /// bot is no longer in, so it is followed (a move) or torn down (a
    /// removal) here instead of silently playing to nobody.
    fn handle_bot_voice_state(
        &mut self,
        channel_id: Option<Id<ChannelMarker>>,
        connection_id: &str,
    ) {
        let action = bot_voice_state_action(
            self.state.is_live(),
            self.state.is_joining(),
            self.state.session_channel(),
            channel_id,
            self.state
                .session
                .as_ref()
                .map(|s| s.connection_id.as_str()),
            connection_id,
        );
        match action {
            BotVoiceState::Ignore => {}
            BotVoiceState::Removed => {
                warn!(
                    guild = %self.guild_id,
                    channel = ?self.state.session_channel(),
                    "The bot was removed from voice by someone else; ending the session"
                );
                if let Some(channel_id) = self.forget_lost_session() {
                    self.post_system_note(&format!(
                        "I was disconnected from <#{channel_id}>; the queue is kept, run a \
                         command to reconnect."
                    ));
                }
            }
            BotVoiceState::Moved(target) => {
                // The connection has already moved server-side, so no op 4 is
                // sent: the grant for the new connection is on its way and
                // the success arm below rebuilds the session in `target`.
                debug!(
                    guild = %self.guild_id,
                    from = ?self.state.session_channel(),
                    to = %target,
                    "Following a voice channel move made by someone else"
                );
                self.begin_follow_move(target);
            }
        }
    }

    /// Records a channel move the bot did not command (a moderator moved it):
    /// the connection has already moved server-side, so no op 4 is sent and
    /// the wait is only for the grant that rebuilds the session in `target`.
    /// Recorded as a pending join so `JOIN_TIMEOUT` expires a lost grant
    /// instead of wedging the guild, and so the grant's success arm treats it
    /// like any other move (replacing the old room, resuming the track there).
    fn begin_follow_move(&mut self, channel_id: Id<ChannelMarker>) {
        let prefix = self.state.prefix.clone();
        let id = self.state.next_join_id();
        self.state.pending = Some(PendingJoin {
            id,
            channel_id,
            prefix,
            connecting: false,
            moving: true,
        });
        self.arm_join_timeout(id);
    }

    /// Handles a `VOICE_SERVER_UPDATE` for this guild: if a join is pending,
    /// connects to LiveKit, starts the silence, and replies to the join.
    async fn handle_voice_server_update(&mut self, event: &VoiceServerUpdate) {
        // Only act on grants for this guild; the manager routes by guild id,
        // so this is a defensive check.
        if event.guild_id != Some(self.guild_id) {
            debug!(
                guild = %self.guild_id,
                "VOICE_SERVER_UPDATE for another guild; ignoring."
            );
            return;
        }
        // A grant with no pending join is either a duplicate for the session we
        // already have, or a move nobody told us about (the bot's voice-state
        // update did not reach us, e.g. a moderator's "Move Members"). A move
        // mints a new connection id and names the channel it moved to, so that
        // is what we follow: record the move and let the success arm rebuild
        // the session there. A grant that names no channel is not followed — a
        // session whose channel is unknown would break the presence gate.
        if self.state.pending.is_none() {
            let target = unprompted_move_target(
                self.state.is_live(),
                self.state
                    .session
                    .as_ref()
                    .map(|s| s.connection_id.as_str()),
                self.state.session_channel(),
                &event.connection_id,
                event.channel_id,
            );
            match target {
                Some(target) => {
                    debug!(
                        guild = %self.guild_id,
                        channel_id = ?event.channel_id,
                        connection_id = %event.connection_id,
                        "VOICE_SERVER_UPDATE with no pending join for a new connection; \
                         following the move"
                    );
                    self.begin_follow_move(target);
                }
                None => {
                    debug!(
                        guild = %self.guild_id,
                        channel_id = ?event.channel_id,
                        connection_id = %event.connection_id,
                        "VOICE_SERVER_UPDATE with no pending join; ignoring."
                    );
                    return;
                }
            }
        }
        let Some(pending) = self.state.pending.as_ref() else {
            return;
        };
        if pending.connecting {
            return; // Already connecting.
        }

        // Mark connecting before the await so a duplicate grant is ignored.
        if let Some(pending) = self.state.pending.as_mut() {
            pending.connecting = true;
        }

        // A missing context here means the gateway connection is gone; the
        // LiveKit connect below does not need it (the grant carries everything).
        if self.ctx.get().is_none() {
            if let Some(reply) = self.state.pending_reply.take() {
                let _ = reply.send("Voice is not ready yet — try again in a moment.".to_string());
            }
            if let Some(play) = self.state.pending_play.take() {
                play.send_reply("Voice is not ready yet — try again in a moment.".to_string());
            }
            self.state.pending = None;
            return;
        }

        match connect_room(event, &self.livekit).await {
            Ok(live) => {
                let pending = self.state.pending.take();
                let channel_id = pending.as_ref().map(|p| p.channel_id);
                let prefix = pending
                    .as_ref()
                    .map(|p| p.prefix.clone())
                    .unwrap_or_default();
                let moving = pending.as_ref().is_some_and(|p| p.moving);
                let reply = self.state.pending_reply.take();
                let play = self.state.pending_play.take();

                // Replace any previous session: the grant is authoritative
                // for the connection id and the room. If a track was playing
                // or preparing, suspend it so it can be restarted on the new
                // room instead of being silently lost.
                let mut previous = self.state.session.take();
                end_session(&mut previous);
                // A move with no `!play` behind it interrupted the current
                // track (its decoder belonged to the old room): record where it
                // stopped so the restart below resumes there, and stays paused
                // if it was paused. A `!play`-initiated move keeps today's
                // behaviour: the requested track starts from the top and the
                // interrupted one goes back to the front of the queue.
                let mut move_resume = false;
                if moving
                    && play.is_none()
                    && let Some(identifier) = self.state.playback.track().map(|t| t.identity())
                {
                    let offset_ms = self.state.live_position_ms();
                    let was_paused = self.state.playback.is_paused();
                    self.state.source_recovery = Some(SourceRecovery {
                        identifier,
                        offset_ms,
                        was_paused,
                        pending: true,
                    });
                    move_resume = true;
                }
                let suspended = self.state.suspend_playback(PlaybackChange::Move);

                // The session is live but nothing is queued: publish silence
                // until `!play` replaces it with music.
                let pump = tokio::spawn(silence_pump(live.source.clone()));
                let session_id = self.state.next_session_id();
                self.state.session = Some(ActiveSession {
                    id: session_id,
                    connection_id: live.connection_id,
                    channel_id,
                    room: live.room,
                    source: live.source,
                    pump,
                });
                // Watch the room's own events so a room-side disconnect (a
                // kick, a server shutdown) is noticed instead of leaving the
                // guild thinking it is still live.
                tokio::spawn(watch_room(session_id, live.events, self.tx.clone()));

                // Only a move nobody commanded (no join reply, no `!play`
                // behind it) gets a note: a `!play`-initiated move already
                // answers the command and reposts the now-playing card.
                let uncommanded_move = moving && reply.is_none() && play.is_none();
                if let Some(reply) = reply {
                    let _ = reply.send(match (channel_id, moving) {
                        (Some(id), true) => format!("Moved to <#{id}>."),
                        (Some(id), false) => format!(
                            "Joined <#{id}>. Use `{prefix}play <query>` to start music, `{prefix}leave` to disconnect."
                        ),
                        (None, _) => {
                            format!(
                                "Joined the voice channel. Use `{prefix}play <query>` to start music."
                            )
                        }
                    });
                }
                // A move nobody commanded (a moderator's "Move Members") has
                // no command reply to read: note where the bot went, or the
                // guild would only see the bot go quiet and restart elsewhere.
                if let (Some(id), true) = (channel_id, uncommanded_move) {
                    self.post_system_note(&format!("Moved to <#{id}>."));
                }
                // A `!play` that triggered the auto-join runs now; its reply is
                // the one the user is waiting for. Otherwise, resume any track
                // that a move interrupted.
                if let Some(play) = play {
                    // A move with a pending `!play`: any pending queue (which
                    // `suspend_playback` prepended the interrupted track to) is
                    // held aside so the requested track starts immediately; the
                    // held tracks follow it once the play has resolved.
                    let held = self.state.queue.drain_pending();
                    self.do_pending_play(play).await;
                    if !held.is_empty() {
                        if let Some(lookup) = self.state.lookup.as_mut() {
                            // The query is resolved off the actor: the held
                            // tracks are put back behind it when it finishes.
                            lookup.held = held;
                        } else {
                            // If the requested play produced nothing (a failed
                            // lookup, or a quote clip that took over), the held
                            // queue must not sit idle: start it. A playing clip
                            // counts as playback here, so `kick_start` does not
                            // cut a clip short.
                            let started = self.state.has_playback();
                            self.state.queue.push(held);
                            if !started {
                                let _ = self.kick_start();
                            }
                        }
                    }
                } else if suspended || self.state.can_resume_queue() {
                    // Resume playback: a track that a move interrupted (it was
                    // suspended above), or a queue kept across a room-side
                    // disconnect that a fresh grant (`!join` after the drop)
                    // should continue. `kick_start` is a no-op with an empty
                    // queue, so this only ever restarts pending work.
                    let _ = self.kick_start();
                    // The restart above spent the resume offset. The record was
                    // a channel move's, not a closed source's, so drop it: the
                    // track keeps its own `SourceClosed` recovery bound.
                    if move_resume {
                        self.state.clear_source_recovery();
                    }
                }
            }
            Err(err) => {
                warn!(
                    ?err,
                    guild = %self.guild_id,
                    "Failed to connect to the voice server"
                );
                let reply = self.state.pending_reply.take();
                let play = self.state.pending_play.take();
                self.state.pending = None;
                end_session(&mut self.state.session);
                // The room the track was on is gone: put any playing or
                // preparing track back at the front of the queue so the next
                // start retries it (the success arm and the room-disconnect
                // path do the same), instead of leaving it "playing" with
                // nowhere to go and `!skip`/`!stop` reporting "not connected".
                self.state.suspend_playback(PlaybackChange::Disconnected);
                // Fixed user-facing text: the error's frames name the resolved
                // LiveKit endpoint, which is an operator detail (logged above)
                // and not something a guild channel should see.
                if let Some(reply) = reply {
                    let _ = reply.send(
                        "Could not connect to the voice server. Try again in a moment.".to_string(),
                    );
                }
                if let Some(play) = play {
                    play.send_reply(
                        "Could not connect to the voice server. Try again in a moment.".to_string(),
                    );
                }
                if self.state.is_recovering() {
                    self.fail_source_recovery();
                }
            }
        }
    }

    /// Handles `!play` / `!playlist play`: joins the author's voice channel if
    /// the bot is not connected there, then queues the tracks and starts
    /// playback if nothing is playing. Both request kinds share this
    /// join/move/supersede plumbing; only the queueing step differs
    /// ([`Self::do_play`] resolves a query through the catalog,
    /// [`Self::do_play_tracks`] uses the saved playlist's tracks as-is).
    async fn handle_play(&mut self, req: PendingPlay) {
        // Remember where this request came from: the now-playing message is
        // posted (and edited) in that channel.
        if let Some(channel) = req.notify_channel() {
            self.state.notify_channel = Some(channel);
        }
        let prefix = req.prefix().to_string();
        if !prefix.is_empty() {
            self.state.prefix = prefix.clone();
        }
        if self.state.is_live() {
            // Connected, but the caller is in a different voice channel: move
            // the bot to the caller's channel, then play there (the play runs
            // when the move's grant arrives).
            if let Some(author_channel) = req.author_channel()
                && self.state.session.as_ref().and_then(|s| s.channel_id) != Some(author_channel)
            {
                match self.begin_join(author_channel, &prefix).await {
                    JoinStart::AlreadyThere => {
                        // Already in the caller's channel (raced with a move):
                        // there is no grant coming, so play now.
                        self.do_pending_play(req).await;
                        return;
                    }
                    JoinStart::Failed(msg) => {
                        req.send_reply(msg);
                        return;
                    }
                    JoinStart::Pending | JoinStart::Moving => {}
                }
                if let Some(previous) = self.state.pending_play.replace(req) {
                    let retry = previous.retry_command();
                    previous.send_reply(format!(
                        "Superseded by a newer play request; please run {retry} again in a moment."
                    ));
                }
                // A lookup still in flight is superseded by this newer play
                // too: a play parked behind the move must not land behind an
                // older lookup's tracks.
                self.state.supersede_lookup();
                return;
            }
            self.do_pending_play(req).await;
            return;
        }

        // Reuse a join that is already in flight for this guild: the play
        // request runs as soon as the grant arrives.
        if !self.state.is_joining() {
            let Some(channel_id) = req.author_channel() else {
                req.send_reply(format!(
                    "Not connected to voice. Join a voice channel first, or name one: \
                     `{prefix}join <#channel>`."
                ));
                return;
            };
            match self.begin_join(channel_id, &prefix).await {
                JoinStart::Failed(msg) => {
                    req.send_reply(msg);
                    return;
                }
                JoinStart::AlreadyThere => {
                    // Already in that channel: no join is pending, so play now.
                    self.do_pending_play(req).await;
                    return;
                }
                JoinStart::Pending | JoinStart::Moving => {}
            }
        }
        if let Some(previous) = self.state.pending_play.replace(req) {
            let retry = previous.retry_command();
            previous.send_reply(format!(
                "Superseded by a newer play request; please run {retry} again in a moment."
            ));
        }
        // A lookup still in flight is superseded by this parked play too.
        self.state.supersede_lookup();
    }

    /// Runs a play request once the guild has a live session: a query spawns
    /// the track lookup task off the actor, a saved playlist's tracks are
    /// queued as-is, and a quote clip starts over the (stashed) track.
    async fn do_pending_play(&mut self, req: PendingPlay) {
        match req {
            PendingPlay::Query(req) => self.do_play(req).await,
            PendingPlay::Tracks(req) => self.do_play_tracks(req).await,
            PendingPlay::Quote(req) => self.handle_play_quote(req),
        }
    }

    /// Handles `GuildCommand::PlayQuote`: the same join/move/supersede plumbing
    /// `!play` uses (so a not-connected `!quote` joins the caller's voice
    /// channel first and plays the clip when the grant arrives), then
    /// [`Self::handle_play_quote`].
    async fn handle_play_quote_command(&mut self, req: QuoteRequest) {
        self.handle_play(PendingPlay::Quote(req)).await;
    }

    /// Plays `req.clip` as a quote clip over whatever is playing: a started
    /// track is stashed (with its position and its media) and resumed when the
    /// clip ends, a track still being prepared is requeued at the front, and
    /// an idle guild just plays the clip.
    ///
    /// The clip is not a queued track: it lives in [`GuildState::quote`] and
    /// reports through [`GuildCommand::QuoteReport`], so its end can never
    /// advance the queue.
    fn handle_play_quote(&mut self, req: QuoteRequest) {
        if !self.state.is_live() {
            let _ = req
                .reply
                .send("Not connected to voice in this server.".to_string());
            return;
        }
        let Some(source) = self.state.session.as_ref().map(|s| s.source.clone()) else {
            let _ = req
                .reply
                .send("Not connected to voice in this server.".to_string());
            return;
        };

        // A clip already playing is replaced: abort its pump first so the new
        // clip is the only publisher, and the stashed track stays stashed.
        self.state.abort_quote();
        // The old decoder (or the silence covering a prepare) must stop before
        // the clip's pump starts: two pumps racing for the source would
        // interleave frames.
        if let Some(session) = self.state.session.as_mut() {
            session.pump.abort();
            session.source.clear_buffer();
        }

        // Set aside whatever is playing: a started track is stashed with its
        // position and its media, a track still being prepared goes back to
        // the front of the queue (it has no media to resume from), and an idle
        // guild has nothing to set aside.
        let (from, stash) = self.stash_playback();
        if let Some(stash) = stash {
            self.state.set_playback_from(
                from,
                Playback::Stashed(Box::new(stash)),
                PlaybackChange::Quote,
            );
        } else if from != "Stashed" && from != "Idle" {
            // A prepare was cancelled and requeued: the playback slot is idle
            // (the clip is not a track). A clip replacing a clip leaves the
            // state as it was, with no transition to log.
            self.state
                .set_playback_from(from, Playback::Idle, PlaybackChange::Quote);
        }

        let generation = self.state.next_quote_generation();
        let control = PlaybackControl::new(0, self.state.effective_volume_percent());
        let pump = spawn_clip_pump(
            source,
            self.guild_id,
            generation,
            req.name.clone(),
            req.clip.clone(),
            PlaybackSpec::default(),
            Arc::clone(&control),
            self.tx.clone(),
        );
        self.state.quote = Some(QuotePlayback {
            generation,
            name: req.name.clone(),
            pump,
            control,
        });
        info!(
            guild = %self.guild_id,
            quote = %req.name,
            clip = %req.clip.display(),
            "Playing a quote clip"
        );
        let _ = req
            .reply
            .send(format!("Playing quote **{}**.", escape_markdown(&req.name)));
    }

    /// Sets aside the current playback for a quote clip to play over it.
    /// Returns the outgoing state name (for the transition log) and the stash
    /// to install, if there is one.
    ///
    /// * `Playing`/`Paused`: the track becomes a [`Stash`] carrying its
    ///   position, paused flag, and its media. Its pump is aborted (the clip
    ///   takes the source) but the media handle and its cache pin stay alive.
    /// * `Preparing`: the prepare task is aborted and the track goes back to
    ///   the front of the queue (it has no media to resume from); nothing is
    ///   stashed.
    /// * `Idle`/`Stashed`: nothing to set aside.
    fn stash_playback(&mut self) -> (&'static str, Option<Stash>) {
        let from = self.state.playback.state_name();
        match std::mem::replace(&mut self.state.playback, Playback::Idle) {
            Playback::Idle => (from, None),
            Playback::Stashed(stash) => {
                // A clip replacing a clip: the stashed track stays stashed.
                self.state.playback = Playback::Stashed(stash);
                (from, None)
            }
            Playback::Preparing(preparing) => {
                if let Some(abort) = preparing.abort {
                    abort.abort();
                }
                self.state.queue.requeue_front(preparing.track);
                // The interrupted track is the queue front again: a prefetch
                // for what used to be next is dropped.
                self.state.retain_prefetch_for_front();
                // The prepare's generation is stale now.
                self.state.next_generation();
                (from, None)
            }
            Playback::Playing(active) => {
                let offset_ms = active.control.position_ms();
                let stash = Stash {
                    track: active.track,
                    offset_ms,
                    was_paused: false,
                    media: Some(active.media),
                };
                active.pump.abort();
                // The aborted pump's report must not look current: bumping the
                // track generation is what discards it (otherwise a
                // `PumpReport` already queued behind this command would clear
                // the playback slot out from under the clip).
                self.state.next_generation();
                (from, Some(stash))
            }
            Playback::Paused(active) => {
                let offset_ms = active.control.position_ms();
                let stash = Stash {
                    track: active.track,
                    offset_ms,
                    was_paused: true,
                    media: Some(active.media),
                };
                active.pump.abort();
                // Same reason as `Playing`: the aborted pump's report is stale.
                self.state.next_generation();
                (from, Some(stash))
            }
        }
    }

    /// Starts the `!play` lookup for `req` in its own task and returns
    /// immediately: the actor stays free to answer `!skip`/`!stop`/`!leave`
    /// while the catalog resolves the query. Spotify tracks come back unmatched and
    /// are searched lazily when they play, so this never searches. The resolved
    /// tracks (or the error message) come back as
    /// [`GuildCommand::LookupDone`] and are applied by [`Self::handle_lookup_done`],
    /// which also answers `req.reply`. Requires a live session in this guild.
    async fn do_play(&mut self, req: MusicRequest) {
        let Some(catalog) = self.catalog.clone() else {
            let _ = req
                .reply
                .send("Music is not configured on this bot.".to_string());
            return;
        };

        if !self.state.is_live() {
            let _ = req.reply.send(format!(
                "Not connected to voice. Join a voice channel first, or name one: \
                 `{}join <#channel>`.",
                req.prefix
            ));
            return;
        }

        // A second `!play` supersedes a lookup still in flight: abort it and
        // answer its handler now so it is not left waiting on a stale result.
        // Any tracks a channel move held aside for it stay in the queue.
        self.state.supersede_lookup();

        let generation = self.state.next_lookup_generation();
        let tx = self.tx.clone();
        let query = req.query.clone();
        let requester = req.requester.clone();
        let handle = tokio::spawn(async move {
            let result = resolve_query(&catalog, &query, requester.as_deref()).await;
            let _ = tx.send(GuildCommand::LookupDone { generation, result });
        });
        self.state.lookup = Some(Lookup {
            generation,
            prefix: req.prefix,
            reply: req.reply,
            held: Vec::new(),
            abort: handle.abort_handle(),
        });
    }

    /// Applies the result of a `!play` lookup task. A result whose generation
    /// is not the in-flight lookup's is discarded (the lookup was cancelled by
    /// `!skip`/`!stop`/`!leave` or superseded by a newer `!play`), as is one
    /// that arrives after the session ended. A live result queues its tracks,
    /// starts playback when idle, and answers the waiting `!play` handler.
    fn handle_lookup_done(
        &mut self,
        generation: u64,
        result: std::result::Result<LookupTracks, String>,
    ) {
        if !self.state.is_current_lookup(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale lookup result (generation {generation})."
            );
            return;
        }
        let Some(lookup) = self.state.lookup.take() else {
            return;
        };

        let reply = match result {
            Ok(resolved) => {
                if !self.state.is_live() {
                    self.release_held(lookup.held);
                    "Not connected to voice in this server.".to_string()
                } else {
                    let reply = self.queue_tracks_and_reply(
                        resolved.tracks,
                        &resolved.notes,
                        resolved.playlist.as_deref(),
                    );
                    // The tracks a channel move held aside follow the requested
                    // one (the queue was drained so the requested track starts
                    // immediately); if the lookup produced nothing to start,
                    // the held queue must not sit idle.
                    self.release_held(lookup.held);
                    reply
                }
            }
            Err(message) => {
                // A failed lookup still releases the held queue so it does not
                // sit idle with nowhere to go.
                self.release_held(lookup.held);
                message
            }
        };
        let _ = lookup.reply.send(reply);
    }

    /// Puts tracks a channel move held aside back into the queue when a lookup
    /// finishes, starting them when nothing else is playing or being prepared
    /// (the requested play produced nothing to start). A no-op for an empty
    /// `held`.
    fn release_held(&mut self, held: Vec<QueuedTrack>) {
        if held.is_empty() {
            return;
        }
        // A quote clip counts as playback: a held queue does not cut it short.
        let started = self.state.has_playback();
        self.state.queue.push(held);
        if !started {
            let _ = self.kick_start();
        } else {
            // The held tracks went back in front of the queue: keep only a
            // prefetch that is still for the front, and start one if there is
            // none (the queue was empty before).
            self.state.retain_prefetch_for_front();
            self.launch_prefetch();
        }
    }

    /// Queues a saved playlist's tracks (`!playlist play <name>`): the same
    /// queue-and-start path as a `!play` result, without the track lookup.
    /// The identifiers were resolved and stored when the playlist was saved;
    /// the prepare task resolves each one with yt-dlp when it starts.
    async fn do_play_tracks(&mut self, req: PlayTracksRequest) {
        if !self.state.is_live() {
            let _ = req.reply.send(format!(
                "Not connected to voice. Join a voice channel first, or name one: \
                 `{}join <#channel>`.",
                req.prefix
            ));
            return;
        }

        let requester = req.requester.clone();
        let tracks: Vec<QueuedTrack> = req
            .tracks
            .into_iter()
            .map(|track| QueuedTrack {
                requester: requester.clone(),
                ..track
            })
            .collect();
        if tracks.is_empty() {
            let _ = req
                .reply
                .send(format!("The playlist `{}` is empty.", req.playlist_name));
            return;
        }

        let reply_msg = self.queue_tracks_and_reply(tracks, "", None);
        let _ = req.reply.send(reply_msg);
    }

    /// Pushes `tracks` into this guild's queue and builds the reply: starts
    /// playback immediately when nothing is playing or being prepared,
    /// otherwise queues behind the current track. `extra_notes` is appended to
    /// the reply (the `!play` decode notes); `playlist` names the playlist the
    /// tracks came from (the `!play <playlist URL>` case), which prefixes the
    /// reply with the queued count. Returns the reply text; the caller answers
    /// the waiting command handler.
    fn queue_tracks_and_reply(
        &mut self,
        tracks: Vec<QueuedTrack>,
        extra_notes: &str,
        playlist: Option<&str>,
    ) -> String {
        // If nothing is playing or being prepared, start the first track now;
        // otherwise everything queues behind the current track.
        let idle = self.state.playback.is_idle();
        if idle {
            let loaded = tracks.len();
            let dropped = self.state.queue.push(tracks).dropped;
            let playlist_prefix = playlist
                .map(|name| playlist_reply_prefix(loaded - dropped, name))
                .unwrap_or_default();
            match self.kick_start() {
                Some(track) => {
                    let extra = if self.state.queue.pending().is_empty() {
                        String::new()
                    } else {
                        format!(" (+{} more queued)", self.state.queue.pending().len())
                    };
                    format!(
                        "{playlist_prefix}Starting: {} (`{}`){extra}{}{extra_notes}",
                        track_byline(&track.title, &track.author),
                        format_duration(track.duration_ms),
                        full_queue_note(dropped),
                    )
                }
                None => {
                    self.play_idle_silence();
                    format!(
                        "{playlist_prefix}Failed to start playback: no playable tracks{}{extra_notes}",
                        full_queue_note(dropped)
                    )
                }
            }
        } else {
            let first = tracks[0].clone();
            let extra = tracks.len() - 1;
            let outcome = self.state.queue.push(tracks);
            // A track just became the queued next one: if nothing is
            // prefetched yet (the queue was empty), start fetching it now.
            self.launch_prefetch();
            if outcome.accepted == 0 {
                format!(
                    "The queue is full ({} tracks); nothing was added.",
                    self.state.queue.pending().len()
                )
            } else if let Some(name) = playlist {
                // A playlist reply states the queued count and the name; the
                // per-track byline would just repeat it.
                format!(
                    "{}{}{extra_notes}",
                    playlist_reply_prefix(outcome.accepted, name),
                    full_queue_note(outcome.dropped)
                )
            } else {
                format!(
                    "{}{}{extra_notes}",
                    match extra {
                        0 => format!("Queued: {}.", track_byline(&first.title, &first.author)),
                        n => format!(
                            "Queued {} and {n} more track{}.",
                            track_byline(&first.title, &first.author),
                            if n == 1 { "" } else { "s" }
                        ),
                    },
                    full_queue_note(outcome.dropped)
                )
            }
        }
    }

    /// Handles `!skip`: aborts whatever is playing or being prepared and
    /// starts the next queued track. The reply names the track whose prepare
    /// was just launched; if the queue is empty the silence takes over. When
    /// nothing is playing but tracks are pending (a failed start no longer
    /// pins a track as current), it starts the front of the queue.
    fn handle_skip(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        // A lookup still in flight has not queued anything yet: cancel it so a
        // slow play request cannot land behind this skip. The skip itself
        // never waits for the lookup.
        // A quote clip is not a queued track: `!skip` ends the clip and puts
        // back the track it set aside (if any), rather than advancing the
        // queue past it.
        if self.state.is_quote_playing() {
            return self.skip_quote();
        }
        let cancelled_lookup = self
            .state
            .cancel_lookup(|_| "The pending play request was cancelled by a skip.".to_string());
        let skipped_title = self.state.current_track().map(|t| t.title.clone());
        if skipped_title.is_none() && self.state.queue.pending().is_empty() {
            if cancelled_lookup {
                return format!(
                    "Cancelled the pending play request. Start something with `{prefix}play <query>`."
                );
            }
            return format!(
                "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
            );
        };

        // A skipped track that had actually started was played (partly), so
        // remember it for `!prev`. A track still being prepared never played,
        // so a skip during a fresh prepare records nothing.
        if let Some(started) = self.state.playback.started_track().cloned() {
            self.state.history.record(started);
        }
        // Abort the prepare or the pump and drop the temp file, and bump the
        // generation so a notification already queued behind this `!skip` is
        // discarded.
        self.state.clear_playback(PlaybackChange::Skip);
        // A user-initiated skip earns a fresh `SourceClosed` recovery bound.
        self.state.reset_source_recovery();
        if let Some(session) = self.state.session.as_mut() {
            session.source.clear_buffer();
        }

        let started = self.kick_start();
        match (skipped_title, started) {
            (Some(skipped), Some(track)) => format!(
                "Skipped **{skipped}**. Starting: {}.",
                track_byline(&track.title, &track.author)
            ),
            (Some(skipped), None) => {
                self.play_idle_silence();
                format!("Skipped **{skipped}**. The queue is empty.")
            }
            (None, Some(track)) => {
                format!("Starting: {}.", track_byline(&track.title, &track.author))
            }
            (None, None) => {
                self.play_idle_silence();
                "Nothing is queued to start.".to_string()
            }
        }
    }

    /// Handles `!skip` while a quote clip plays: aborts the clip and restores
    /// the track it set aside (or goes back to idle silence when nothing was
    /// stashed). The queue is untouched: the clip was never in it.
    fn skip_quote(&mut self) -> String {
        let name = self
            .state
            .quote
            .as_ref()
            .map(|quote| quote.name.clone())
            .unwrap_or_default();
        // Abort the clip's pump before the stash is restored, so two decoders
        // never publish into the same source.
        self.state.abort_quote();
        if let Some(session) = self.state.session.as_mut() {
            session.source.clear_buffer();
        }
        self.resume_stashed();
        // The stash may have been restored to Playing, Paused or Preparing; a
        // prepared restore is still a resume (the track will play).
        match self.state.playback.track() {
            Some(track) if !matches!(self.state.playback, Playback::Idle) => format!(
                "Skipped quote **{}**. Resuming **{}**.",
                escape_markdown(&name),
                escape_markdown(&track.title)
            ),
            _ => format!(
                "Skipped quote **{}**. The queue is empty.",
                escape_markdown(&name)
            ),
        }
    }

    /// Handles `!stop`: stops playback and clears the queue; the session stays
    /// live (in the voice channel) until `!leave`.
    fn handle_stop(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let cancelled_lookup = self
            .state
            .cancel_lookup(|_| "The pending play request was cancelled by a stop.".to_string());
        if self.state.playback.is_idle()
            && self.state.queue.is_empty()
            && !self.state.is_quote_playing()
        {
            if cancelled_lookup {
                return format!(
                    "Cancelled the pending play request. Start something with `{prefix}play <query>`."
                );
            }
            return format!(
                "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
            );
        }

        let mut dropped = self.state.queue.clear();
        // A playing quote clip is stopped along with the track it set aside:
        // `clear_playback` aborts it (it lives beside the playback slot). It is
        // not a queued track, so it is noted separately instead of inflating
        // the track count.
        let clip_playing = self.state.is_quote_playing();
        let stopped = self.state.clear_playback(PlaybackChange::Stop);
        if stopped.is_some() {
            dropped += 1;
        }
        // A user-initiated stop clears the recovery bound along with the queue.
        self.state.reset_source_recovery();
        // The history is kept so `!prev` still works.
        self.play_idle_silence();
        let where_is_bot = self
            .state
            .session
            .as_ref()
            .and_then(|session| session.channel_id)
            .map_or_else(
                || "Still connected".to_string(),
                |channel_id| format!("Still in <#{channel_id}>"),
            );
        let clip_note = if clip_playing {
            " The quote clip was stopped too."
        } else {
            ""
        };
        format!(
            "Stopped and cleared {dropped} track{}.{clip_note} {where_is_bot} — `{prefix}leave` to disconnect.",
            if dropped == 1 { "" } else { "s" }
        )
    }

    /// Handles `!queue`: lists the current track and the queue.
    fn handle_queue(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if self.state.playback.is_idle() && self.state.queue.is_empty() {
            return format!("The queue is empty. Use `{prefix}play <query>` to add tracks.");
        }

        let mut lines = Vec::new();
        match &self.state.playback {
            Playback::Idle => {}
            Playback::Preparing(preparing) => lines.push(format!(
                "Preparing: {} (`{}`)",
                track_byline(&preparing.track.title, &preparing.track.author),
                format_duration(preparing.track.duration_ms)
            )),
            Playback::Playing(active) => lines.push(format!(
                "Now playing: {} (`{}`)",
                track_byline(&active.track.title, &active.track.author),
                format_duration(active.track.duration_ms)
            )),
            Playback::Paused(active) => lines.push(format!(
                "Paused: {} (`{}`) at `{}`",
                track_byline(&active.track.title, &active.track.author),
                format_duration(active.track.duration_ms),
                format_duration(active.control.position_ms())
            )),
            // A quote clip playing over the set-aside track: show the track as
            // it was when the clip took over, and name the clip.
            Playback::Stashed(stash) => lines.push(format!(
                "{}: {} (`{}`) at `{}` — a quote clip is playing",
                if stash.was_paused {
                    "Paused"
                } else {
                    "Now playing"
                },
                track_byline(&stash.track.title, &stash.track.author),
                format_duration(stash.track.duration_ms),
                format_duration(stash.offset_ms),
            )),
        }
        for (index, track) in self.state.queue.pending().iter().enumerate() {
            lines.push(format!(
                "{}. {} (`{}`)",
                index + 1,
                track_byline(&track.title, &track.author),
                format_duration(track.duration_ms)
            ));
        }
        truncate_queue_lines(&lines)
    }

    /// The one-line refusal a track-control command answers with while a quote
    /// clip plays: the clip has no pause/skip-back/restart semantics, so
    /// `!pause`/`!resume`/`!prev`/`!restart` say so instead of acting on the
    /// stashed track. `!skip` and `!stop` still work (they end the clip).
    fn quote_guard(&self, prefix: &str, command: &str) -> Option<String> {
        self.state.is_quote_playing().then(|| {
            format!(
                "A quote is playing — `{prefix}{command}` does not apply. \
                 Use `{prefix}skip` to end it and resume the track, or `{prefix}stop` to stop."
            )
        })
    }

    /// Handles `!pause`: flips the pump's pause flag. The decoder and its temp
    /// file stay alive, the pump publishes silence instead of audio, and the
    /// position is frozen where it stopped; resuming continues from the same
    /// file at the same position with no re-download or re-decode.
    fn handle_pause(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if let Some(refusal) = self.quote_guard(prefix, "pause") {
            return refusal;
        }
        let previous = std::mem::replace(&mut self.state.playback, Playback::Idle);
        match previous {
            Playback::Paused(active) => {
                // Not a transition: already paused, so the state goes back
                // without a log line.
                self.state.playback = Playback::Paused(active);
                "Playback is already paused.".to_string()
            }
            Playback::Preparing(preparing) => {
                self.state.playback = Playback::Preparing(preparing);
                "Nothing is playing yet — the track is still being prepared.".to_string()
            }
            Playback::Stashed(stash) => {
                // Unreachable: a stashed track always has a clip playing, which
                // `quote_guard` above already refused. Put the state back
                // rather than dropping the track.
                self.state.playback = Playback::Stashed(stash);
                format!("Nothing is playing. Start something with `{prefix}play <query>`.")
            }
            Playback::Idle => {
                format!("Nothing is playing. Start something with `{prefix}play <query>`.")
            }
            Playback::Playing(active) => {
                active.control.set_paused(true);
                let position_ms = active.control.position_ms();
                let title = active.track.title.clone();
                self.state.set_playback_from(
                    "Playing",
                    Playback::Paused(active),
                    PlaybackChange::Pause,
                );
                format!(
                    "Paused **{}** at `{}` ({}% volume). Use `{prefix}resume` to continue.",
                    escape_markdown(&title),
                    format_duration(position_ms),
                    self.state.volume.percent()
                )
            }
        }
    }

    /// Handles `!resume`: clears the pump's pause flag. The same decoder and
    /// temp file continue from the exact frame where they stopped; no media is
    /// fetched or decoded again.
    fn handle_resume(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if let Some(refusal) = self.quote_guard(prefix, "resume") {
            return refusal;
        }
        let previous = std::mem::replace(&mut self.state.playback, Playback::Idle);
        match previous {
            Playback::Paused(active) => {
                active.control.set_paused(false);
                let position_ms = active.control.position_ms();
                let title = active.track.title.clone();
                self.state.set_playback_from(
                    "Paused",
                    Playback::Playing(active),
                    PlaybackChange::Resume,
                );
                format!(
                    "Resuming **{}** from `{}` ({}% volume).",
                    escape_markdown(&title),
                    format_duration(position_ms),
                    self.state.volume.percent()
                )
            }
            Playback::Preparing(preparing) => {
                self.state.playback = Playback::Preparing(preparing);
                "Playback is not paused — the track is still being prepared.".to_string()
            }
            Playback::Playing(active) => {
                self.state.playback = Playback::Playing(active);
                "Playback is not paused.".to_string()
            }
            Playback::Stashed(stash) => {
                self.state.playback = Playback::Stashed(stash);
                format!("Nothing is paused. Start something with `{prefix}play <query>`.")
            }
            Playback::Idle => {
                format!("Nothing is paused. Start something with `{prefix}play <query>`.")
            }
        }
    }

    /// Handles `!player`: posts a fresh now-playing card (with its reaction
    /// controls) in `channel_id` - the channel the command was run in - and
    /// deletes the previous card so the guild is left with exactly one. The
    /// track is not touched: it keeps playing and the new card shows it
    /// (paused, loading, or playing) exactly as the old one did.
    ///
    /// The delete-and-repost is the same pair the move/blast handling relies
    /// on: [`Self::delete_now_playing_message`] forgets the old card (ending a
    /// 💥 burst with it, since the reactions live on that card) and resets the
    /// rendered state, so the caller's `sync_now_playing` posts a new card
    /// instead of editing the old one.
    ///
    /// The success answer is empty: the reposted card is the command's output,
    /// and the handler drops an empty reply instead of posting a second
    /// message. The error answers above are the user's only answer when no
    /// card is posted, so they stay.
    async fn handle_player(&mut self, channel_id: Id<ChannelMarker>, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let Some(previous) = self.state.begin_player_repost(channel_id) else {
            return format!("Nothing is playing. Start something with `{prefix}play <query>`.");
        };
        // Delete the old card so the channel is left with exactly one player;
        // a failure is only logged (the message may already be gone).
        if let Some(previous) = previous
            && let Some(ctx) = self.ctx()
        {
            let _ = tokio::time::timeout(
                NOTE_TIMEOUT,
                now_playing::delete_now_playing(&ctx, previous),
            )
            .await;
        }
        debug!(
            guild = %self.guild_id,
            channel = %channel_id,
            "Reposting the now-playing controls message"
        );
        // The card itself is the answer: no extra text is posted on success.
        String::new()
    }

    /// Handles the shuffle control: shuffles the pending queue in place.
    ///
    /// The current track is not part of the queue (it lives in the playback
    /// state), so only the tracks waiting behind it are reordered: a shuffle
    /// never interrupts what is playing. Fewer than two pending tracks is
    /// nothing to reorder, and the reply says so instead of pretending a
    /// one-track queue was shuffled.
    fn handle_shuffle(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let shuffled = self.state.queue.shuffle();
        // The front of the queue may have changed: a prefetch for what used to
        // be next is dropped instead of downloading a track that moved back.
        self.state.retain_prefetch_for_front();
        if shuffled == 0 {
            return if self.state.queue.is_empty() {
                format!(
                    "Nothing to shuffle — the queue is empty. Add tracks with `{prefix}play <query>`."
                )
            } else {
                "Nothing to shuffle — only one track is queued.".to_string()
            };
        }
        format!("Shuffled {shuffled} queued tracks.")
    }

    /// Handles `!restart`: replays the current track from 0:00 by re-decoding
    /// the same temp file (no re-download). A track that is still being
    /// prepared has no file yet, so it restarts from the beginning of its
    /// fetch instead.
    fn handle_restart(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if let Some(refusal) = self.quote_guard(prefix, "restart") {
            return refusal;
        }
        // A user-initiated restart earns a fresh `SourceClosed` recovery bound.
        self.state.reset_source_recovery();
        let from = self.state.playback.state_name();
        let previous = std::mem::replace(&mut self.state.playback, Playback::Idle);
        let was_paused = matches!(previous, Playback::Paused(_));
        match previous {
            Playback::Stashed(stash) => {
                self.state.playback = Playback::Stashed(stash);
                format!("Nothing is playing. Start something with `{prefix}play <query>`.")
            }
            Playback::Idle => {
                format!("Nothing is playing. Start something with `{prefix}play <query>`.")
            }
            Playback::Preparing(preparing) => {
                // No media yet: cancel the fetch and start the same track over
                // from the beginning.
                if let Some(abort) = preparing.abort {
                    abort.abort();
                }
                self.state.next_generation();
                let track = preparing.track;
                self.launch_prepare(
                    track.clone(),
                    self.state.current_spec(0),
                    PlaybackChange::Restart,
                );
                format!(
                    "Restarting {} from the beginning.",
                    track_byline(&track.title, &track.author)
                )
            }
            Playback::Playing(active) | Playback::Paused(active) => {
                // A streamed track cannot be rewound in place: its temp file is
                // only a prefix of the body. Drop it and re-prepare from byte 0
                // (a fresh stream and temp file), which is the simple correct
                // restart for a stream.
                if let MediaSource::Stream(_) = &active.media {
                    let track = active.track.clone();
                    active.pump.abort();
                    drop(active);
                    self.launch_prepare(
                        track.clone(),
                        self.state.current_spec(0),
                        PlaybackChange::Restart,
                    );
                    return format!(
                        "Restarting {} from the beginning.",
                        track_byline(&track.title, &track.author)
                    );
                }
                // A complete file: re-decode the same file from 0:00, keeping
                // the file and the current volume; the pump is replaced in
                // place.
                let Some(source) = self.state.session.as_ref().map(|s| s.source.clone()) else {
                    self.state.playback = if was_paused {
                        Playback::Paused(active)
                    } else {
                        Playback::Playing(active)
                    };
                    return "Not connected to voice in this server.".to_string();
                };
                active.pump.abort();
                active.control.restart();
                active.control.set_paused(false);
                let generation = self.state.next_generation();
                let spec = self.state.current_spec(0);
                let pump = spawn_music_pump(
                    source,
                    self.guild_id,
                    generation,
                    active.track.clone(),
                    active.media.path().to_path_buf(),
                    spec,
                    Arc::clone(&active.control),
                    self.tx.clone(),
                );
                let track = active.track.clone();
                self.state.set_playback_from(
                    from,
                    Playback::Playing(ActiveTrack {
                        generation,
                        pump,
                        retried: false,
                        ..active
                    }),
                    PlaybackChange::Restart,
                );
                format!(
                    "Restarting {} from the beginning.",
                    track_byline(&track.title, &track.author)
                )
            }
        }
    }

    /// Handles `!prev`: replays the most recently finished track from 0:00.
    /// Anything playing or being prepared is put back at the front of the
    /// queue so it follows the replayed track instead of being lost.
    fn handle_prev(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if let Some(refusal) = self.quote_guard(prefix, "prev") {
            return refusal;
        }
        let Some(previous) = self.state.history.pop() else {
            return format!(
                "There is no previous track to replay. Tracks are remembered as they finish; \
                 start something with `{prefix}play <query>`."
            );
        };
        // Abort the in-flight prepare or pump and drop its temp file, then keep
        // the interrupted track behind the replayed one.
        self.state.displace_playback(PlaybackChange::Prev);
        // A user-initiated replay earns a fresh `SourceClosed` recovery bound.
        self.state.reset_source_recovery();
        let spec = self.state.current_spec(0);
        self.launch_prepare(previous.clone(), spec, PlaybackChange::Prev);
        format!(
            "Replaying: {} (`{}`).",
            track_byline(&previous.title, &previous.author),
            format_duration(previous.duration_ms)
        )
    }

    /// Handles `!volume [0-200]`: shows or sets this guild's playback volume.
    /// A change is applied to the playing or paused track immediately by
    /// updating the gain the pump applies to each decoded sample; no decoder
    /// is restarted and no media is fetched. When nothing is playing it
    /// applies to the next track.
    fn handle_volume(&mut self, request: VolumeRequest, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        match request {
            VolumeRequest::Show => format!(
                "Volume is {}%. Use `{prefix}volume <0-200>` to change it.",
                self.state.volume.percent()
            ),
            VolumeRequest::Set { percent, clamped } => {
                let volume = GuildVolume::clamped(percent);
                let clamped_note = if clamped { " (maximum is 200%)" } else { "" };
                // A manual `!volume` ends any active 💥 burst: the user's
                // explicit choice wins, and the burst is cleared so the new
                // setting is what plays (removing a 💥 later cannot restore
                // an older level over it).
                let was_blasting = std::mem::replace(&mut self.state.blast, false);
                let changed = volume != self.state.volume;
                self.state.volume = volume;
                if !changed && !was_blasting {
                    return format!(
                        "Volume is already {}%{clamped_note}. Use `{prefix}volume <0-200>` to change it.",
                        volume.percent()
                    );
                }
                // Apply the (non-blast) setting to the live pump, including when
                // the only change was ending a burst. A playing quote clip takes
                // the new gain too.
                self.state.apply_effective_volume();
                if self.state.is_quote_playing() {
                    return format!(
                        "Volume set to {}%{clamped_note}. It applies to the quote clip immediately.",
                        volume.percent()
                    );
                }
                match &self.state.playback {
                    Playback::Playing(_) | Playback::Paused(_) => {
                        if self.state.playback.is_paused() {
                            return format!(
                                "Volume set to {}%{clamped_note}. It applies when `{prefix}resume` continues playback.",
                                volume.percent()
                            );
                        }
                        return format!(
                            "Volume set to {}%{clamped_note}. It applies to the current track immediately.",
                            volume.percent()
                        );
                    }
                    Playback::Preparing(_) => {
                        return format!(
                            "Volume set to {}%{clamped_note}. It applies to the track that is starting.",
                            volume.percent()
                        );
                    }
                    Playback::Idle | Playback::Stashed(_) => {}
                }
                format!(
                    "Volume set to {}%{clamped_note}. It applies to the next track.",
                    volume.percent()
                )
            }
        }
    }

    /// Handles a track ending (stream EOF or an unrecoverable failure): advances
    /// the queue. If the queue is empty, the silence takes over (the session
    /// stays live). Stale generations (the pump was already replaced by a
    /// skip/stop/new track) are discarded.
    ///
    /// Failures during auto-advance are logged and also posted in the guild's
    /// last command channel when one is known, so a listener sees why a track
    /// was skipped.
    fn handle_track_finished(&mut self, generation: u64) {
        if !self.state.is_current_generation(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale track-end notification (generation {generation})."
            );
            return;
        }

        // The track that just finished is what `!prev` replays: record it
        // before advancing, and drop its temp file (the pump already ended).
        self.state.record_finished_track();
        // The track that finished is gone: a recovery spent on it no longer
        // bounds the next one.
        self.state.reset_source_recovery();
        match self.kick_start() {
            Some(track) => {
                info!(guild = %self.guild_id, title = %track.title, "Advancing to the next track");
            }
            None => {
                debug!(
                    guild = %self.guild_id,
                    "Queue empty after track end; playing the silence."
                );
                self.play_idle_silence();
            }
        }
    }

    /// Starts the next queued track: launches the prepare task off the actor
    /// for the front of the queue and returns that track. `None` when the
    /// queue is empty or the session is not live.
    ///
    /// Nothing is dropped here any more: every queued track is either a ready
    /// YouTube entry or a Spotify entry awaiting its lazy match, and a Spotify
    /// track that cannot be matched is a track-level failure the prepare task
    /// reports (see [`Self::handle_prepared`]), where the same consecutive-fail
    /// cap applies as to any other start failure.
    fn kick_start(&mut self) -> Option<QueuedTrack> {
        if !self.state.is_live() {
            return None;
        }
        let track = self.state.queue.take_next()?;
        // Starting a queued track ends any quote clip playing over the state:
        // two decoders publishing into the same source would interleave.
        self.state.abort_quote();
        // A track resumed after a closed source starts at the position it
        // stopped at, and stays paused if it was paused there; any other
        // start begins at 0:00.
        let resume = self.state.take_recovery_resume_for(&track.identity());
        let spec = self.state.current_spec(resume.offset_ms);
        // A prefetch made for exactly this track (the front of the queue while
        // the previous track played) has its media in hand, so the handover
        // goes straight to the decoder. Anything else (no prefetch, one for a
        // different track, one still downloading, or a file that is gone)
        // takes the ordinary prepare path.
        // A prefetch still downloading carries on as this start's prepare.
        if let Some(abort) = self.state.take_in_flight_prefetch(&track.identity()) {
            self.adopt_prefetch(track.clone(), spec, resume.paused, abort);
            return Some(track);
        }
        match self.state.take_prefetch_for(&track.identity()) {
            Some(outcome) => {
                self.start_prefetched(track.clone(), spec, resume.paused, outcome);
            }
            None => {
                self.launch_prepare(track.clone(), spec, PlaybackChange::Play);
                self.state.mark_preparing_paused(resume.paused);
            }
        }
        Some(track)
    }

    /// Makes the running prefetch task the prepare for `track`, so the part
    /// already downloaded is not thrown away.
    fn adopt_prefetch(
        &mut self,
        track: QueuedTrack,
        spec: PlaybackSpec,
        paused: bool,
        abort: tokio::task::AbortHandle,
    ) {
        if let Some(session) = self.state.session.as_mut() {
            session.pump.abort();
            session.source.clear_buffer();
            session.pump = tokio::spawn(silence_pump(session.source.clone()));
        }
        let generation = self.state.next_generation();
        self.state.adopted_prefetch = Some((generation, track.identity()));
        self.state.set_playback(
            Playback::Preparing(Preparing {
                generation,
                track,
                spec,
                retried: false,
                paused,
                abort: Some(abort),
            }),
            PlaybackChange::Play,
        );
    }

    /// Starts `track` from a prefetched outcome: the same settlement the
    /// prepare path reaches when the media arrives, entered directly because
    /// the media is already in hand. The generation, the prepare's slot and
    /// the failure handling are the ordinary ones: the silence covers the
    /// handover, the outcome goes through [`Self::handle_prepared`] (so a
    /// prefetched failure counts as a start failure exactly like a live one),
    /// and the decoder starts from `spec`.
    fn start_prefetched(
        &mut self,
        track: QueuedTrack,
        spec: PlaybackSpec,
        paused: bool,
        outcome: PreparedOutcome,
    ) {
        if let Some(session) = self.state.session.as_mut() {
            session.pump.abort();
            session.source.clear_buffer();
            // No gap to cover with a silence task: `handle_prepared` starts
            // the music pump on the next line, so nothing else publishes.
        }
        let generation = self.state.next_generation();
        self.state.set_playback(
            Playback::Preparing(Preparing::ready(generation, track, spec, paused)),
            PlaybackChange::Play,
        );
        self.handle_prepared(generation, outcome);
    }

    /// Spawns the prepare task for `track`: it matches the track to a YouTube
    /// video id (for a Spotify track: a memo lookup, then a YouTube search) and
    /// resolves and fetches the media stream with yt-dlp, then sends the
    /// result back to this actor. Nothing here awaits: the actor stays
    /// responsive to `!skip`/`!stop`/`!leave` while the match and download run,
    /// and an abort cancels the in-flight search with the task.
    ///
    /// `spec` is where the decode starts (0 for a fresh track, the current
    /// position for a retry whose media file disappeared). The guild's volume
    /// is not part of the spec: it is applied to the decoded samples at publish
    /// time, so a volume change never re-prepares a track.
    fn launch_prepare(&mut self, track: QueuedTrack, spec: PlaybackSpec, reason: PlaybackChange) {
        self.launch_prepare_inner(track, spec, false, reason);
    }

    /// Re-prepares a track whose chunked stream was interrupted: the fresh
    /// `ActiveTrack` is marked retried, so a second interruption advances the
    /// queue instead of looping.
    fn launch_prepare_retry(
        &mut self,
        track: QueuedTrack,
        spec: PlaybackSpec,
        reason: PlaybackChange,
    ) {
        self.launch_prepare_inner(track, spec, true, reason);
    }

    /// The shared body of [`Self::launch_prepare`] and
    /// [`Self::launch_prepare_retry`]; `retried` becomes
    /// [`Preparing::retried`].
    ///
    /// This is where a Spotify track is matched to YouTube: the match runs in
    /// the spawned task (never on the actor), just before the download, so
    /// only the track actually being prepared searches.
    fn launch_prepare_inner(
        &mut self,
        track: QueuedTrack,
        spec: PlaybackSpec,
        retried: bool,
        reason: PlaybackChange,
    ) {
        if let Some(session) = self.state.session.as_mut() {
            session.pump.abort();
            session.source.clear_buffer();
            // Keep the microphone alive while the media is fetched.
            session.pump = tokio::spawn(silence_pump(session.source.clone()));
        }
        let generation = self.state.next_generation();
        let ytdlp = self.ytdlp.clone();
        let tx = self.tx.clone();
        let catalog = self.catalog.clone();
        let cache = self.resolve_cache.clone();
        let preparing_track = track.clone();
        let handle = tokio::spawn(async move {
            let outcome = prepare_track(&preparing_track, catalog.as_ref(), &cache, &ytdlp).await;
            let _ = tx.send(GuildCommand::Prepared {
                generation,
                outcome,
            });
        });
        // The launched track is no longer the queued next track (it was taken
        // off the front, or is a replay of the current one), so a prefetch for
        // something that is no longer next is dropped and its task aborted.
        self.state.retain_prefetch_for_front();
        self.state.set_playback(
            Playback::Preparing(Preparing {
                generation,
                track,
                spec,
                retried,
                paused: false,
                abort: Some(handle.abort_handle()),
            }),
            reason,
        );
    }

    /// Starts prefetching the front of the pending queue: the same
    /// match-and-download the start path runs, done while the current track
    /// plays so the next one has its media in hand when this one ends (the
    /// gap between tracks drops to the handover). Nothing is removed from the
    /// queue: the track keeps its place and an ordinary start still runs if
    /// the prefetch is gone by then.
    ///
    /// Only a live session with a track actually playing prefetches, and only
    /// when nothing is prefetched already; the outcome arrives as
    /// [`GuildCommand::Prefetched`].
    fn launch_prefetch(&mut self) {
        if !self.state.is_live() {
            return;
        }
        // Only a track that has actually started is touched: prefetching while
        // a prepare is still in flight would run two downloads at once for the
        // one gap that prefetching cannot shorten anyway.
        if self.state.playback.started_track().is_none() {
            return;
        }
        if self.state.prefetch.is_some() {
            return;
        }
        let Some(next) = self.state.queue.pending().first() else {
            return;
        };
        let identity = next.identity();
        let track = next.clone();
        let ytdlp = self.ytdlp.clone();
        let tx = self.tx.clone();
        let catalog = self.catalog.clone();
        let cache = self.resolve_cache.clone();
        let reported = identity.clone();
        let handle = tokio::spawn(async move {
            let outcome = prepare_track(&track, catalog.as_ref(), &cache, &ytdlp).await;
            let _ = tx.send(GuildCommand::Prefetched {
                track_identity: reported,
                outcome,
            });
        });
        debug!(
            guild = %self.guild_id,
            track = %identity,
            "Prefetching the next queued track while the current one plays"
        );
        self.state.prefetch = Some(Prefetch::in_flight(identity, handle.abort_handle()));
    }

    /// Handles the result of a prefetch task: the prepared media (or failure)
    /// of the queued next track, kept until that track starts. A result for a
    /// prefetch that was discarded or replaced (a skip, a shuffle, a new front)
    /// is dropped.
    fn handle_prefetched(&mut self, track_identity: String, outcome: PreparedOutcome) {
        if let Some(generation) = self.state.claim_adopted_prefetch(&track_identity) {
            self.handle_prepared(generation, outcome);
            return;
        }
        if !self.state.complete_prefetch(&track_identity, outcome) {
            debug!(
                guild = %self.guild_id,
                track = %track_identity,
                "Discarding a prefetch result that is no longer wanted"
            );
        }
    }

    /// Handles the result of a prepare task. A result whose generation is stale
    /// (the prepare was cancelled or replaced) is discarded, as is a result
    /// that arrived while another prepare is in flight.
    fn handle_prepared(&mut self, generation: u64, outcome: PreparedOutcome) {
        let Playback::Preparing(preparing) = &self.state.playback else {
            debug!(
                guild = %self.guild_id,
                "Discarding a prepare result with no prepare in flight."
            );
            return;
        };
        if preparing.generation != generation || !self.state.is_current_generation(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale prepare result (generation {generation})."
            );
            return;
        }
        let Playback::Preparing(preparing) =
            std::mem::replace(&mut self.state.playback, Playback::Idle)
        else {
            unreachable!("the match above established Preparing");
        };
        let mut track = preparing.track;
        let spec = preparing.spec;
        let retried = preparing.retried;
        let was_paused = preparing.paused;

        // The session may have been torn down while the media was fetched.
        if !self.state.is_live() {
            debug!(
                guild = %self.guild_id,
                "Discarding a prepare result: the session is no longer live."
            );
            self.state.set_playback_from(
                "Preparing",
                Playback::Idle,
                PlaybackChange::RoomDisconnected,
            );
            return;
        }

        match outcome {
            PreparedOutcome::Ready { video_id, media } => {
                // A Spotify track matched its YouTube video: the queued track
                // now carries that video id, so history, `!prev` and the
                // now-playing view report the track that actually played.
                track.source = QueuedSource::YouTube { video_id };
                let control =
                    PlaybackControl::new(spec.offset_ms, self.state.effective_volume_percent());
                if was_paused {
                    // A track recovered while the user had it paused comes back
                    // paused at the offset: the pump publishes silence until
                    // `!resume`, instead of starting to play on its own.
                    control.set_paused(true);
                }
                let Some(session) = self.state.session.as_mut() else {
                    return;
                };
                let pump = match &media {
                    // A complete file is decoded straight from disk.
                    MediaSource::File(file) => spawn_music_pump(
                        session.source.clone(),
                        self.guild_id,
                        generation,
                        track.clone(),
                        file.path().to_path_buf(),
                        spec,
                        Arc::clone(&control),
                        self.tx.clone(),
                    ),
                    // A long track is fed to FFmpeg's stdin in chunks as it
                    // plays. Only a File is a cache entry, so only a File is
                    // pinned below.
                    MediaSource::Stream(stream) => spawn_stream_pump(
                        session.source.clone(),
                        self.guild_id,
                        generation,
                        track.clone(),
                        Arc::clone(stream),
                        spec,
                        Arc::clone(&control),
                        self.tx.clone(),
                    ),
                };
                // The music pump is now the only publisher: stop the silence
                // pump that covered the prepare gap (two pumps would race for
                // the same source).
                session.pump.abort();
                // Protect the file being decoded from cache eviction (a long
                // track outlives the eviction grace window, and `!restart`
                // re-opens it). A stream is a per-play temp file and never a
                // cache entry, so it has nothing to pin. The pin is released
                // by `clear_playback`.
                if let MediaSource::File(file) = &media {
                    self.state.pin_media(file.path());
                }
                self.state.cache_retry_used = false;
                // A recovery spent on a *different* track is stale now that this
                // one started; the same track keeps its record so an automatic
                // recovery cannot reset its own bound.
                self.state.note_track_started(&track.identity());
                let started = if was_paused {
                    Playback::Paused(ActiveTrack {
                        generation,
                        track: track.clone(),
                        media,
                        control,
                        pump,
                        retried,
                    })
                } else {
                    Playback::Playing(ActiveTrack {
                        generation,
                        track: track.clone(),
                        media,
                        control,
                        pump,
                        retried,
                    })
                };
                self.state
                    .set_playback_from("Preparing", started, PlaybackChange::Prepared);
                self.state.reset_start_failures();
                // The track is playing: start fetching the queued next one now
                // so the handover when this one ends has its media in hand.
                self.launch_prefetch();
                info!(
                    guild = %self.guild_id,
                    title = %track.title,
                    video_id = %track.video_id().unwrap_or("<matched>"),
                    offset_ms = spec.offset_ms,
                    paused = was_paused,
                    volume_percent = self.state.volume.percent(),
                    "Started track decoding"
                );
            }
            PreparedOutcome::Failed(failure) => {
                // A systemic failure leaves the track queued and stops; a
                // track-level failure (a Spotify track with no YouTube match,
                // or a media error about the track) drops this track and tries
                // the next, unless too many tracks in a row have already
                // failed (a queue of unmatchable tracks must not burn through
                // every entry). `record_start_failure` is only consulted for a
                // track-level failure, so a systemic error never consumes the
                // cap.
                let message = failure.message();
                // The prepare is gone and the slot is idle again: log the
                // transition before a possible next track is launched.
                self.state.set_playback_from(
                    "Preparing",
                    Playback::Idle,
                    PlaybackChange::PrepareFailed,
                );
                let may_try_next = !failure.is_systemic() && self.state.record_start_failure();
                match failure_disposition(&failure, may_try_next) {
                    FailureDisposition::Requeue => {
                        // Nothing is wrong with the track itself: keep it queued
                        // (one copy, at the front) and stop, so a broken yt-dlp
                        // or an broken yt-dlp does not burn through the
                        // tracks behind it.
                        warn!(
                            guild = %self.guild_id,
                            title = %track.title,
                            %message,
                            "A systemic failure prevented the track from starting; keeping it queued"
                        );
                        self.state.queue.requeue_front(track);
                        self.play_idle_silence();
                        self.post_system_note(&format!(
                            "Could not start the next track: system error ({message}); it is still queued."
                        ));
                    }
                    FailureDisposition::TryNext => {
                        warn!(
                            guild = %self.guild_id,
                            title = %track.title,
                            %message,
                            "Failed to start a track; dropping it and trying the next one"
                        );
                        if self.kick_start().is_none() {
                            self.play_idle_silence();
                        }
                        self.post_system_note(&format!(
                            "Could not start the next track: {}: {message}",
                            track.title
                        ));
                    }
                    FailureDisposition::Stop => {
                        // Stop trying: the rest stays pending so a later `!skip`
                        // or `!play` can try again once the problem is fixed.
                        warn!(
                            guild = %self.guild_id,
                            title = %track.title,
                            %message,
                            "Failed to start a track; stopping after the consecutive-failure cap"
                        );
                        self.play_idle_silence();
                        self.post_system_note(&format!(
                            "Could not start the next track: {}: {message}; stopped after {MAX_CONSECUTIVE_START_FAILURES} tracks in a row failed to start",
                            track.title
                        ));
                    }
                }
            }
        }
    }

    /// Handles a pump task's report for `generation`. A stale report (the pump
    /// was replaced by a skip/stop/restart/new track) is discarded.
    async fn handle_pump_report(&mut self, generation: u64, report: PumpReport) {
        if !self.state.is_current_generation(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale pump report (generation {generation})."
            );
            return;
        }
        match report {
            PumpReport::Finished => self.handle_track_finished(generation),
            PumpReport::SourceClosed => self.handle_source_closed().await,
            PumpReport::Interrupted(reason) => self.handle_pump_interrupted(generation, &reason),
            PumpReport::Failed(err) => {
                // A decode failure on a cached file can mean the cached copy
                // itself is bad (a truncated/corrupt download): invalidate the
                // cache entry and re-prepare the track once (a fresh download
                // via yt-dlp) before advancing the queue. Only a real cache
                // entry is invalidated; a temp file is simply dropped.
                let cached_path = self.state.track_media_path().filter(|path| {
                    !self.state.cache_retry_used
                        && self.state.is_cache_entry(path)
                        && self.state.media_cache.invalidate(path)
                });
                if let Some(path) = cached_path {
                    warn!(
                        %err,
                        guild = %self.guild_id,
                        path = %path.display(),
                        "FFmpeg failed on a cached media file; invalidating it and re-downloading once"
                    );
                    let track = self.state.clear_playback(PlaybackChange::DecodeFailed);
                    self.state.cache_retry_used = true;
                    if let Some(track) = track {
                        let spec = self.state.current_spec(0);
                        self.launch_prepare(track, spec, PlaybackChange::DecodeFailed);
                    } else {
                        self.play_idle_silence();
                    }
                } else {
                    warn!(
                        %err,
                        guild = %self.guild_id,
                        "FFmpeg music playback failed; advancing the queue"
                    );
                    self.handle_track_finished(generation);
                }
            }
        }
    }

    /// Handles a quote-clip pump report for `generation`. A stale report (the
    /// clip was skipped, stopped or replaced) is discarded. On a normal end the
    /// stashed track is restored; a decode failure or interruption does the
    /// same and notes it.
    async fn handle_quote_report(&mut self, generation: u64, report: QuoteReport) {
        if !self.state.is_current_quote(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale quote clip report (generation {generation})."
            );
            return;
        }
        let Some(quote) = self.state.quote.take() else {
            return;
        };
        let name = quote.name;
        match report {
            QuoteReport::Finished => {
                debug!(guild = %self.guild_id, quote = %name, "Quote clip finished");
            }
            QuoteReport::Interrupted(reason) => {
                warn!(guild = %self.guild_id, quote = %name, %reason, "Quote clip was interrupted");
            }
            QuoteReport::Failed(err) => {
                warn!(guild = %self.guild_id, quote = %name, %err, "Quote clip playback failed");
            }
            QuoteReport::SourceClosed => {
                // The source is unusable: the session cannot publish another
                // frame, so starting the stashed track on it would only fail.
                // Put the stashed track back at the front of the queue at the
                // position it stopped at and run the same bounded
                // rejoin-and-resume the music path uses; with nothing stashed
                // there is nothing to resume, so the guild just goes quiet.
                warn!(
                    guild = %self.guild_id,
                    quote = %name,
                    "The audio source closed during a quote clip"
                );
                self.source_closed_during_quote().await;
                return;
            }
        }
        self.resume_stashed();
    }

    /// Handles the LiveKit audio source closing while a quote clip plays: the
    /// session cannot publish another frame, so the stashed track is put back
    /// at the front of the queue at its stashed offset and the same bounded
    /// rejoin-and-resume `SourceClosed` recovery runs. With nothing stashed
    /// (the clip played into an idle guild) there is nothing to resume: the
    /// guild goes quiet and the next command starts a fresh session.
    async fn source_closed_during_quote(&mut self) {
        let Playback::Stashed(stash) = std::mem::replace(&mut self.state.playback, Playback::Idle)
        else {
            self.state
                .set_playback_from("Stashed", Playback::Idle, PlaybackChange::SourceClosed);
            self.play_idle_silence();
            return;
        };
        let offset_ms = stash.offset_ms;
        let was_paused = stash.was_paused;
        let track = stash.track;
        let identifier = track.identity();
        let channel_id = self.recovery_channel();
        let action =
            source_closed_action(self.state.source_recovery.as_ref(), &identifier, channel_id);
        // The track goes back to the front of the queue (its temp file is
        // dropped with the stash): the new session's start re-prepares it.
        self.state.queue.requeue_front(track);
        self.state
            .set_playback_from("Stashed", Playback::Idle, PlaybackChange::SourceClosed);
        match action {
            SourceClosedAction::Recover(channel_id) => {
                warn!(
                    guild = %self.guild_id,
                    track = %identifier,
                    offset_ms,
                    was_paused,
                    channel_id = ?channel_id,
                    "The LiveKit audio source closed during a quote clip; rejoining to resume the track"
                );
                self.state.source_recovery = Some(SourceRecovery {
                    identifier,
                    offset_ms,
                    was_paused,
                    pending: true,
                });
                self.start_source_recovery(channel_id).await;
            }
            SourceClosedAction::GiveUp => {
                warn!(
                    guild = %self.guild_id,
                    track = %identifier,
                    offset_ms,
                    "The LiveKit audio source closed again; stopping playback"
                );
                self.fail_source_recovery();
            }
        }
    }

    /// Restores the track a quote clip set aside: re-decodes the kept file from
    /// the stashed offset (no re-download), or re-prepares the track when there
    /// is no reusable media (a streamed track, or the file disappeared). With
    /// nothing stashed the guild goes back to idle silence.
    fn resume_stashed(&mut self) {
        let from = self.state.playback.state_name();
        let Playback::Stashed(stash) = std::mem::replace(&mut self.state.playback, Playback::Idle)
        else {
            // Nothing was stashed (the clip played into an idle guild) or the
            // slot already moved on: continue the queue if anything is waiting
            // behind (the same resume a track end runs), otherwise go back to
            // idle silence.
            if from != "Idle" {
                self.state
                    .set_playback_from(from, Playback::Idle, PlaybackChange::QuoteResume);
            }
            if self.kick_start().is_none() {
                self.play_idle_silence();
            }
            return;
        };
        let Some(session) = self.state.session.as_ref().map(|s| s.source.clone()) else {
            // The session ended while the clip played: the stashed track has
            // nowhere to play. Put it back at the front of the queue so a later
            // join/play picks it up.
            self.state.queue.requeue_front(stash.track);
            self.state
                .set_playback_from(from, Playback::Idle, PlaybackChange::QuoteResume);
            return;
        };
        // A reusable file is re-decoded from the stashed offset: no download,
        // no re-prepare. Anything else (a streamed track's temp file is only a
        // prefix, and a swept file is gone) is re-prepared from the offset.
        let Some(media) = stash.media.filter(|media| match media {
            MediaSource::File(file) => file.path().exists(),
            MediaSource::Stream(_) => false,
        }) else {
            self.state
                .set_playback_from(from, Playback::Idle, PlaybackChange::QuoteResume);
            let spec = self.state.current_spec(stash.offset_ms);
            self.launch_prepare(stash.track, spec, PlaybackChange::QuoteResume);
            // A track the user had paused comes back paused.
            if stash.was_paused {
                self.state.mark_preparing_paused(true);
            }
            return;
        };
        let spec = self.state.current_spec(stash.offset_ms);
        if let Some(session) = self.state.session.as_mut() {
            // The clip's pump is gone and any silence pump that covered the gap
            // must stop before the music pump starts, or two publishers race
            // for the source. Stale PCM from the clip is dropped too.
            session.pump.abort();
            session.source.clear_buffer();
        }
        let generation = self.state.next_generation();
        let control = PlaybackControl::new(stash.offset_ms, self.state.effective_volume_percent());
        if stash.was_paused {
            control.set_paused(true);
        }
        let track = stash.track;
        let pump = spawn_music_pump(
            session,
            self.guild_id,
            generation,
            track.clone(),
            media.path().to_path_buf(),
            spec,
            Arc::clone(&control),
            self.tx.clone(),
        );
        let started = if stash.was_paused {
            Playback::Paused(ActiveTrack {
                generation,
                track,
                media,
                control,
                pump,
                retried: false,
            })
        } else {
            Playback::Playing(ActiveTrack {
                generation,
                track,
                media,
                control,
                pump,
                retried: false,
            })
        };
        self.state
            .set_playback_from(from, started, PlaybackChange::QuoteResume);
        self.launch_prefetch();
    }

    /// Handles the LiveKit audio source closing mid-track: the room's media
    /// path is unusable (the source's internal buffer stopped draining), so the
    /// session cannot publish another frame. Attempts a bounded recovery: the
    /// track is put back at the front of the queue at the position it stopped
    /// at, the guild rejoins its voice channel (a fresh room and source), and
    /// the track resumes there on the new session's grant. One recovery per
    /// track: a `SourceClosed` for a track that already spent its recovery
    /// posts a chat note and stops instead of retrying forever. A failure to
    /// even start the rejoin (no channel, op 4 failed) posts the same note.
    ///
    /// Only a music pump reports [`PumpReport::SourceClosed`], and a music
    /// pump only runs under a started track (playing or paused), so there is
    /// always a current track here: the silence pump logs and exits without
    /// reporting, and a report from a replaced pump is discarded as stale by
    /// generation before it reaches this handler. A report with no current
    /// track is therefore a logic error, not an idle path; it is logged and
    /// dropped rather than given its own recovery behaviour.
    ///
    /// The failure note goes to [`Self::post_system_note`], which prefers the
    /// captured `!play` channel ([`GuildState::notify_channel`]) and falls
    /// back to the guild's system channel; a failed rejoin does not clear
    /// `notify_channel`, so the note still lands where playback was started.
    async fn handle_source_closed(&mut self) {
        let Some(identifier) = self.state.playback.track().map(|track| track.identity()) else {
            debug!(
                guild = %self.guild_id,
                "Discarding a SourceClosed report with no current track."
            );
            return;
        };
        let offset_ms = self.state.live_position_ms();
        let was_paused = self.state.playback.is_paused();
        let channel_id = self.recovery_channel();
        let action =
            source_closed_action(self.state.source_recovery.as_ref(), &identifier, channel_id);
        // Put the interrupted track back at the front of the queue (once),
        // dropping its temp file: the new session's start re-prepares it. The
        // position was captured above, before the control is dropped.
        self.state.suspend_playback(PlaybackChange::SourceClosed);
        match action {
            SourceClosedAction::Recover(channel_id) => {
                warn!(
                    guild = %self.guild_id,
                    track = %identifier,
                    offset_ms,
                    was_paused,
                    channel_id = ?channel_id,
                    "The LiveKit audio source closed; rejoining to resume the track"
                );
                self.state.source_recovery = Some(SourceRecovery {
                    identifier,
                    offset_ms,
                    was_paused,
                    pending: true,
                });
                self.start_source_recovery(channel_id).await;
            }
            SourceClosedAction::GiveUp => {
                warn!(
                    guild = %self.guild_id,
                    track = %identifier,
                    offset_ms,
                    "The LiveKit audio source closed again; stopping playback"
                );
                self.fail_source_recovery();
            }
        }
    }

    /// The channel a `SourceClosed` recovery should rejoin: the live session's
    /// channel, or a pending join's channel when the session is already gone.
    fn recovery_channel(&self) -> Option<Id<ChannelMarker>> {
        self.state
            .session
            .as_ref()
            .and_then(|session| session.channel_id)
            .or_else(|| self.state.pending.as_ref().map(|join| join.channel_id))
    }

    /// Starts the rejoin half of a `SourceClosed` recovery: closes the dead
    /// room and sends op 4 for `channel_id`, so a fresh grant arrives and
    /// starts a new session (which resumes the queued track at the recorded
    /// offset, still paused when it was paused). The pending join is bounded
    /// by [`JOIN_TIMEOUT`] like any other join. A join that cannot be started
    /// at all fails the recovery (the caller posts the note).
    async fn start_source_recovery(&mut self, channel_id: Id<ChannelMarker>) {
        let prefix = self.state.prefix.clone();
        // The old room (and its source) is closed so the rejoin's grant builds
        // a fresh one instead of moving a connection that can no longer
        // publish.
        end_session(&mut self.state.session);
        match self.begin_join(channel_id, &prefix).await {
            JoinStart::Pending | JoinStart::Moving => {}
            JoinStart::AlreadyThere => {
                // Nothing is live (the session was just ended), so this cannot
                // happen; treat it as a failure so the guild is never left
                // waiting for a grant that will not come.
                self.fail_source_recovery();
            }
            JoinStart::Failed(msg) => {
                warn!(
                    guild = %self.guild_id,
                    %msg,
                    "Failed to rejoin the voice channel to recover from a closed audio source"
                );
                self.fail_source_recovery();
            }
        }
    }

    /// Gives up on a `SourceClosed` recovery: drops the recovery record (so a
    /// later user command starts clean) and posts the chat note telling the
    /// user playback stopped and how to resume. The track stays at the front
    /// of the queue, so the resume command restarts it.
    fn fail_source_recovery(&mut self) {
        self.state.clear_source_recovery();
        let prefix = self.state.prefix.clone();
        self.play_idle_silence();
        self.post_system_note(&source_recovery_failed_note(&prefix));
    }

    /// Handles an interrupted decode: retry once from the current position
    /// using the same temp file (no re-download). Only if the file is gone is
    /// the media fetched again, from the current position. A second
    /// interruption advances the queue.
    fn handle_pump_interrupted(&mut self, generation: u64, reason: &str) {
        let (track, offset_ms, media_path, was_paused) = match &self.state.playback {
            Playback::Playing(active) => (
                active.track.clone(),
                active.control.position_ms(),
                active.media.path().to_path_buf(),
                false,
            ),
            Playback::Paused(active) => (
                active.track.clone(),
                active.control.position_ms(),
                active.media.path().to_path_buf(),
                true,
            ),
            Playback::Idle | Playback::Preparing(_) | Playback::Stashed(_) => return,
        };
        let is_stream = match &self.state.playback {
            Playback::Playing(active) | Playback::Paused(active) => active.media.is_stream(),
            Playback::Idle | Playback::Preparing(_) | Playback::Stashed(_) => return,
        };
        if self.state.playback.generation() != Some(generation) {
            return;
        }
        let retried = match &self.state.playback {
            Playback::Playing(active) | Playback::Paused(active) => active.retried,
            Playback::Idle | Playback::Preparing(_) | Playback::Stashed(_) => return,
        };
        if retried {
            warn!(
                %reason,
                guild = %self.guild_id,
                title = %track.title,
                "Playback was interrupted again; advancing the queue"
            );
            self.handle_track_finished(generation);
            return;
        }
        warn!(
            %reason,
            guild = %self.guild_id,
            title = %track.title,
            "Playback was interrupted; retrying once from the current position"
        );
        // Drop any PCM queued from the interrupted pass so the retry is not
        // preceded by a stale fragment.
        if let Some(session) = self.state.session.as_mut() {
            session.source.clear_buffer();
        }
        let Some(source) = self.state.session.as_ref().map(|s| s.source.clone()) else {
            self.state.clear_playback(PlaybackChange::Disconnected);
            return;
        };
        if is_stream {
            // A streamed track's temp file is only a prefix of the body, so it
            // cannot be re-decoded from an offset. Retry once by dropping the
            // stream and re-preparing from the current position (a fresh stream
            // from byte 0 decoded with an output-side `-ss <position>`). The
            // retried flag is carried into the new prepare so a second
            // interruption advances the queue.
            self.state.clear_playback(PlaybackChange::Interrupted);
            let spec = self.state.current_spec(offset_ms);
            self.launch_prepare_retry(track, spec, PlaybackChange::Interrupted);
            return;
        }
        if !media_path.exists() {
            // The temp file is gone (e.g. swept): fetch the media again from
            // the current position. The old track is dropped (its file is
            // already gone) and the prepare re-creates it.
            self.state.clear_playback(PlaybackChange::Interrupted);
            let spec = self.state.current_spec(offset_ms);
            self.launch_prepare(track, spec, PlaybackChange::Interrupted);
            return;
        }
        // Re-decode the same file from the current position.
        let new_generation = self.state.next_generation();
        let spec = self.state.current_spec(offset_ms);
        let active = match &mut self.state.playback {
            Playback::Playing(active) | Playback::Paused(active) => active,
            Playback::Idle | Playback::Preparing(_) | Playback::Stashed(_) => return,
        };
        active.pump.abort();
        active.retried = true;
        active.generation = new_generation;
        active.control.seek(offset_ms);
        // A paused track stays paused: the new decoder publishes silence
        // until the user resumes.
        active.control.set_paused(was_paused);
        let pump = spawn_music_pump(
            source,
            self.guild_id,
            new_generation,
            track,
            media_path,
            spec,
            Arc::clone(&active.control),
            self.tx.clone(),
        );
        active.pump = pump;
    }

    /// Handles a room-side disconnect for session `session_id`: tears the
    /// session down, notifies the guild when a channel is known, and leaves the
    /// queue as it was so a later `!play` can continue. Stale notifications
    /// (the room was already replaced) are ignored.
    fn handle_room_disconnected(&mut self, session_id: u64, reason: &str) {
        if !self.state.is_current_session(session_id) {
            debug!(
                guild = %self.guild_id,
                "Discarding a disconnect event for a replaced room (session {session_id})."
            );
            return;
        }
        warn!(
            guild = %self.guild_id,
            reason = %reason,
            "The LiveKit room disconnected unexpectedly; tearing the session down"
        );
        if let Some(channel_id) = self.forget_lost_session() {
            self.post_system_note(&format!(
                "The voice connection to <#{channel_id}> was lost ({reason}); the queue is kept, \
                 run a command to reconnect."
            ));
        }
    }

    /// Forgets a session the bot no longer has: closes the room, cancels a
    /// lookup started for it, puts the interrupted track back at the front of
    /// the queue, and drops a `SourceClosed` recovery bound to it. Returns the
    /// channel the dead session was in (if known) so the caller can post its
    /// own note. The shared core of a room-side disconnect and of being removed
    /// from voice by someone else.
    fn forget_lost_session(&mut self) -> Option<Id<ChannelMarker>> {
        let channel_id = self
            .state
            .session
            .as_ref()
            .and_then(|session| session.channel_id);
        end_session(&mut self.state.session);
        // A lookup started for the dead room: cancel it so its reply does not
        // claim tracks were queued into a session that is gone.
        self.state.cancel_lookup(|_| {
            "The voice connection was lost before the play request resolved.".to_string()
        });
        // A track that was playing or being prepared belongs to the dead room:
        // put it back at the front of the queue so the next start retries it.
        self.state
            .suspend_playback(PlaybackChange::RoomDisconnected);
        // A `SourceClosed` recovery bound belongs to the session that died
        // with the room; the caller's note is this path's own report.
        self.state.reset_source_recovery();
        channel_id
    }

    /// Posts a short note where the guild can see it: the channel the last
    /// command for this guild arrived in ([`GuildState::notify_channel`]),
    /// falling back to the guild's system channel when the gateway cache knows
    /// one. Used for notes the user did not ask for and so has no command
    /// reply to read (auto-advance, a systemic start failure); they belong
    /// where the `!play` was run, not in the server's general chat. Without any
    /// channel the event is only logged.
    fn post_system_note(&self, message: &str) {
        let Some(ctx) = self.ctx() else {
            return;
        };
        let Some(channel_id) = self.note_channel(&ctx) else {
            return;
        };
        let message = message.to_string();
        tokio::spawn(async move {
            let body = fluxer_neptunium::http::endpoints::channel::CreateMessageBody::builder()
                .content(message)
                .allowed_mentions(crate::mentions::suppressed())
                .build();
            let request = fluxer_neptunium::http::endpoints::channel::CreateMessage::builder()
                .channel_id(channel_id)
                .message(body)
                .build();
            match tokio::time::timeout(NOTE_TIMEOUT, ctx.get_http_client().execute(request)).await {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    let err = crate::error::execute::<()>(Err(err));
                    debug!(?err, %channel_id, "Failed to post a voice system note");
                }
                Err(_) => {
                    debug!(%channel_id, "Timed out posting a voice system note");
                }
            }
        });
    }

    /// The channel a note about this guild's playback belongs in: the channel
    /// the last command arrived in when one is known (the `!play` channel,
    /// where the now-playing card lives), otherwise the guild's system channel
    /// from the gateway cache. `None` when neither is known.
    fn note_channel(&self, ctx: &Context) -> Option<Id<ChannelMarker>> {
        let system_channel = ctx
            .cache
            .guilds
            .get(&self.guild_id)
            .and_then(|guild| guild.system_channel_id);
        note_channel_for(self.state.notify_channel, system_channel)
    }

    /// Keeps the published microphone track alive with silence while the bot is
    /// connected but has no active music. No audible tone is generated.
    fn play_idle_silence(&mut self) {
        // Nothing is playing any more: a prefetch of what used to be next has
        // nothing to hand over to (its task is aborted too).
        self.state.discard_prefetch();
        if let Some(active) = self.state.session.as_mut() {
            active.pump.abort();
            active.source.clear_buffer();
            active.pump = tokio::spawn(silence_pump(active.source.clone()));
        }
    }
}
