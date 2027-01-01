use std::sync::Arc;

mod add;
mod browse;
mod clear;
mod dm;
mod help;
mod image;
mod image_results;
mod listing;
pub(crate) mod paging;
mod parse;
mod ping;
mod playlist;
mod remove;
mod voice;
mod wisdom;

use fluxer_neptunium::{
    cached_payload::{
        CachedGuildCreate, CachedMessageCreate, CachedMessageReactionAdd,
        CachedMessageReactionRemove, CachedReady,
    },
    model::{
        gateway::payload::incoming::{GuildDelete, MessageDelete},
        id::Id,
    },
    prelude::*,
};

use crate::{context::BotContext, error::Result, starboard};

pub use browse::PagedListingState;
pub use image_results::ImageResultsState;

/// The event handler: dispatches prefix commands and starboard reactions.
pub struct Handler {
    pub ctx: Arc<BotContext>,
}

#[async_trait]
impl EventHandler for Handler {
    async fn on_ready(
        &self,
        ctx: Context,
        event: Arc<CachedReady>,
    ) -> std::result::Result<(), EventError> {
        let user = event.user.load();
        tracing::info!(
            "Logged in as {} ({}). Prefix: `{}`.",
            user.global_name.as_deref().unwrap_or(&user.username),
            user.id,
            self.ctx.config.prefix
        );
        // The voice supervisor needs a gateway context to send op 4; capture
        // it at the earliest opportunity (the first capture wins).
        self.ctx.services.voice.capture_context(ctx);
        Ok(())
    }

    async fn on_voice_server_update(
        &self,
        ctx: Context,
        event: Arc<fluxer_neptunium::model::gateway::payload::incoming::VoiceServerUpdate>,
    ) -> std::result::Result<(), EventError> {
        // Capture too, in case a grant arrives before READY finished wiring
        // (the supervisor keeps the first context it sees).
        self.ctx.services.voice.capture_context(ctx);
        self.ctx.services.voice.voice_server_update(event);
        Ok(())
    }

    async fn on_voice_state_update(
        &self,
        _ctx: Context,
        event: Arc<fluxer_neptunium::model::gateway::payload::incoming::VoiceStateUpdateIncoming>,
    ) -> std::result::Result<(), EventError> {
        // Track who is in which voice channel, so `!join` with no target can
        // resolve the caller's current channel without a REST round-trip.
        self.ctx.services.voice_states.voice_state_update(&event);
        // The bot's own voice state: a moderator can move it between channels
        // (or remove it from voice) without any command, so the guild actor
        // follows the move instead of staying bound to the room it was moved
        // out of.
        if event.user_id == self.ctx.config.user_id {
            tracing::debug!(
                user_id = %event.user_id,
                channel_id = ?event.channel_id,
                connection_id = %event.connection_id,
                guild_id = ?event.guild_id,
                "Bot voice-state update"
            );
            if let Some(guild_id) = event.guild_id {
                self.ctx.services.voice.bot_voice_state(
                    guild_id,
                    event.channel_id,
                    event.connection_id.to_string(),
                );
            }
        }
        Ok(())
    }

    async fn on_guild_create(
        &self,
        _ctx: Context,
        event: Arc<CachedGuildCreate>,
    ) -> std::result::Result<(), EventError> {
        // Seed the guild's voice occupancy from the snapshot so `!join`
        // resolves users who were already in voice before the bot connected.
        self.ctx
            .services
            .voice_states
            .guild_snapshot(event.id, &event.voice_states);
        Ok(())
    }

    async fn on_guild_delete(
        &self,
        _ctx: Context,
        event: Arc<GuildDelete>,
    ) -> std::result::Result<(), EventError> {
        // Drop the guild's tracked voice states so a re-added guild starts
        // fresh instead of resolving to dead channels.
        self.ctx.services.voice_states.clear_guild(event.id);
        Ok(())
    }

    async fn on_message_create(
        &self,
        ctx: Context,
        event: Arc<CachedMessageCreate>,
    ) -> std::result::Result<(), EventError> {
        let message = event.message.load();
        let author = message.author.load();

        // Keep the voice supervisor's context fresh on every message (the
        // first capture wins, so this is a cheap no-op after READY).
        self.ctx.services.voice.capture_context(ctx.clone());

        // Ignore bots (including ourselves) to avoid command loops.
        if author.bot || author.id == self.ctx.config.user_id {
            return Ok(());
        }

        // Only messages starting with the prefix are commands.
        let Some(input) = message.content.strip_prefix(&self.ctx.config.prefix) else {
            return Ok(());
        };

        // Commands are guild-scoped (the database is keyed by guild), except
        // for the handful that do not need a guild: `!help`, `!ping` and
        // `!remove` (whose guild comes from the last listing DM).
        // Refuse only the remaining guild-scoped ones in DMs.
        let result = match event.guild_id {
            Some(guild_id) => self.dispatch(&ctx, guild_id, &message, input).await,
            None => self.dispatch_dm(&ctx, &message, input).await,
        };
        if let Err(err) = result {
            tracing::error!(?err, "Failed to handle command");
            let _ = message
                .reply(&ctx, "Something went wrong handling that command.")
                .await;
        }

        Ok(())
    }

    async fn on_message_delete(
        &self,
        ctx: Context,
        event: Arc<MessageDelete>,
    ) -> std::result::Result<(), EventError> {
        if let Err(err) =
            starboard::handle_message_delete(Arc::clone(&self.ctx), &ctx, &event).await
        {
            tracing::warn!(?err, "Starboard message-delete handling failed");
        }
        // Drop a deleted `!image` post's result list so its arrows cannot flip
        // a message that no longer exists.
        self.ctx.image_results.remove(event.id);
        // Same for a deleted `!quotes` / `!wisdoms` listing message.
        self.ctx.paged_listings.remove(event.id);
        Ok(())
    }

    async fn on_message_reaction_add(
        &self,
        ctx: Context,
        event: Arc<CachedMessageReactionAdd>,
    ) -> std::result::Result<(), EventError> {
        if let Err(err) = starboard::handle_reaction_add(Arc::clone(&self.ctx), &ctx, &event).await
        {
            tracing::warn!(?err, "Starboard reaction-add handling failed");
        }
        // Voice reaction controls: the now-playing message's reactions drive
        // pause/skip/prev/restart/stop. The handler only routes the reaction to
        // the guild actor (which owns the voice state); the actor decides
        // whether this message is its now-playing message.
        if let Err(err) = voice::handle_reaction_add(self.ctx.as_ref(), &ctx, &event).await {
            tracing::warn!(?err, "Voice reaction-add handling failed");
        }
        // Image browse arrows: an arrow tap on a tracked `!image` message edits
        // it to the previous/next result. The handler checks the message is a
        // tracked image post and the emoji is one of the arrows; anything else
        // is ignored.
        if let Err(err) = image_results::handle_reaction_add(self.ctx.as_ref(), &ctx, &event).await
        {
            tracing::warn!(?err, "Image reaction-add handling failed");
        }
        // Listing arrows: an arrow tap on a tracked `!quotes` / `!wisdoms`
        // message edits it to the previous/next page of the same snapshot.
        if let Err(err) = browse::handle_reaction_add(self.ctx.as_ref(), &ctx, &event).await {
            tracing::warn!(?err, "Listing reaction-add handling failed");
        }
        Ok(())
    }

    async fn on_message_reaction_remove(
        &self,
        ctx: Context,
        event: Arc<CachedMessageReactionRemove>,
    ) -> std::result::Result<(), EventError> {
        if let Err(err) =
            starboard::handle_reaction_remove(Arc::clone(&self.ctx), &ctx, &event).await
        {
            tracing::warn!(?err, "Starboard reaction-remove handling failed");
        }
        // Voice reaction controls: removing the last 💥 easter-egg reaction from
        // the now-playing message ends the volume blast and restores the guild's
        // `!volume` setting. The handler only routes to the guild actor, which
        // checks the message and the voice-presence rule.
        if let Err(err) = voice::handle_reaction_remove(self.ctx.as_ref(), &ctx, &event).await {
            tracing::warn!(?err, "Voice reaction-remove handling failed");
        }
        Ok(())
    }
}

impl Handler {
    /// Parses `<command> [args...]` from a message with the prefix already
    /// stripped, and runs the matching command.
    async fn dispatch(
        &self,
        fluxer: &Context,
        guild_id: Id<fluxer_neptunium::model::id::marker::GuildMarker>,
        message: &fluxer_neptunium::cache::CachedMessage,
        input: &str,
    ) -> Result<()> {
        let command = parse::parse(input);

        match command {
            parse::Command::Ping => ping::handle(fluxer, message).await,
            parse::Command::Image(args) => {
                image::handle(self.ctx.as_ref(), fluxer, message, args).await
            }
            parse::Command::Wisdom(args) => {
                wisdom::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Add(args) => {
                add::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Remove(args) => {
                remove::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Wisdoms(args) => {
                browse::handle_wisdoms(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Quotes(args) => {
                browse::handle_quotes(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Quote(args) => match args {
                parse::QuoteArgs::Random => {
                    voice::handle_quote(self.ctx.as_ref(), fluxer, message, guild_id, None).await
                }
                parse::QuoteArgs::Play { name } => {
                    voice::handle_quote(self.ctx.as_ref(), fluxer, message, guild_id, Some(name))
                        .await
                }
                parse::QuoteArgs::Get { name } => {
                    browse::handle_quote_get(self.ctx.as_ref(), fluxer, message, guild_id, &name)
                        .await
                }
            },
            parse::Command::Clear(args) => {
                clear::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Join(args) => {
                voice::handle_join(self.ctx.as_ref(), fluxer, message, guild_id, args.target).await
            }
            parse::Command::Leave => {
                voice::handle_leave(self.ctx.as_ref(), fluxer, message, guild_id).await
            }
            parse::Command::Play(args) => {
                voice::handle_play(self.ctx.as_ref(), fluxer, message, guild_id, args.query).await
            }
            parse::Command::Skip => {
                voice::handle_skip(self.ctx.as_ref(), fluxer, message, guild_id).await
            }
            parse::Command::Stop => {
                voice::handle_stop(self.ctx.as_ref(), fluxer, message, guild_id).await
            }
            parse::Command::Queue => {
                voice::handle_queue(self.ctx.as_ref(), fluxer, message, guild_id).await
            }
            parse::Command::Pause => {
                voice::handle_pause(self.ctx.as_ref(), fluxer, message, guild_id).await
            }
            parse::Command::Resume => {
                voice::handle_resume(self.ctx.as_ref(), fluxer, message, guild_id).await
            }
            parse::Command::Restart => {
                voice::handle_restart(self.ctx.as_ref(), fluxer, message, guild_id).await
            }
            parse::Command::Prev => {
                voice::handle_prev(self.ctx.as_ref(), fluxer, message, guild_id).await
            }
            parse::Command::Player => {
                voice::handle_player(self.ctx.as_ref(), fluxer, message, guild_id).await
            }
            parse::Command::Volume(args) => {
                voice::handle_volume(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Playlist(args) => {
                playlist::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Help(topic) => {
                help::handle(fluxer, message, &self.ctx.config.prefix, topic.as_deref()).await
            }
            parse::Command::Unknown(name) => self.reply_unknown(fluxer, message, &name).await,
        }
    }

    /// Runs the subset of commands that work outside a guild (DMs): `!help`,
    /// `!ping` and `!remove` (whose server is resolved from the most recent
    /// listing DM). Everything else is refused with a "server only" reply; an
    /// unknown command still gets the unknown-command note (it is not
    /// guild-scoped, it simply does not exist).
    async fn dispatch_dm(
        &self,
        fluxer: &Context,
        message: &fluxer_neptunium::cache::CachedMessage,
        input: &str,
    ) -> Result<()> {
        let command = parse::parse(input);
        match dm_outcome(&command) {
            DmOutcome::Handle => match command {
                parse::Command::Ping => ping::handle(fluxer, message).await,
                parse::Command::Help(topic) => {
                    help::handle(fluxer, message, &self.ctx.config.prefix, topic.as_deref()).await
                }
                parse::Command::Remove(args) => {
                    remove::handle_dm(self.ctx.as_ref(), fluxer, message, args).await
                }
                // `dm_outcome` only returns `Handle` for the arms above.
                _ => Ok(()),
            },
            DmOutcome::Unknown => match command {
                parse::Command::Unknown(name) => self.reply_unknown(fluxer, message, &name).await,
                // `dm_outcome` only returns `Unknown` for `Unknown`.
                _ => Ok(()),
            },
            DmOutcome::Refuse => {
                crate::error::fluxer(
                    message
                        .reply(fluxer, "This command can only be used in a server.")
                        .await,
                )?;
                Ok(())
            }
        }
    }

    /// Replies to an unrecognized command with the `!help` pointer.
    async fn reply_unknown(
        &self,
        fluxer: &Context,
        message: &fluxer_neptunium::cache::CachedMessage,
        name: &str,
    ) -> Result<()> {
        let prefix = &self.ctx.config.prefix;
        let msg = if name.is_empty() {
            format!("Try `{prefix}help` for a list of commands.")
        } else {
            format!("Unknown command: `{name}`. Try `{prefix}help`.")
        };
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        Ok(())
    }
}

/// What to do with a command that arrives in a DM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DmOutcome {
    /// Run it: the command does not need a guild (`!help`, `!ping`) or can
    /// resolve one (`!remove`, from the last listing DM).
    Handle,
    /// Answer with the unknown-command note (`!foobar`).
    Unknown,
    /// Refuse: the command is guild-scoped.
    Refuse,
}

/// Classifies a command received in a DM. `!help`, `!ping` and `!remove` are
/// allowed there; every other real command is refused with a "server only"
/// reply. An unknown command is not guild-scoped — it just does not exist — so
/// it gets the unknown-command note instead of a misleading "server only"
/// refusal.
fn dm_outcome(command: &parse::Command) -> DmOutcome {
    match command {
        parse::Command::Help(_) | parse::Command::Ping | parse::Command::Remove(_) => {
            DmOutcome::Handle
        }
        parse::Command::Unknown(_) => DmOutcome::Unknown,
        _ => DmOutcome::Refuse,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dm_allows_only_help_ping_and_remove() {
        assert_eq!(dm_outcome(&parse::parse("help")), DmOutcome::Handle);
        assert_eq!(dm_outcome(&parse::parse("h")), DmOutcome::Handle);
        assert_eq!(dm_outcome(&parse::parse("help clear")), DmOutcome::Handle);
        assert_eq!(dm_outcome(&parse::parse("ping")), DmOutcome::Handle);
        // `!remove` works in DMs: the server comes from the last listing DM.
        assert_eq!(
            dm_outcome(&parse::parse("remove wisdom 3")),
            DmOutcome::Handle
        );
        assert_eq!(
            dm_outcome(&parse::parse("remove quote pie")),
            DmOutcome::Handle
        );
        assert_eq!(
            dm_outcome(&parse::parse("remove wisdom")),
            DmOutcome::Handle
        );

        // Guild-scoped commands are refused in DMs.
        for input in [
            "wisdom",
            "wisdoms",
            "quotes",
            "quote pie",
            "clear 5",
            "play",
            "image cat",
            "add wisdom x",
            "join",
            "skip",
            "queue",
            "player",
            "playlist save x",
            "pl list",
        ] {
            assert_eq!(
                dm_outcome(&parse::parse(input)),
                DmOutcome::Refuse,
                "{input} should be refused in DMs"
            );
        }

        // Unknown commands get the unknown-command note, not "server only".
        assert_eq!(dm_outcome(&parse::parse("foobar")), DmOutcome::Unknown);
        assert_eq!(dm_outcome(&parse::parse("")), DmOutcome::Unknown);
    }
}
