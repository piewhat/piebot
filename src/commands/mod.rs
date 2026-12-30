use std::sync::Arc;

mod add;
mod clear;
mod dm;
mod help;
mod image;
mod listing;
mod parse;
mod ping;
mod remove;
mod voice;
mod wisdom;

use fluxer_neptunium::{
    cached_payload::{
        CachedGuildCreate, CachedMessageCreate, CachedMessageReactionAdd,
        CachedMessageReactionRemove, CachedReady,
    },
    model::{gateway::payload::incoming::GuildDelete, id::Id},
    prelude::*,
};

use crate::{context::BotContext, error::Result, starboard};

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

        // Commands are guild-scoped (the database is keyed by guild).
        let Some(guild_id) = event.guild_id else {
            let _ = message
                .reply(&ctx, "This command can only be used in a server.")
                .await;
            return Ok(());
        };

        if let Err(err) = self.dispatch(&ctx, guild_id, &message, input).await {
            tracing::error!(%err, "Failed to handle command");
            let _ = message
                .reply(&ctx, "Something went wrong handling that command.")
                .await;
        }

        Ok(())
    }

    async fn on_message_reaction_add(
        &self,
        ctx: Context,
        event: Arc<CachedMessageReactionAdd>,
    ) -> std::result::Result<(), EventError> {
        if let Err(err) = starboard::handle_reaction_add(Arc::clone(&self.ctx), &ctx, &event).await
        {
            tracing::warn!(%err, "Starboard reaction-add handling failed");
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
            tracing::warn!(%err, "Starboard reaction-remove handling failed");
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
            parse::Command::Image(args) => image::handle(fluxer, message, args).await,
            parse::Command::Wisdom(args) => {
                wisdom::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Add(args) => {
                add::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
            parse::Command::Remove(args) => {
                remove::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await
            }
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
            parse::Command::Help(topic) => {
                help::handle(fluxer, message, &self.ctx.config.prefix, topic.as_deref()).await
            }
            parse::Command::Unknown(name) => {
                let msg = if name.is_empty() {
                    format!(
                        "Try `{}help` for a list of commands.",
                        self.ctx.config.prefix
                    )
                } else {
                    format!(
                        "Unknown command: `{name}`. Try `{}help`.",
                        self.ctx.config.prefix
                    )
                };
                crate::error::fluxer(message.reply(fluxer, msg).await)?;
                Ok(())
            }
        }
    }
}
