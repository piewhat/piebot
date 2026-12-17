use std::sync::Arc;

mod add;
mod image;
mod ping;
mod remove;
mod wisdom;

use fluxer_neptunium::{
    cached_payload::{
        CachedMessageCreate, CachedMessageReactionAdd, CachedMessageReactionRemove, CachedReady,
    },
    model::id::{
        Id,
        marker::{GuildMarker, UserMarker},
    },
    prelude::*,
};

use crate::{context::BotContext, error::Result, starboard};

/// The event handler: dispatches prefix commands and starboard reactions.
pub struct Handler {
    pub ctx: Arc<BotContext>,
    /// The command prefix (e.g. `!`).
    pub prefix: String,
    /// The bot's own user ID (for ignoring itself).
    pub user_id: Id<UserMarker>,
}

#[async_trait]
impl EventHandler for Handler {
    async fn on_ready(
        &self,
        _ctx: Context,
        event: Arc<CachedReady>,
    ) -> std::result::Result<(), EventError> {
        let user = event.user.load();
        tracing::info!(
            "Logged in as {} ({}). Prefix: `{}`.",
            user.global_name.as_deref().unwrap_or(&user.username),
            user.id,
            self.prefix
        );
        Ok(())
    }

    async fn on_message_create(
        &self,
        ctx: Context,
        event: Arc<CachedMessageCreate>,
    ) -> std::result::Result<(), EventError> {
        let message = event.message.load();
        let author = message.author.load();

        // Ignore bots (including ourselves) to avoid command loops.
        if author.bot || author.id == self.user_id {
            return Ok(());
        }

        // Only messages starting with the prefix are commands.
        let Some(input) = message.content.strip_prefix(&self.prefix) else {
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
        guild_id: Id<GuildMarker>,
        message: &fluxer_neptunium::cache::CachedMessage,
        input: &str,
    ) -> Result<()> {
        let (name, args) = match input.split_once(char::is_whitespace) {
            Some((name, args)) => (name.trim(), args.trim()),
            None => (input.trim(), ""),
        };

        match name {
            "ping" => ping::handle(fluxer, message).await,
            "image" => image::handle(fluxer, message, args).await,
            "wisdom" => wisdom::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await,
            "add" => add::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await,
            "remove" => remove::handle(self.ctx.as_ref(), fluxer, message, guild_id, args).await,
            "" => {
                let _ = message
                    .reply(
                        fluxer,
                        format!("Try `{}help` for a list of commands.", self.prefix),
                    )
                    .await;
                Ok(())
            }
            "help" => {
                let p = &self.prefix;
                let _ = message
                    .reply(
                        fluxer,
                        format!(
                            "**PieBot commands**\n\
                             `{p}ping` — Check bot responsiveness.\n\
                             `{p}image <query>` — Search for an image.\n\
                             `{p}wisdom [query]` — Show a random wisdom, or search for one.\n\
                             `{p}add wisdom <phrase>` — Add a piece of wisdom.\n\
                             `{p}add quote <name> <url>` — Add a quote playable from a URL.\n\
                             `{p}remove wisdom <phrase>` — Remove one of your wisdoms (or any, with administrator).\n\
                             `{p}remove quote <name>` — Remove a quote (owner or administrator only)."
                        ),
                    )
                    .await;
                Ok(())
            }
            _ => {
                let _ = message
                    .reply(
                        fluxer,
                        format!("Unknown command. Try `{}help`.", self.prefix),
                    )
                    .await;
                Ok(())
            }
        }
    }
}
