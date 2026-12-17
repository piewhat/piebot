use exn::ResultExt;
use fluxer_neptunium::{
    cache::CachedMessage,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};

use crate::{
    commands::parse::{Kind, RemoveArgs},
    context::BotContext,
    error::Result,
    ids::DbId,
};

/// Handles the `!remove` command with typed arguments.
pub async fn handle(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: RemoveArgs,
) -> Result<()> {
    match args {
        RemoveArgs::Wisdom { phrase } => {
            handle_wisdom(ctx, fluxer, message, guild_id, &phrase).await
        }
        RemoveArgs::Quote { name } => handle_quote(ctx, fluxer, message, guild_id, &name).await,
        RemoveArgs::Incomplete { kind } => {
            let msg = match kind {
                Kind::Wisdom => "Usage: `!remove wisdom <phrase>` — the phrase must match exactly.",
                Kind::Quote => "Usage: `!remove quote <name>` — the name must not contain spaces.",
            };
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            Ok(())
        }
        RemoveArgs::Unknown { kind } => {
            let msg = if kind.is_empty() {
                "Usage: `!remove wisdom <phrase>` or `!remove quote <name>`.".to_string()
            } else {
                format!("Unknown kind: `{kind}`. Available kinds: `wisdom`, `quote`.")
            };
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            Ok(())
        }
    }
}

async fn handle_wisdom(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    phrase: &str,
) -> Result<()> {
    let author_id = DbId::new(message.author.load().id).as_i64();

    let owner = sqlx::query!(
        r#"SELECT user_id FROM wisdom WHERE guild_id = $1 AND phrase = $2 LIMIT 1"#,
        DbId::new(guild_id).as_i64(),
        phrase
    )
    .fetch_optional(&ctx.services.db)
    .await
    .or_raise(|| {
        crate::error::AppError::internal("Database error while checking wisdom ownership")
    })?;

    let Some(owner) = owner else {
        crate::error::fluxer(message.reply(fluxer, "Wisdom not found.").await)?;
        return Ok(());
    };

    // Owners may remove their own wisdom; administrators may remove anyone's.
    if owner.user_id != author_id
        && !ctx
            .is_administrator(fluxer, guild_id, message.author.load().id)
            .await
    {
        crate::error::fluxer(
            message
                .reply(
                    fluxer,
                    "You do not have permission to remove this wisdom. You must be the owner or an administrator.",
                )
                .await,
        )?;
        return Ok(());
    }

    sqlx::query!(
        r#"DELETE FROM wisdom WHERE guild_id = $1 AND phrase = $2"#,
        DbId::new(guild_id).as_i64(),
        phrase
    )
    .execute(&ctx.services.db)
    .await
    .or_raise(|| crate::error::AppError::internal("Database error while removing wisdom"))?;

    crate::error::fluxer(message.reply(fluxer, "Wisdom removed.").await)?;
    Ok(())
}

async fn handle_quote(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    name: &str,
) -> Result<()> {
    let author_id = DbId::new(message.author.load().id).as_i64();

    let owner = sqlx::query!(
        r#"SELECT user_id FROM "quote" WHERE guild_id = $1 AND name = $2 LIMIT 1"#,
        DbId::new(guild_id).as_i64(),
        name
    )
    .fetch_optional(&ctx.services.db)
    .await
    .or_raise(|| {
        crate::error::AppError::internal("Database error while checking quote ownership")
    })?;

    let Some(owner) = owner else {
        crate::error::fluxer(message.reply(fluxer, "Quote not found.").await)?;
        return Ok(());
    };

    // Owners may remove their own quote; administrators may remove anyone's.
    if owner.user_id != author_id
        && !ctx
            .is_administrator(fluxer, guild_id, message.author.load().id)
            .await
    {
        crate::error::fluxer(
            message
                .reply(
                    fluxer,
                    "You do not have permission to remove this quote. You must be the owner or an administrator.",
                )
                .await,
        )?;
        return Ok(());
    }

    sqlx::query!(
        r#"DELETE FROM "quote" WHERE guild_id = $1 AND name = $2"#,
        DbId::new(guild_id).as_i64(),
        name
    )
    .execute(&ctx.services.db)
    .await
    .or_raise(|| crate::error::AppError::internal("Database error while removing quote"))?;

    crate::error::fluxer(message.reply(fluxer, "Quote removed.").await)?;
    Ok(())
}
