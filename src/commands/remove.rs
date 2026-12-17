use exn::ResultExt;
use fluxer_neptunium::{
    cache::CachedMessage,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};

use crate::{
    context::BotContext,
    error::{AppError, ErrorKind, Result, fluxer_error},
};

/// Handles the `!remove` command:
///
/// - `!remove wisdom <phrase>` — removes one of your wisdoms (or any, with
///   the ADMINISTRATOR permission).
/// - `!remove quote <name>` — removes a quote (owner of the quote or an
///   administrator).
pub async fn handle(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: &str,
) -> Result<()> {
    let (kind, rest) = match args.split_once(char::is_whitespace) {
        Some((kind, rest)) => (kind.trim().to_ascii_lowercase(), rest.trim()),
        None => (args.trim().to_ascii_lowercase(), ""),
    };

    match kind.as_str() {
        "wisdom" => handle_wisdom(ctx, fluxer, message, guild_id, rest).await,
        "quote" => handle_quote(ctx, fluxer, message, guild_id, rest).await,
        "" => {
            fluxer_error(
                message
                    .reply(
                        fluxer,
                        "Usage: `!remove wisdom <phrase>` or `!remove quote <name>`.",
                    )
                    .await,
            )?;
            Ok(())
        }
        _ => {
            fluxer_error(
                message
                    .reply(
                        fluxer,
                        "Unknown kind. Available kinds: `wisdom`, `quote`. Example: `!remove wisdom <phrase>`.",
                    )
                    .await,
            )?;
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
    if phrase.is_empty() {
        fluxer_error(
            message
                .reply(
                    fluxer,
                    "Usage: `!remove wisdom <phrase>` — the phrase must match exactly.",
                )
                .await,
        )?;
        return Ok(());
    }

    let author_id = u64::from(message.author.load().id) as i64;

    let owner = sqlx::query!(
        r#"SELECT user_id FROM wisdom WHERE guild_id = $1 AND phrase = $2 LIMIT 1"#,
        u64::from(guild_id) as i64,
        phrase
    )
    .fetch_optional(&ctx.db)
    .await
    .or_raise(|| {
        AppError::new(
            ErrorKind::Internal,
            "Database error while checking wisdom ownership",
        )
    })?;

    let Some(owner) = owner else {
        fluxer_error(message.reply(fluxer, "Wisdom not found.").await)?;
        return Ok(());
    };

    // Owners may remove their own wisdom; administrators may remove anyone's.
    if owner.user_id != author_id
        && !ctx
            .is_administrator(fluxer, guild_id, message.author.load().id)
            .await
    {
        fluxer_error(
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
        u64::from(guild_id) as i64,
        phrase
    )
    .execute(&ctx.db)
    .await
    .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while removing wisdom"))?;

    fluxer_error(message.reply(fluxer, "Wisdom removed.").await)?;
    Ok(())
}

async fn handle_quote(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    name: &str,
) -> Result<()> {
    if name.is_empty() {
        fluxer_error(
            message
                .reply(
                    fluxer,
                    "Usage: `!remove quote <name>` — the name must not contain spaces.",
                )
                .await,
        )?;
        return Ok(());
    }

    let author_id = u64::from(message.author.load().id) as i64;

    let owner = sqlx::query!(
        r#"SELECT user_id FROM "quote" WHERE guild_id = $1 AND name = $2 LIMIT 1"#,
        u64::from(guild_id) as i64,
        name
    )
    .fetch_optional(&ctx.db)
    .await
    .or_raise(|| {
        AppError::new(
            ErrorKind::Internal,
            "Database error while checking quote ownership",
        )
    })?;

    let Some(owner) = owner else {
        fluxer_error(message.reply(fluxer, "Quote not found.").await)?;
        return Ok(());
    };

    // Owners may remove their own quote; administrators may remove anyone's.
    if owner.user_id != author_id
        && !ctx
            .is_administrator(fluxer, guild_id, message.author.load().id)
            .await
    {
        fluxer_error(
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
        u64::from(guild_id) as i64,
        name
    )
    .execute(&ctx.db)
    .await
    .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while removing quote"))?;

    fluxer_error(message.reply(fluxer, "Quote removed.").await)?;
    Ok(())
}
