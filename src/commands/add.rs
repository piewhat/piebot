use exn::ResultExt;
use fluxer_neptunium::{
    cache::CachedMessage,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};
use sqlx::types::time::{OffsetDateTime, PrimitiveDateTime};

use crate::{
    context::BotContext,
    error::{AppError, ErrorKind, Result, fluxer_error},
};

/// Handles the `!add` command:
///
/// - `!add wisdom <phrase>` — adds a piece of wisdom.
/// - `!add quote <name> <url>` — adds a quote playable from a URL.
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
                        "Usage: `!add wisdom <phrase>` or `!add quote <name> <url>`.",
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
                        "Unknown kind. Available kinds: `wisdom`, `quote`. Example: `!add wisdom <phrase>`.",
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
                    "Usage: `!add wisdom <phrase>` — e.g. `!add wisdom be excellent to each other`.",
                )
                .await,
        )?;
        return Ok(());
    }

    let now = OffsetDateTime::now_utc();
    let time = PrimitiveDateTime::new(now.date(), now.time());

    sqlx::query!(
        r#"INSERT INTO wisdom (guild_id, user_id, phrase, "time") VALUES ($1, $2, $3, $4) RETURNING phrase"#,
        u64::from(guild_id) as i64,
        u64::from(message.author.load().id) as i64,
        phrase,
        time
    )
    .fetch_one(&ctx.db)
    .await
    .or_raise(|| {
        // The primary key is (guild_id, user_id, phrase) — a duplicate means
        // the phrase was already added.
        // TODO: distinguish duplicate-key from other errors if needed.
        AppError::new(
            ErrorKind::Internal,
            "Database error while adding wisdom",
        )
    })?;

    fluxer_error(message.reply(fluxer, "Wisdom added.").await)?;
    Ok(())
}

async fn handle_quote(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    rest: &str,
) -> Result<()> {
    let Some((name, url)) = rest.split_once(char::is_whitespace) else {
        fluxer_error(
            message
                .reply(
                    fluxer,
                    "Usage: `!add quote <name> <url>` — the name must not contain spaces.",
                )
                .await,
        )?;
        return Ok(());
    };

    let name = name.trim();
    let url = url.trim();

    if name.is_empty() || url.is_empty() {
        fluxer_error(
            message
                .reply(
                    fluxer,
                    "Usage: `!add quote <name> <url>` — the name must not contain spaces.",
                )
                .await,
        )?;
        return Ok(());
    }

    let now = OffsetDateTime::now_utc();
    let time = PrimitiveDateTime::new(now.date(), now.time());

    sqlx::query!(
        r#"INSERT INTO "quote" (guild_id, name, url, user_id, "time") VALUES ($1, $2, $3, $4, $5) RETURNING name"#,
        u64::from(guild_id) as i64,
        name,
        url,
        u64::from(message.author.load().id) as i64,
        time
    )
    .fetch_one(&ctx.db)
    .await
    .or_raise(|| {
        // The primary key is (name, guild_id).
        // TODO: distinguish duplicate-key from other errors if needed.
        AppError::new(
            ErrorKind::Internal,
            "Database error while adding quote",
        )
    })?;

    fluxer_error(message.reply(fluxer, "Quote added.").await)?;
    Ok(())
}
