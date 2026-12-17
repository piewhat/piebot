use exn::ResultExt;
use fluxer_neptunium::{
    cache::CachedMessage,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};
use sqlx::types::time::{OffsetDateTime, PrimitiveDateTime};

use crate::{
    commands::parse::{AddArgs, Kind},
    context::BotContext,
    error::Result,
    ids::DbId,
};

/// Handles the `!add` command with typed arguments.
pub async fn handle(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: AddArgs,
) -> Result<()> {
    match args {
        AddArgs::Wisdom { phrase } => handle_wisdom(ctx, fluxer, message, guild_id, &phrase).await,
        AddArgs::Quote { name, url } => {
            handle_quote(ctx, fluxer, message, guild_id, &name, url).await
        }
        AddArgs::Incomplete { kind } => {
            let msg = match kind {
                Kind::Wisdom => {
                    "Usage: `!add wisdom <phrase>` — e.g. `!add wisdom be excellent to each other`."
                }
                Kind::Quote => {
                    "Usage: `!add quote <name> <url>` — the name must not contain spaces."
                }
            };
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            Ok(())
        }
        AddArgs::Unknown { kind } => {
            let msg = if kind.is_empty() {
                "Usage: `!add wisdom <phrase>` or `!add quote <name> <url>`.".to_string()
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
    let now = OffsetDateTime::now_utc();
    let time = PrimitiveDateTime::new(now.date(), now.time());

    sqlx::query!(
        r#"INSERT INTO wisdom (guild_id, user_id, phrase, "time") VALUES ($1, $2, $3, $4) RETURNING phrase"#,
        DbId::new(guild_id).as_i64(),
        DbId::new(message.author.load().id).as_i64(),
        phrase,
        time
    )
    .fetch_one(&ctx.services.db)
    .await
    .or_raise(|| {
        // The primary key is (guild_id, user_id, phrase) — a duplicate means
        // the phrase was already added.
        // TODO: distinguish duplicate-key from other errors if needed.
        crate::error::AppError::internal("Database error while adding wisdom")
    })?;

    crate::error::fluxer(message.reply(fluxer, "Wisdom added.").await)?;
    Ok(())
}

async fn handle_quote(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    name: &str,
    url: reqwest::Url,
) -> Result<()> {
    let now = OffsetDateTime::now_utc();
    let time = PrimitiveDateTime::new(now.date(), now.time());

    sqlx::query!(
        r#"INSERT INTO "quote" (guild_id, name, url, user_id, "time") VALUES ($1, $2, $3, $4, $5) RETURNING name"#,
        DbId::new(guild_id).as_i64(),
        name,
        url.as_str(),
        DbId::new(message.author.load().id).as_i64(),
        time
    )
    .fetch_one(&ctx.services.db)
    .await
    .or_raise(|| {
        // The primary key is (name, guild_id).
        // TODO: distinguish duplicate-key from other errors if needed.
        crate::error::AppError::internal("Database error while adding quote")
    })?;

    crate::error::fluxer(message.reply(fluxer, "Quote added.").await)?;
    Ok(())
}
