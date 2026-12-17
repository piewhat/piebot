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

/// The usage text shown when a quote URL could not be resolved.
const QUOTE_USAGE: &str = "Usage: `!add quote <name> <url>` — the name must not contain spaces. \
     Alternatively, reply to a message with an image/file attachment (or attach one to this \
     message) and run `!add quote <name>` — the attachment's URL is used.";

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
        AddArgs::QuoteNeedsUrl { name } => {
            // No explicit URL: try an attachment on this message or its
            // reply target before giving up. The explicit-URL case wins when
            // both are present (it parses as `Quote` directly, never reaching
            // here).
            match resolve_attachment_url(message) {
                Some(url) => handle_quote(ctx, fluxer, message, guild_id, &name, url).await,
                None => {
                    crate::error::fluxer(message.reply(fluxer, QUOTE_USAGE).await)?;
                    Ok(())
                }
            }
        }
        AddArgs::Incomplete { kind } => {
            let msg = match kind {
                Kind::Wisdom => {
                    "Usage: `!add wisdom <phrase>` — e.g. `!add wisdom be excellent to each other`."
                }
                Kind::Quote => QUOTE_USAGE,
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

/// Resolves a quote URL from message attachments: the command message's own
/// attachments first, then the message it replies to (from the gateway's
/// `referenced_message` payload when present — the bot does not fetch
/// uncached referenced messages over HTTP, to keep the command responsive
/// and avoid extra rate-limit exposure).
#[must_use]
pub fn resolve_attachment_url(message: &CachedMessage) -> Option<reqwest::Url> {
    // The command message's own attachments win over the reply target's.
    first_attachment_url(&message.attachments).or_else(|| {
        message
            .referenced_message
            .as_ref()
            .and_then(|referenced| first_attachment_url(&referenced.attachments))
    })
}

/// The URL of the first attachment that has a usable `http(s)` URL.
fn first_attachment_url(
    attachments: &[fluxer_neptunium::model::channel::message::attachment::MessageAttachment],
) -> Option<reqwest::Url> {
    attachments
        .iter()
        .find_map(|attachment| usable_url(attachment.url.as_deref()))
}

/// Parses an attachment URL string, accepting only `http(s)` URLs.
fn usable_url(url: Option<&str>) -> Option<reqwest::Url> {
    url.and_then(|url| reqwest::Url::parse(url).ok())
        .filter(|url| matches!(url.scheme(), "http" | "https"))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_text_mentions_both_forms() {
        assert!(QUOTE_USAGE.contains("!add quote <name> <url>"));
        assert!(QUOTE_USAGE.contains("attachment"));
    }

    #[test]
    fn usable_url_accepts_http_and_rejects_else() {
        assert!(usable_url(Some("https://example.com/a.png")).is_some());
        assert!(usable_url(Some("http://example.com/a.png")).is_some());
        assert!(usable_url(Some("ftp://example.com/a.png")).is_none());
        assert!(usable_url(Some("not a url")).is_none());
        assert!(usable_url(None).is_none());
    }
}
