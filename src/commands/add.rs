use fluxer_neptunium::{
    cache::CachedMessage,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};

use crate::{
    commands::parse::{AddArgs, Kind},
    context::BotContext,
    db::{InsertOutcome, quote as quote_db, wisdom as wisdom_db},
    error::Result,
    ids::DbId,
};

/// The usage text shown when a quote URL could not be resolved.
fn quote_usage(prefix: &str) -> String {
    format!(
        "Usage: `{prefix}add quote <name> <url>` — the name must not contain spaces; the sound \
         is downloaded into the bot's quotes directory. Alternatively, reply to a message with an \
         audio/file attachment (or attach one to this message) and run `{prefix}add quote <name>` \
         — the attachment is downloaded the same way."
    )
}

/// The reply for a duplicate add, naming what was already saved.
///
/// Wisdom is identified per guild (whoever added it), so the wisdom wording
/// avoids the second person; a quote duplicate names the clashing quote.
#[must_use]
fn duplicate_message(kind: Kind, name: &str) -> String {
    match kind {
        Kind::Wisdom => "That wisdom is already saved in this server.".to_string(),
        Kind::Quote => format!("A quote named `{name}` already exists in this server."),
    }
}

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
                    let usage = quote_usage(&ctx.config.prefix);
                    crate::error::fluxer(message.reply(fluxer, usage).await)?;
                    Ok(())
                }
            }
        }
        AddArgs::Incomplete { kind } => {
            let msg = match kind {
                Kind::Wisdom => format!(
                    "Usage: `{prefix}add wisdom <phrase>` — e.g. `{prefix}add wisdom be excellent \
                     to each other`.",
                    prefix = ctx.config.prefix
                ),
                Kind::Quote => quote_usage(&ctx.config.prefix),
            };
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            Ok(())
        }
        AddArgs::Unknown { kind } => {
            let msg = if kind.is_empty() {
                format!(
                    "Usage: `{p}add wisdom <phrase>` or `{p}add quote <name> <url>`.",
                    p = ctx.config.prefix
                )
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
    // A wisdom is identified by (guild_id, phrase): a duplicate is the same
    // phrase already stored in this guild, whoever added it.
    let outcome = wisdom_db::add_wisdom(
        &ctx.services.db,
        DbId::new(guild_id).as_i64(),
        DbId::new(message.author.load().id).as_i64(),
        phrase,
    )
    .await?;

    let reply = match outcome {
        InsertOutcome::Inserted => "Wisdom added.".to_string(),
        InsertOutcome::AlreadyExists => duplicate_message(Kind::Wisdom, phrase),
    };
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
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
    // The clip is downloaded into the bot's quotes directory first: the row
    // stores the local filename, never the URL, so `!quote` plays a local file.
    let quotes = crate::voice::quote::QuotesDir::from_env();
    let stored_filename =
        match crate::voice::quote::download_clip(url.as_str(), quotes.path(), name).await {
            Ok(filename) => filename,
            Err(err) => {
                crate::error::fluxer(message.reply(fluxer, err.to_string()).await)?;
                return Ok(());
            }
        };

    // A quote is identified by (guild_id, name), compared case-sensitively:
    // a duplicate is the same name already stored in this guild.
    let outcome = quote_db::add_quote(
        &ctx.services.db,
        DbId::new(guild_id).as_i64(),
        DbId::new(message.author.load().id).as_i64(),
        name,
        &stored_filename,
    )
    .await?;

    let reply = match outcome {
        InsertOutcome::Inserted => "Quote added.".to_string(),
        InsertOutcome::AlreadyExists => duplicate_message(Kind::Quote, name),
    };
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_text_uses_the_configured_prefix() {
        let usage = quote_usage("?");
        assert!(usage.contains("?add quote <name> <url>"));
        assert!(usage.contains("?add quote <name>"));
        assert!(!usage.contains("!add"));
        assert!(usage.contains("attachment"));
    }

    #[test]
    fn duplicate_replies_name_what_clashed() {
        let wisdom = duplicate_message(Kind::Wisdom, "be excellent");
        assert!(wisdom.contains("already"));
        assert!(wisdom.contains("wisdom"));
        // Wisdom duplicates are guild-scoped, so the reply must not claim the
        // caller was the one who saved it.
        assert!(!wisdom.contains("You already"));

        let quote = duplicate_message(Kind::Quote, "pie");
        assert!(quote.contains("`pie`"));
        assert!(quote.contains("already exists"));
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
