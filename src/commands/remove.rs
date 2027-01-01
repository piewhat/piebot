use fluxer_neptunium::{
    cache::CachedMessage,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};

use crate::{
    commands::{
        listing,
        parse::{Kind, RemoveArgs},
    },
    context::BotContext,
    db::{quote as quote_db, wisdom as wisdom_db},
    error::Result,
    ids::DbId,
};

/// The success reply for a removal: `Removed wisdom #3: <phrase>` when the
/// entry came from the numbered list, `Removed wisdom: <phrase>` when it was
/// named directly.
#[must_use]
fn removal_message(kind: Kind, number: Option<u32>, entry: &str) -> String {
    match number {
        Some(number) => format!("Removed {} #{number}: {entry}", kind.name()),
        None => format!("Removed {}: {entry}", kind.name()),
    }
}

/// Handles `!remove` typed in a DM.
///
/// Wisdom and quotes are guild-scoped (their primary key includes the guild),
/// so a DM has no server of its own. The bot DMs the numbered list from a
/// guild command and remembers that guild for the user (see
/// [`crate::context::RemoveDmContexts`]); the DM answer resolves the server
/// from that memory and otherwise runs exactly the guild command.
pub async fn handle_dm(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    args: RemoveArgs,
) -> Result<()> {
    let author_id = message.author.load().id;

    // An unknown kind is a usage problem, not a server-resolution one: answer
    // it the same way in a DM as in a guild.
    if let RemoveArgs::Unknown { kind } = args {
        return unknown_kind_reply(ctx, fluxer, message, kind).await;
    }

    let Some(guild_id) = ctx.remove_contexts.lookup(author_id) else {
        let msg = no_context_message(&ctx.config.prefix);
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    };

    // A listing asked for in the DM has no reason to be DM'd again: the caller
    // is already in the private channel, so answer right there.
    if let RemoveArgs::List { kind } = args {
        let entries = fetch_own_entries(ctx, guild_id, author_id, kind).await?;
        if entries.is_empty() {
            let msg = listing::empty_listing_message(kind.name());
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            return Ok(());
        }
        for chunk in listing::chunk_listings(&ctx.config.prefix, kind.name(), &entries) {
            crate::error::fluxer(message.reply(fluxer, chunk).await)?;
        }
        return Ok(());
    }

    handle(ctx, fluxer, message, guild_id, args).await
}

/// The reply to a DM `!remove` from a user the bot has no listing DM for: the
/// bot cannot know which server to remove from, so it asks for a guild-side
/// `!remove` first.
#[must_use]
fn no_context_message(prefix: &str) -> String {
    format!(
        "I don't know which server that is for. Run `{prefix}remove` in the server first so \
         I know which server to remove from."
    )
}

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
            handle_wisdom(ctx, fluxer, message, guild_id, &phrase, None).await
        }
        RemoveArgs::Quote { name } => {
            handle_quote(ctx, fluxer, message, guild_id, &name, None).await
        }
        RemoveArgs::List { kind } => handle_list(ctx, fluxer, message, guild_id, kind).await,
        RemoveArgs::WisdomByNumber { number } => {
            handle_remove_by_number(ctx, fluxer, message, guild_id, Kind::Wisdom, number).await
        }
        RemoveArgs::QuoteByNumber { number } => {
            handle_remove_by_number(ctx, fluxer, message, guild_id, Kind::Quote, number).await
        }
        RemoveArgs::Unknown { kind } => unknown_kind_reply(ctx, fluxer, message, kind).await,
    }
}

/// The reply to `!remove` with a missing or unrecognized kind. Shared by the
/// guild and DM paths so both answer identically.
async fn unknown_kind_reply(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    kind: String,
) -> Result<()> {
    let msg = if kind.is_empty() {
        format!(
            "Usage: `{p}remove wisdom <phrase>` or `{p}remove quote <name>`. \
             Run `{p}remove wisdom` / `{p}remove quote` with no name for a numbered list.",
            p = ctx.config.prefix
        )
    } else {
        format!("Unknown kind: `{kind}`. Available kinds: `wisdom`, `quote`.")
    };
    crate::error::fluxer(message.reply(fluxer, msg).await)?;
    Ok(())
}

/// `!remove wisdom` / `!remove quote` with no name: DM the caller a numbered
/// list of their own entries for this server (falling back to a guild reply
/// when DMs are not possible).
async fn handle_list(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    kind: Kind,
) -> Result<()> {
    let entries = fetch_own_entries(ctx, guild_id, message.author.load().id, kind).await?;
    if entries.is_empty() {
        let msg = listing::empty_listing_message(kind.name());
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    }

    let messages = listing::chunk_listings(&ctx.config.prefix, kind.name(), &entries);
    let author_id = message.author.load().id;
    match crate::commands::dm::send_listing(fluxer, author_id, &messages).await {
        Some(_) => {
            // Remember which server this listing is about so the caller's
            // answer (`!remove wisdom 3`) works in the DM too.
            ctx.remove_contexts.remember(author_id, guild_id);
            // Delivered privately; confirm in the guild without leaking the list.
            let msg = format!(
                "Sent your numbered {} list by DM. Remove one with `{p}remove {} <number>` \
                 (here or in the DM).",
                kind.name(),
                kind.name(),
                p = ctx.config.prefix
            );
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
        }
        None => {
            // DMs are not possible: answer in the guild. The list only
            // contains the caller's own entries, which they may already see
            // via `!wisdom`, so this does not leak anyone else's data.
            for chunk in &messages {
                if let Err(err) = crate::error::fluxer(message.reply(fluxer, chunk.clone()).await) {
                    tracing::warn!(?err, "Failed to send listing chunk in guild");
                    break;
                }
            }
        }
    }
    Ok(())
}

/// `!remove <kind> <number>`: refetches the caller's ordered list and removes
/// the Nth entry. Numbers map to the current ordering (see the `listing`
/// module docs); an out-of-range number asks the caller to list again.
async fn handle_remove_by_number(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    kind: Kind,
    number: u32,
) -> Result<()> {
    let entries = fetch_own_entries(ctx, guild_id, message.author.load().id, kind).await?;
    // `number` is a 1-based listing number (the parser only yields 1..=999);
    // convert it to the 0-based index into the fetched ordering.
    let Some(entry) = listing::number_to_index(number).and_then(|index| entries.get(index)) else {
        let msg =
            listing::stale_number_message(&ctx.config.prefix, kind.name(), number, entries.len());
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    };

    // Echo the entry name back so the caller can see what is being removed
    // (and correct a wrong number before it is too late — the delete below
    // only happens for the entry that actually matched).
    match kind {
        Kind::Wisdom => handle_wisdom(ctx, fluxer, message, guild_id, entry, Some(number)).await,
        Kind::Quote => handle_quote(ctx, fluxer, message, guild_id, entry, Some(number)).await,
    }
}

/// Fetches the caller's own entries for `kind` in this guild, in the
/// deterministic order that list numbering is defined over.
async fn fetch_own_entries(
    ctx: &BotContext,
    guild_id: Id<GuildMarker>,
    user_id: Id<fluxer_neptunium::model::id::marker::UserMarker>,
    kind: Kind,
) -> Result<Vec<String>> {
    let user_id = DbId::new(user_id).as_i64();
    let guild_id = DbId::new(guild_id).as_i64();

    match kind {
        Kind::Wisdom => wisdom_db::list_own_wisdom(&ctx.services.db, guild_id, user_id).await,
        Kind::Quote => quote_db::list_own_quotes(&ctx.services.db, guild_id, user_id).await,
    }
}

async fn handle_wisdom(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    phrase: &str,
    number: Option<u32>,
) -> Result<()> {
    let author_id = DbId::new(message.author.load().id).as_i64();

    let owner =
        wisdom_db::find_wisdom_owner(&ctx.services.db, DbId::new(guild_id).as_i64(), phrase)
            .await?;

    let Some(owner) = owner else {
        crate::error::fluxer(message.reply(fluxer, "Wisdom not found.").await)?;
        return Ok(());
    };

    // Owners may remove their own wisdom; administrators may remove anyone's.
    if owner != author_id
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

    let removed =
        wisdom_db::remove_wisdom(&ctx.services.db, DbId::new(guild_id).as_i64(), phrase).await?;
    if !removed {
        // The row vanished between the ownership check and the delete (a
        // concurrent `!remove`): report it rather than claiming success.
        crate::error::fluxer(message.reply(fluxer, "Wisdom not found.").await)?;
        return Ok(());
    }

    crate::error::fluxer(
        message
            .reply(fluxer, removal_message(Kind::Wisdom, number, phrase))
            .await,
    )?;
    Ok(())
}

async fn handle_quote(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    name: &str,
    number: Option<u32>,
) -> Result<()> {
    let author_id = DbId::new(message.author.load().id).as_i64();

    let owner =
        quote_db::find_quote_owner(&ctx.services.db, DbId::new(guild_id).as_i64(), name).await?;

    let Some(owner) = owner else {
        crate::error::fluxer(message.reply(fluxer, "Quote not found.").await)?;
        return Ok(());
    };

    // Owners may remove their own quote; administrators may remove anyone's.
    if owner != author_id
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

    let removed =
        quote_db::remove_quote(&ctx.services.db, DbId::new(guild_id).as_i64(), name).await?;
    if !removed {
        // The row vanished between the ownership check and the delete (a
        // concurrent `!remove`): report it rather than claiming success.
        crate::error::fluxer(message.reply(fluxer, "Quote not found.").await)?;
        return Ok(());
    }

    crate::error::fluxer(
        message
            .reply(fluxer, removal_message(Kind::Quote, number, name))
            .await,
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbered_removal_names_the_entry() {
        assert_eq!(
            removal_message(Kind::Wisdom, Some(3), "be excellent to each other"),
            "Removed wisdom #3: be excellent to each other"
        );
        assert_eq!(
            removal_message(Kind::Quote, Some(2), "pie"),
            "Removed quote #2: pie"
        );
    }

    #[test]
    fn named_removal_keeps_the_direct_form() {
        assert_eq!(
            removal_message(Kind::Wisdom, None, "be excellent"),
            "Removed wisdom: be excellent"
        );
        assert_eq!(
            removal_message(Kind::Quote, None, "pie"),
            "Removed quote: pie"
        );
    }

    #[test]
    fn no_context_message_names_the_configured_prefix_and_the_server_step() {
        let msg = no_context_message("?");
        assert!(msg.contains("`?remove`"), "{msg}");
        assert!(msg.contains("in the server"), "{msg}");
        assert!(!msg.contains("!remove"), "{msg}");
    }
}
