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
        RemoveArgs::List { kind } => handle_list(ctx, fluxer, message, guild_id, kind).await,
        RemoveArgs::WisdomByNumber { number } => {
            handle_remove_by_number(ctx, fluxer, message, guild_id, Kind::Wisdom, number).await
        }
        RemoveArgs::QuoteByNumber { number } => {
            handle_remove_by_number(ctx, fluxer, message, guild_id, Kind::Quote, number).await
        }
        RemoveArgs::Unknown { kind } => {
            let msg = if kind.is_empty() {
                "Usage: `!remove wisdom <phrase>` or `!remove quote <name>`. \
                 Run `!remove wisdom` / `!remove quote` with no name for a numbered list."
                    .to_string()
            } else {
                format!("Unknown kind: `{kind}`. Available kinds: `wisdom`, `quote`.")
            };
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            Ok(())
        }
    }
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
        let msg = format!("You have no {}s in this server.", kind.name());
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    }

    let messages = listing::chunk_listings(kind.name(), &entries);
    let author_id = message.author.load().id;
    match crate::commands::dm::send_listing(fluxer, author_id, &messages).await {
        Some(_) => {
            // Delivered privately; confirm in the guild without leaking the list.
            let msg = format!(
                "Sent your numbered {} list by DM. Remove one with `!remove {} <number>`.",
                kind.name(),
                kind.name()
            );
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
        }
        None => {
            // DMs are not possible: answer in the guild. The list only
            // contains the caller's own entries, which they may already see
            // via `!wisdom`, so this does not leak anyone else's data.
            for chunk in &messages {
                if let Err(err) = message.reply(fluxer, chunk.clone()).await {
                    tracing::warn!(%err, "Failed to send listing chunk in guild");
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
    let index = usize::try_from(number).expect("u32 fits usize");
    let Some(entry) = entries.get(index) else {
        let msg = listing::stale_number_message(kind.name(), number, entries.len());
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    };

    // Echo the entry name back so the caller can see what is being removed
    // (and correct a wrong number before it is too late — the delete below
    // only happens for the entry that actually matched).
    match kind {
        Kind::Wisdom => handle_wisdom(ctx, fluxer, message, guild_id, entry).await,
        Kind::Quote => handle_quote(ctx, fluxer, message, guild_id, entry).await,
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
            .reply(fluxer, format!("Removed wisdom: {phrase}"))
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
            .reply(fluxer, format!("Removed quote: {name}"))
            .await,
    )?;
    Ok(())
}
