use fluxer_neptunium::{
    cache::CachedMessage,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};

use crate::{
    commands::parse::WisdomArgs,
    context::{BotContext, resolve_user_name},
    db::wisdom as wisdom_db,
    error::Result,
    ids::DbId,
};

/// Handles the `!wisdom [query]` command — shows a random wisdom, or the
/// first wisdom whose phrase partially matches the query.
pub async fn handle(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: WisdomArgs,
) -> Result<()> {
    let query = args.query.trim();
    let guild_id_i64 = DbId::new(guild_id).as_i64();

    let row = if query.is_empty() {
        wisdom_db::random_wisdom(&ctx.services.db, guild_id_i64).await?
    } else {
        wisdom_db::search_wisdom(&ctx.services.db, guild_id_i64, query).await?
    };

    let Some(row) = row else {
        crate::error::fluxer(
            message
                .reply(fluxer, "No wisdom found for this guild.")
                .await,
        )?;
        return Ok(());
    };

    let user_id = DbId::user(row.user_id).inner();
    let username = resolve_user_name(fluxer, user_id).await;

    let ts = row.created_at.unix_timestamp();
    let content = format!("**{}**.\nAdded by {username} <t:{ts}:D>", row.phrase);

    crate::error::fluxer(message.reply(fluxer, content).await)?;
    Ok(())
}
