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

/// The reply when the server has no wisdom saved at all.
#[must_use]
fn empty_guild_message(prefix: &str) -> String {
    format!("No wisdom saved in this server yet. Add one: `{prefix}add wisdom <phrase>`.")
}

/// The reply when the server has wisdom, but none matches `query`.
#[must_use]
fn no_match_message(prefix: &str, query: &str) -> String {
    format!(
        "No wisdom matches `{query}`. Try `{prefix}wisdoms` to browse, or `{prefix}wisdom` for a \
         random one."
    )
}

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
    let prefix = &ctx.config.prefix;

    let row = if query.is_empty() {
        wisdom_db::random_wisdom(&ctx.services.db, guild_id_i64).await?
    } else {
        wisdom_db::search_wisdom(&ctx.services.db, guild_id_i64, query).await?
    };

    let Some(row) = row else {
        // Two different dead ends: an empty server should be told how to add
        // its first wisdom, a missed search how to recover.
        let msg = if query.is_empty()
            || !wisdom_db::guild_has_wisdom(&ctx.services.db, guild_id_i64).await?
        {
            empty_guild_message(prefix)
        } else {
            no_match_message(prefix, query)
        };
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    };

    let user_id = DbId::user(row.user_id).inner();
    let username = resolve_user_name(fluxer, user_id).await;

    let ts = row.created_at.unix_timestamp();
    let content = format!("**{}**.\nAdded by {username} <t:{ts}:D>", row.phrase);

    crate::error::fluxer(message.reply(fluxer, content).await)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_guild_message_points_at_the_add_command() {
        let msg = empty_guild_message("!");
        assert!(msg.contains("No wisdom saved in this server yet"));
        assert!(msg.contains("`!add wisdom <phrase>`"));
        // Natural wording: no "wisdoms" plural.
        assert!(!msg.contains("wisdoms"));
    }

    #[test]
    fn empty_guild_message_uses_the_configured_prefix() {
        let msg = empty_guild_message("?");
        assert!(msg.contains("`?add wisdom <phrase>`"));
        assert!(!msg.contains("!add"));
    }

    #[test]
    fn no_match_message_names_the_query_and_alternatives() {
        let msg = no_match_message("!", "pie");
        assert!(msg.contains("No wisdom matches `pie`"));
        assert!(msg.contains("`!wisdoms`"));
        assert!(msg.contains("`!wisdom`"));
    }

    #[test]
    fn no_match_message_uses_the_configured_prefix() {
        let msg = no_match_message("?", "pie");
        assert!(msg.contains("`?wisdoms`"));
        assert!(msg.contains("`?wisdom`"));
        assert!(!msg.contains("!wisdom"));
    }
}
