use exn::ResultExt;
use fluxer_neptunium::{
    cache::CachedMessage,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};
use sqlx::types::time::PrimitiveDateTime;

use crate::{
    commands::parse::WisdomArgs,
    context::{BotContext, resolve_user_name},
    error::Result,
    ids::DbId,
};

/// A wisdom row, shared by both query branches so their types line up.
#[derive(sqlx::FromRow)]
struct WisdomRow {
    user_id: i64,
    phrase: String,
    time: Option<PrimitiveDateTime>,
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

    let row = if query.is_empty() {
        sqlx::query_as!(
            WisdomRow,
            r#"SELECT user_id, phrase, "time" FROM wisdom WHERE guild_id = $1 ORDER BY RANDOM() LIMIT 1"#,
            guild_id_i64
        )
        .fetch_optional(&ctx.services.db)
        .await
        .or_raise(|| {
            crate::error::AppError::internal("Database error while fetching random wisdom")
        })?
    } else {
        sqlx::query_as!(
            WisdomRow,
            r#"SELECT user_id, phrase, "time" FROM wisdom WHERE guild_id = $1 AND phrase ILIKE $2 LIMIT 1"#,
            guild_id_i64,
            format!("%{query}%")
        )
        .fetch_optional(&ctx.services.db)
        .await
        .or_raise(|| {
            crate::error::AppError::internal("Database error while fetching wisdom")
        })?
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

    let mut content = format!("**{}**.\nAdded by {username}", row.phrase);

    if let Some(t) = row.time {
        let ts = t.as_utc().unix_timestamp();
        content.push_str(&format!(" <t:{ts}:D>"));
    }

    crate::error::fluxer(message.reply(fluxer, content).await)?;
    Ok(())
}
