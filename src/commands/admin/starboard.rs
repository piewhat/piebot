use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[description("Set the current text channel to the starboard.")]
#[only_in(guilds)]
async fn starboard(ctx: &Context, msg: &Message, _args: Args) -> CommandResult {
    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let channel = match msg.channel(&ctx.cache).await {
        Some(channel) => channel,
        None => return Err("Channel match failed.".into()),
    };

    if let Ok(_) = sqlx::query!(
        "INSERT INTO starboard (guild_id, channel_id) values ($1, $2) ON CONFLICT (guild_id) DO UPDATE SET channel_id = $2;",
        &i64::from(guild_id),
        &i64::from(channel.id())
    )
    .execute(&pool)
    .await
    {
        let _ = msg
            .channel_id
            .say(&ctx.http, format!("{} is now the starboard", channel))
            .await?;
    }

    Ok(())
}
