use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[description("Get a random wisdom.")]
#[only_in(guilds)]
async fn wisdom(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    if let Some(guild) = msg.guild(&ctx.cache) {
        let wisdom = if !args.message().is_empty() {
            sqlx::query!(
                "SELECT phrase FROM wisdom WHERE guild_id = $1 AND LOWER(phrase) LIKE $2 ORDER BY RANDOM () LIMIT 1",
                &i64::from(guild.id),
                &format!("%{}%", &args.message().to_lowercase()),
            )
            .fetch_one(&pool).await?.phrase
        } else {
            sqlx::query!(
                "SELECT phrase FROM wisdom WHERE guild_id = $1 ORDER BY RANDOM () LIMIT 1",
                &i64::from(guild.id),
            )
            .fetch_one(&pool)
            .await?
            .phrase
        };

        msg.channel_id.say(&ctx.http, wisdom).await?;
    }

    Ok(())
}
