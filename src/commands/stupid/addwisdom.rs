use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[description("Add a phrase to a database specific to the server the command is issued in.")]
#[only_in(guilds)]
async fn addwisdom(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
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

    let user_id = msg.author.id.0 as i64;
    let timestamp = msg.timestamp.naive_utc();

    if let Ok(result) = sqlx::query!(
        "INSERT INTO wisdom (guild_id, user_id, phrase, time) values ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
        &i64::from(guild_id), &user_id, &args.message(), &timestamp
    )
    .execute(&pool)
    .await
    {
        if result.rows_affected() == 0 {
            let _ = msg
            .channel_id
            .say(
                &ctx.http,
                format!("`{}` is already a wisdom.", args.message()),
            )
            .await;
        } else {
            let _ = msg
            .channel_id
            .say(&ctx.http, format!("Added `{}`", args.message()))
            .await;
        }
    }

    Ok(())
}
