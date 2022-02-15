use serenity::client::Context;
use serenity::framework::standard::Args;
use serenity::{
    framework::standard::{macros::command, CommandResult},
    model::channel::Message,
};

use crate::Database;

#[command]
#[only_in(guilds)]
async fn addquote(ctx: &Context, msg: &Message, mut args: Args) -> CommandResult {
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

    let url = match args.single::<String>() {
        Ok(url) => url,
        Err(_) => return Err("Arg match error".into()),
    };
    let name = match args.remains() {
        Some(name) => name,
        None => return Err("Arg match error".into()),
    };

    if let Ok(result) = sqlx::query!(
        "INSERT INTO quote (guild_id, user_id, url, name, time) values ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
        &i64::from(guild_id), &user_id, &url, &name, &timestamp
    )
    .execute(&pool)
    .await
    {
        if result.rows_affected() == 0 {
            let _ = msg
            .channel_id
            .say(&ctx.http, format!("`{}` is already a quote.", url))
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
