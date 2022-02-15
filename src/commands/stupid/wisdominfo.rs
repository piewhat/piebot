use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[description("Get info on who added the wisdom and when.")]
#[only_in(guilds)]
async fn wisdominfo(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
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

    if let Ok(row) = sqlx::query!(
        "SELECT * FROM wisdom WHERE guild_id = $1 AND LOWER(phrase) LIKE $2",
        &i64::from(guild_id),
        &format!("%{}%", &args.message().to_lowercase()),
    )
    .fetch_one(&pool)
    .await
    {
        let time = match row.time {
            Some(time) => time,
            None => return Ok(()),
        };

        let _ = msg
            .channel_id
            .send_message(&ctx.http, |m| {
                m.embed(|e| {
                    e.title("Info")
                        .description(format!(
                            "Added by <@{}>, {}",
                            row.user_id,
                            time.format("%a %b %e %Y").to_string()
                        ))
                        .color(0x36393e)
                })
            })
            .await;
    };

    Ok(())
    //let _ = msg.channel_id.say(&ctx.http, format!("`{}` is not a wisdom.", args.message()));
}
