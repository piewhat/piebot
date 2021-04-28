use serenity::framework::standard::{Args, CommandResult, macros::command};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[description("Get info on who added the wisdom and when.")]
#[only_in(guilds)]
async fn wisdominfo(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    struct Wisdom {
        _guild_id: i64,
        user_id: i64,
        _phrase: String,
        timestamp: chrono::NaiveDateTime,
    }

    let pool = {
        let data_read = ctx.data.read().await;
        data_read.get::<Database>().expect("Expected a database in TypeMap.").clone()
    };

    let conn = pool.get().await?;

    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    for row in &conn.query(
        "SELECT * FROM wisdom WHERE guild_id = $1 AND phrase = $2",
        &[&i64::from(guild_id), &args.message()],
    ).await? {
        let w: Wisdom = Wisdom {
            _guild_id: row.get(0),
            user_id: row.get(1),
            _phrase: row.get(2),
            timestamp: row.get(3),
        };

        let _ = msg.channel_id.send_message(&ctx.http, |m| {
            m.embed(|e| {
                e.title("Info")
                    .description(format!(
                        "Added by <@{}>, {}",
                        w.user_id,
                        w.timestamp.format("%a %b %e %Y").to_string()
                    ))
                    .color(0x36393e)
            })
        }).await;
    }

    Ok(())
    //let _ = msg.channel_id.say(&ctx.http, format!("`{}` is not a wisdom.", args.message()));
}
