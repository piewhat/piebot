use rand::prelude::SliceRandom;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[description("Lose your marbles.")]
#[only_in(guilds)]
async fn marbles(ctx: &Context, msg: &Message) -> CommandResult {
    let nums: Vec<i32> = (100..1000).collect();
    let lost_marbles = nums.choose(&mut rand::thread_rng()).unwrap();
    let user_id = msg.author.id.0 as i64;
    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };


    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    let conn = pool.get().await?;

    let rows =  &conn.query(
        "SELECT marbles FROM marbles WHERE guild_id = $1 AND user_id = $2",
        &[&i64::from(guild_id), &user_id],
    ).await?;

    let mut total_marbles: i32;
    if rows.len() == 0 {
        total_marbles = 0;
    } else {
        total_marbles = rows[0].get("marbles");
    }

    total_marbles += lost_marbles;
    let _ = conn.execute("INSERT INTO marbles (guild_id, user_id, marbles) values ($1, $2, $3) ON CONFLICT (guild_id, user_id) DO UPDATE SET marbles = $3;", &[&i64::from(guild_id), &user_id, &total_marbles]).await?;
    
    let _ = msg.channel_id.say(&ctx.http, format!("<@{}> just lost {} marbles, they have lost {} in total.", user_id, lost_marbles, total_marbles)).await;


    Ok(())
}
