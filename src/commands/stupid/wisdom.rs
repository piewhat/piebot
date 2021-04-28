use rand::prelude::*;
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

    let conn = pool.get().await?;

    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let mut wisdoms: Vec<String> = vec![];

    if args.message().len() != 0 {
        for row in &conn
            .query(
                "SELECT phrase FROM wisdom WHERE guild_id = $1 AND LOWER(phrase) LIKE $2",
                &[
                    &i64::from(guild_id),
                    &format!("%{}%", &args.message().to_lowercase()),
                ],
            )
            .await?
        {
            let wis: String = row.get("phrase");
            wisdoms.push(wis);
        }
    } else {
        for row in &conn
            .query(
                "SELECT phrase FROM wisdom WHERE guild_id = $1",
                &[&i64::from(guild_id)],
            )
            .await?
        {
            let wis: String = row.get("phrase");
            wisdoms.push(wis);
        }
    }

    let w = match wisdoms.choose(&mut rand::thread_rng()) {
        Some(x) => x,
        None => return Err("Failed to pick wisdom.".into()),
    };

    let _ = msg.channel_id.say(&ctx.http, w).await;

    Ok(())
}
