use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[description(
    "Remove a phrase from the database that is specific to the server the command is issued in."
)]
#[only_in(guilds)]
async fn rmwisdom(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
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

    if let Ok(result) = sqlx::query!(
        "DELETE FROM wisdom WHERE guild_id = $1 AND phrase = $2;",
        &i64::from(guild_id),
        &args.message()
    )
    .execute(&pool)
    .await
    {
        if result.rows_affected() == 0 {
            let _ = msg
                .channel_id
                .say(&ctx.http, format!("`{}` is not a wisdom.", args.message()))
                .await;
        } else {
            let _ = msg
                .channel_id
                .say(&ctx.http, format!("Removed `{}`", args.message()))
                .await;
        }
    }

    Ok(())
}
