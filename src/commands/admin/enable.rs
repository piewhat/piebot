use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[description("Used to enable another command.")]
#[only_in(guilds)]
async fn enable(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let command = args.clone().single::<String>()?;
    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    if let Ok(result) = sqlx::query!(
        "DELETE FROM disabled_commands WHERE guild_id = $1 AND command = $2",
        &i64::from(guild_id),
        &command
    )
    .execute(&pool)
    .await
    {
        if result.rows_affected() == 0 {
            let _ = msg.channel_id.say(&ctx.http, "Failed").await;
        } else {
            let _ = msg
                .channel_id
                .say(&ctx.http, format!("Enabled `{}`.", command))
                .await;
        }
    }

    Ok(())
}
