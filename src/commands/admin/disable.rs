use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[description("Used to disable another command.")]
#[only_in(guilds)]
async fn disable(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let command = args.clone().single::<String>()?;

    if command == "disable" || command == "enable" {
        let _ = msg
            .channel_id
            .say(
                &ctx.http,
                format!("I can't let you do that <@{}>.", msg.author.id),
            )
            .await;

        return Ok(());
    }

    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    if let Ok(result) = sqlx::query!(
        "INSERT INTO disabled_commands (guild_id, command) values ($1, $2) ON CONFLICT DO NOTHING",
        &i64::from(guild_id),
        &command
    )
    .execute(&pool)
    .await
    {
        if result.rows_affected() == 0 {
            let _ = msg
                .channel_id
                .say(&ctx.http, "Command is already disabled.")
                .await;
            return Ok(());
        } else {
            let _ = msg
                .channel_id
                .say(&ctx.http, format!("Disabled `{}`.", command))
                .await;
        }
    }

    Ok(())
}
