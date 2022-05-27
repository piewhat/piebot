use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Clears chat wiht a blank message.")]
#[only_in(guilds)]
async fn clear(ctx: &Context, msg: &Message) -> CommandResult {
    let new_lines = "\n".repeat(1998);
    msg.channel_id
        .say(&ctx.http, &format!(".{}.", &new_lines))
        .await?;
    Ok(())
}
