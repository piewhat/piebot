use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Responds with the profile picture of the user that inputted the command.")]
async fn avatar(ctx: &Context, msg: &Message) -> CommandResult {
    let user = match msg.mentions.len() {
        0 => msg.author.clone(),
        1 => msg.mentions[0].clone(),
        _ => msg.author.clone(),
    };

    let avatar_url = user.avatar_url();

    msg.channel_id
        .say(
            &ctx.http,
            avatar_url.unwrap_or_else(|| "Unable to retrieve avatar.".to_string()),
        )
        .await?;

    Ok(())
}
