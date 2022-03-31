use serenity::client::Context;
use serenity::{
    framework::standard::{macros::command, CommandResult},
    model::channel::Message,
};

#[command]
#[aliases("dc")]
#[only_in(guilds)]
async fn leave(ctx: &Context, msg: &Message) -> CommandResult {
    if let Some(guild_id) = msg.guild_id {
        if let Some(manager) = songbird::get(ctx).await {
            if manager.get(guild_id).is_some() {
                if let Err(err) = manager.remove(guild_id).await {
                    msg.channel_id
                        .say(&ctx.http, format!("Failed: {:?}", err))
                        .await?;
                }
            } else {
                msg.reply(ctx, "Not in a voice channel").await?;
            }
        }
    }

    Ok(())
}
