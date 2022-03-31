use serenity::client::Context;
use serenity::{
    framework::standard::{macros::command, CommandResult},
    model::channel::Message,
};

#[command]
#[aliases("s")]
#[only_in(guilds)]
async fn stop(ctx: &Context, msg: &Message) -> CommandResult {
    if let Some(guild_id) = msg.guild_id {
        if let Some(manager) = songbird::get(ctx).await {
            if let Some(manager) = manager.get(guild_id) {
                let mut manager = manager.lock().await;
                manager.stop();
            }
        }
    }

    Ok(())
}
