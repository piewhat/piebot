use serenity::client::Context;
use serenity::{
    framework::standard::{macros::command, CommandResult},
    model::channel::Message,
};

#[command]
#[only_in(guilds)]
async fn join(ctx: &Context, msg: &Message) -> CommandResult {
    if let Some(guild) = msg.guild(&ctx.cache).await {
        let channel_id = guild
            .voice_states
            .get(&msg.author.id)
            .and_then(|voice_state| voice_state.channel_id);

        let connect_to = match channel_id {
            Some(channel) => channel,
            None => {
                msg.reply(ctx, "Not in a voice channel").await?;
                return Ok(());
            }
        };

        if let Some(manager) = songbird::get(ctx).await {
            manager.join(guild.id, connect_to).await.1?;
        }
    }

    Ok(())
}
