use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Unlocks whichever voice channel the user happens to be in at the given time.")]
#[only_in(guilds)]
async fn unlock(ctx: &Context, msg: &Message) -> CommandResult {
    let guild = match msg.guild(&ctx.cache).await {
        Some(guild) => guild,
        None => {
            let _ = msg
                .channel_id
                .say(&ctx.http, "Groups and DMs not supported")
                .await;

            return Ok(());
        }
    };

    let channel_id = guild
        .voice_states
        .get(&msg.author.id)
        .and_then(|voice_state| voice_state.channel_id);

    let channel = match channel_id {
        Some(channel) => channel,
        None => {
            let _ = msg.reply(&ctx, "Not in a voice channel");
            return Err("Not in a voice channel".into());
        }
    };

    let _ = channel.edit(&ctx.http, |c| c.user_limit(0)).await;

    Ok(())
}
