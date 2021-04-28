use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Locks whichever voice channel the user happens to be in at the given time.")]
#[only_in(guilds)]
async fn lock(ctx: &Context, msg: &Message) -> CommandResult {
    let guild = match msg.guild(&ctx.cache).await {
        Some(guild) => guild,
        None => {
            let _ = msg
                .channel_id
                .say(&ctx.http, "Groups and DMs not supported").await;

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
            let _ = msg.reply(&ctx, "Not in a voice channel").await;
            return Err("Not in a voice channel.".into());
        }
    };

    let mut users: u64 = 0;
    for uv in guild.voice_states {
        let uv_id = match uv.1.channel_id {
            Some(id) => id,
            None => return Err("Failed to match voice state channel.".into()),
        };

        if uv_id.as_u64() == channel.as_u64() {
            users += 1;
        }
    }

    let _ = channel.edit(&ctx.http, |c| c.user_limit(users)).await;

    Ok(())
}
