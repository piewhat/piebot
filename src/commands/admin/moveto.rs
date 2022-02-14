use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Moves all users that are in the same voice channel as the user that inputted the command to whichever other voice channel is specified.")]
#[only_in(guilds)]
async fn moveto(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let guild = match msg.guild(&ctx).await {
        Some(guild) => guild,
        None => {
            let _ = msg
                .channel_id
                .say(&ctx.http, "Groups and DMs not supported");

            return Ok(());
        }
    };

    let name = args.message().to_lowercase();
    let mut channels = vec![];

    for (c, g) in guild.channels(&ctx).await? {
        if let serenity::model::channel::ChannelType::Voice = g.kind {
            let cname = match c.name(&ctx).await {
                Some(name) => name,
                None => return Err("Faild to match channel name.".into()),
            };

            if cname.to_lowercase().contains(&name) {
                channels.push(c);
                break;
            }
        }
    }

    if channels.len() == 0 {
        return Err("Channels length is 0.".into());
    }

    let author_channel = guild
        .voice_states
        .get(&msg.author.id)
        .and_then(|voice_state| voice_state.channel_id);

    for uv in guild.voice_states.clone() {
        let uv_id = match uv.1.channel_id {
            Some(id) => id,
            None => return Err("Failed to match voice state channel.".into()),
        };

        let ac_id = match author_channel {
            Some(id) => id,
            None => return Err("Failed to match author channel.".into()),
        };

        if uv_id.as_u64() == ac_id.as_u64() {
            let _ = guild
                .move_member(&ctx.http, uv.0.to_user(&ctx).await?, &channels[0])
                .await;
        }
    }

    Ok(())
}
