use serenity::framework::standard::{CommandResult, macros::command};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Removes the mentioned member from the voice channel.")]
#[only_in(guilds)]
async fn boop(ctx: &Context, msg: &Message) -> CommandResult {
    if msg.mentions.len() == 0 {
        return Err("Mentions length is 0.".into());
    }

    let guild = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let vc = guild.create_channel(&ctx, |c| c.name("boop").kind(ChannelType::Voice)).await?;

    for user in msg.mentions.clone() {
        let _ = guild.move_member(&ctx, user, &vc).await;
    }

    let _ = vc.delete(&ctx).await;

    Ok(())
}