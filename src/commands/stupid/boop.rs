use futures::future::join_all;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Removes the mentioned members and roles from the voice channel.")]
#[only_in(guilds)]
async fn boop(ctx: &Context, msg: &Message) -> CommandResult {
    if let Some(guild) = msg.guild(&ctx).await {
        let vc = guild
            .create_channel(&ctx, |c| c.name("boop").kind(ChannelType::Voice))
            .await?;

        let mut moves = vec![];
        if msg.mentions.is_empty() && msg.mention_roles.is_empty() {
            moves.push(guild.move_member(&ctx, msg.author.to_owned(), &vc));
        } else {
            for user in &msg.mentions {
                moves.push(guild.move_member(&ctx, user.to_owned(), &vc));
            }
            for role in &msg.mention_roles {
                for (user, _) in &guild.voice_states {
                    let member = guild.member(&ctx, user).await?;
                    if member.roles.contains(role) {
                        moves.push(guild.move_member(&ctx, member.user, &vc));
                    }
                }
            }
        }

        join_all(moves).await;
        vc.delete(&ctx).await?;
    }

    Ok(())
}
