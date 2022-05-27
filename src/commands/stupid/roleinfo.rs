use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Reponds with information about a role.")]
#[only_in(guilds)]
async fn roleinfo(ctx: &Context, msg: &Message) -> CommandResult {
    let guild = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let pguild = guild.to_partial_guild(&ctx).await?;
    let icon = match pguild.icon_url() {
        Some(url) => url,
        None => return Err("Faild to match guild icon url.".into()),
    };

    let role_id = msg.mention_roles.clone()[0];
    let role = match role_id.to_role_cached(&ctx) {
        Some(role) => role,
        None => return Ok(()),
    };

    let created_at = role_id.created_at().format("%a %b %e %r %Y").to_string();

    msg.channel_id
        .send_message(&ctx.http, |m| {
            m.embed(|e| {
                e.author(|a| a.name(&pguild.name).icon_url(icon))
                    .title(role.name)
                    .description(format!("Created at `{}`", created_at))
                    .color(role.colour)
            })
        })
        .await?;

    Ok(())
}
