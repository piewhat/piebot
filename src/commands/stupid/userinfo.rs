use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;
use serenity::utils::Colour;

#[command]
#[description("Responds with information about the user that inputted the command.")]
#[only_in(guilds)]
async fn userinfo(ctx: &Context, msg: &Message) -> CommandResult {
    let guild = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let pguild = guild.to_partial_guild(&ctx).await?;

    let mut member = msg.author.id;
    if !msg.mentions.clone().is_empty() {
        member = msg.mentions.clone()[0].id;
    }

    let cache = ctx.cache.clone();
    let member = match cache.member(pguild.id, member) {
        Some(member) => member,
        None => return Err("Faild to match member.".into()),
    };

    let name = member.clone().user.name;
    let icon_url = member.user.avatar_url().unwrap_or_else(|| "".into());

    let joined_at = match member.joined_at {
        Some(at) => at.format("%a %b %e %r %Y").to_string(),
        None => return Err("Faild to match join_at.".into()),
    };

    let highest_role = match member.highest_role_info(&ctx) {
        Some(role) => format!("<@&{}>", role.0.as_u64()),
        None => String::from("None"),
    };

    let role = match member.highest_role_info(&ctx) {
        Some(role) => role.0.to_role_cached(&ctx),
        None => return Err("Faild to match role info.".into()),
    };

    let colour = match role {
        Some(c) => c.colour,
        None => Colour::new(0),
    };

    msg.channel_id
        .send_message(&ctx.http, |m| {
            m.embed(|e| {
                e.author(|a| a.name(&name).icon_url(&icon_url.clone()))
                    .title(&pguild.name)
                    .color(colour)
                    .field(
                        "User status",
                        &format!(
                            "**Joined {}:** `{}`\n**Highest role:** {}",
                            &pguild.name, joined_at, highest_role
                        ),
                        false,
                    )
            })
        })
        .await?;

    Ok(())
}
