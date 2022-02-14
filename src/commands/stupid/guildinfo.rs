use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Reponds with information about the server.")]
#[only_in(guilds)]
async fn guildinfo(ctx: &Context, msg: &Message) -> CommandResult {
    let guild = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let pguild = guild.to_partial_guild(&ctx).await?;
    let member_count = pguild.members(&ctx, Some(1000), None).await?.len();
    let created_at = guild.created_at().format("%a %b %e %r %Y").to_string();
    let icon = match pguild.icon_url() {
        Some(url) => url,
        None => return Err("Faild to match guild icon url.".into()),
    };

    let cache = ctx.cache.clone();
    let member = match cache.member(pguild.id, pguild.owner_id).await {
        Some(member) => member,
        None => {
            return Err("Faild to match member.".into());
        }
    };

    let highest_role_info = match member.highest_role_info(&ctx.cache).await {
        Some(info) => info,
        None => return Err("Faild to match role info.".into()),
    };

    let colour = match highest_role_info.0.to_role_cached(&ctx.cache).await {
        Some(role) => role.colour,
        None => return Err("Faild to match role colour.".into()),
    };

    let _ = msg
        .channel_id
        .send_message(&ctx.http, |m| {
            m.embed(|e| {
                e.author(|a| a.name(&pguild.name).icon_url(&icon))
                    .color(colour)
                    .field(
                        "Guild owner",
                        format!("<@{}>", pguild.owner_id.as_u64()),
                        false,
                    )
                    .field(
                        "Guild status",
                        format!(
                            "**Member count:** `{}`\n**Created at:** `{}`",
                            member_count, created_at
                        ),
                        false,
                    )
            })
        })
        .await;

    Ok(())
}
