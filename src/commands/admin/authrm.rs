use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::Database;

#[command]
#[aliases("authrm")]
#[description("Remove commands from multiple roles.")]
#[only_in(guilds)]
#[min_args(2)]
async fn authremove(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    let conn = pool.get().await?;
    let stmt = conn
        .prepare("DELETE FROM role_commands WHERE guild_id = $1 AND role_id = $2 AND command = $3")
        .await?;

    let mut commands = vec![];
    for arg in args.clone().iter::<String>() {
        let command = arg?;
        if !command.starts_with("<@&") {
            commands.push(command);
        }
    }

    let mut fields: Vec<(String, String, bool)> = vec![];

    for r in &msg.mention_roles {
        let role_id = *r.as_u64() as i64;
        for command in commands.clone() {
            conn.query(
                &stmt,
                &[
                    &i64::from(guild_id),
                    &role_id,
                    &str::replace(&command, "\n", "")
                        .trim()
                        .trim_matches('"')
                        .trim_matches('\''),
                ],
            )
            .await?;
        }

        let role_name = match ctx.cache.role(guild_id, role_id as u64).await {
            Some(role) => role.name,
            None => {
                let _ = msg
                    .channel_id
                    .say(&ctx.http, "Error finding role info")
                    .await;

                return Err("Error finding role info".into());
            }
        };

        fields.push((role_name, commands.join("\n"), true));
    }

    let _ = msg
        .channel_id
        .send_message(&ctx.http, |m| {
            m.embed(|e| e.title("Removed").color((255, 255, 255)).fields(fields))
        })
        .await;

    Ok(())
}
