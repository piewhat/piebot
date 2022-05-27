use futures::TryStreamExt;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;
use std::collections::HashMap;

use crate::Database;

#[command]
#[description("List the commands that roles can use.")]
#[only_in(guilds)]
async fn authinfo(ctx: &Context, msg: &Message) -> CommandResult {
    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let mut role_commands: HashMap<i64, Vec<String>> = HashMap::new();

    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    let mut rows = sqlx::query!(
        "SELECT * FROM role_commands WHERE guild_id = $1",
        &i64::from(guild_id)
    )
    .fetch(&pool);

    while let Some(row) = rows.try_next().await? {
        if role_commands.contains_key(&row.role_id) {
            let mut current_commands = match role_commands.get(&row.role_id) {
                Some(commands) => commands.clone(),
                None => return Err("Cound not get role_commands.".into()),
            };

            current_commands.push(format!("`{}`", row.command));
            let _ = role_commands.insert(row.role_id, current_commands);
        } else {
            let _ = role_commands.insert(row.role_id, vec![format!("`{}`", row.command)]);
        }
    }

    let mut fields: Vec<(String, String, bool)> = vec![];
    for (role_id, commands) in role_commands {
        let role_name = match ctx.cache.role(guild_id, role_id as u64) {
            Some(role) => role.name,
            None => {
                msg.channel_id
                    .say(&ctx.http, "Error finding role info")
                    .await?;

                return Err("Error finding role info.".into());
            }
        };

        fields.push((role_name, commands.join(" "), true));
    }

    let fields = fields
        .iter()
        .map(|(n, v, i)| (n.as_str(), v.as_str(), i.clone()));

    msg.channel_id
        .send_message(&ctx.http, |m| {
            m.embed(|e| e.title("Auth Info").color((255, 255, 255)).fields(fields))
        })
        .await?;

    Ok(())
}
