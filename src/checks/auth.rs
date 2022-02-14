use serenity::{
    client::Context,
    framework::standard::{macros::check, Args, CommandOptions, Reason},
    model::channel::Message,
};

use crate::data::Database;

#[check]
#[name = "auth"]
async fn auth_check(
    ctx: &Context,
    msg: &Message,
    _: &mut Args,
    co: &CommandOptions,
) -> Result<(), Reason> {
    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    let conn = pool.get().await.unwrap();

    let guild = match msg.guild(&ctx).await {
        Some(guild) => guild.clone(),
        None => return Err(Reason::Log(String::from("guild not found."))),
    };

    let guild_id = *guild.id.as_u64() as i64;

    let member = match msg.member(&ctx).await {
        Ok(member) => member,
        Err(_) => return Err(Reason::Log(String::from("member not found."))),
    };

    if guild.owner_id == member.user.id {
        return Ok(());
    }

    for role_id in &member.roles {
        let role_id = *role_id.as_u64() as i64;
        for name in co.names {
            let query = match conn.query(
                "SELECT * FROM role_commands WHERE guild_id = $1 AND role_id = $2 AND command = $3",
                &[&guild_id, &role_id, &name],
            ).await {
                Ok(query) => query,
                Err(_) => return Err(Reason::Log(String::from("Role not found."))),
            };

            if query.len() > 0 {
                return Ok(());
            }
        }
    }

    Err(Reason::User(String::from("Missing an allowed role.")))
}
