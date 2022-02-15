use futures::TryStreamExt;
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

    let guild = match msg.guild(&ctx).await {
        Some(guild) => guild.clone(),
        None => return Err(Reason::Log(String::from("guild not found."))),
    };

    let guild_id = *guild.id.as_u64() as i64;

    let member = match msg.member(&ctx).await {
        Ok(member) => member,
        Err(_) => return Err(Reason::Log(String::from("member not found."))),
    };

    println!("adasdasd");

    if guild.owner_id == member.user.id {
        return Ok(());
    }

    let names: Vec<String> = co
        .names
        .to_owned()
        .into_iter()
        .map(|v| v.to_owned())
        .collect();

    let roles: Vec<i64> = member.roles.into_iter().map(|v| v.0 as i64).collect();

    let mut rows = sqlx::query!(
        "SELECT * FROM role_commands WHERE guild_id = $1 AND role_id = ANY($2) AND command = ANY($3)",
        &guild_id, &roles, &names
    ).fetch(&pool);

    if let Ok(row) = rows.try_next().await {
        while let Some(_row) = row {
            return Ok(());
        }
    }

    Err(Reason::User(String::from("Missing an allowed role.")))
}
