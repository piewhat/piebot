use futures::TryStreamExt;
use serenity::{
    client::Context,
    framework::standard::{macros::check, Args, CommandOptions, Reason},
    model::channel::Message,
};

use crate::data::Database;

#[check]
#[name = "enabled"]
async fn enabled_check(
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

    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id.0 as i64,
        None => return Err(Reason::Unknown),
    };

    let names: Vec<String> = co
        .names
        .to_owned()
        .into_iter()
        .map(|v| v.to_owned())
        .collect();

    let mut rows = sqlx::query!(
        "SELECT * FROM disabled_commands WHERE guild_id = $1 AND command = ANY($2)",
        &guild_id,
        &names
    )
    .fetch(&pool);

    if let Ok(row) = rows.try_next().await {
        while let Some(_row) = row {
            println!("3.5");
            return Err(Reason::User(String::from("Missing an allowed role.")));
        }
    }

    Ok(())
}
