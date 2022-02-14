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

    let conn = pool.get().await.unwrap();

    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id.0 as i64,
        None => return Err(Reason::Unknown),
    };

    let mut q = 0;

    for name in co.names {
        let query = match conn
            .query(
                "SELECT * FROM disabled_commands WHERE guild_id = $1 AND command = $2",
                &[&guild_id, &name],
            )
            .await
        {
            Ok(query) => query,
            Err(_) => return Err(Reason::Unknown),
        };

        q = q + query.len();
    }

    if q == 0 {
        return Ok(());
    }

    Err(Reason::User(String::from("Missing an allowed role.")))
}
