use crate::Tracks;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Don't use this ever.")]
#[only_in(guilds)]
async fn killme(ctx: &Context, msg: &Message) -> CommandResult {
    let guild = msg.guild(&ctx.cache).await.unwrap();
    let guild_id = guild.id;

    let tracks_lock = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Tracks>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    {
        let tracks = tracks_lock.lock().await;
        for (g, t) in tracks.iter() {
            if guild_id.0 == *g {
                let info  = t.get_info().await?;

                if info.volume == 5.0 {
                    let _ = t.set_volume(1.0).unwrap();
                } else {
                    let _ = t.set_volume(5.0).unwrap();
                }

            }
        }
    }

    Ok(())
}
