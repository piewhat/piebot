use crate::Tracks;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Don't use this ever.")]
#[only_in(guilds)]
async fn killme(ctx: &Context, msg: &Message) -> CommandResult {
    if let Some(guild) = msg.guild(&ctx.cache).await {
        let tracks_lock = {
            let data_read = ctx.data.read().await;
            data_read
                .get::<Tracks>()
                .expect("Expected a database in TypeMap.")
                .clone()
        };

        let tracks = tracks_lock.lock().await;
        for (track_guild_id, track) in tracks.iter() {
            if guild.id == *track_guild_id {
                let info = track.get_info().await?;

                if info.volume == 5.0 {
                    track.set_volume(1.0)?;
                } else {
                    track.set_volume(5.0)?;
                }
            }
        }
    }

    Ok(())
}
