use serenity::framework::standard::Args;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::{Database, Tracks};

#[command]
#[description("Play a random quote.")]
#[only_in(guilds)]
async fn quote(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    if let Some(guild) = msg.guild(&ctx.cache) {
        let quote = if !args.is_empty() {
            let q = sqlx::query!(
                "SELECT * FROM quote WHERE guild_id = $1 AND LOWER(name) LIKE $2  ORDER BY RANDOM () LIMIT 1",
                &i64::from(guild.id),
                &format!("%{}%", &args.message().to_lowercase()),
            )
            .fetch_one(&pool)
            .await?;

            (q.url, q.name)
        } else {
            let q = sqlx::query!(
                "SELECT * FROM quote WHERE guild_id = $1  ORDER BY RANDOM () LIMIT 1",
                &i64::from(guild.id),
            )
            .fetch_one(&pool)
            .await?;

            (q.url, q.name)
        };

        if let Some(manager) = songbird::get(ctx).await {
            let channel_id = guild
                .voice_states
                .get(&msg.author.id)
                .and_then(|voice_state| voice_state.channel_id);

            let connect_to = match channel_id {
                Some(channel) => channel,
                None => {
                    msg.reply(ctx, "Not in a voice channel").await?;
                    return Ok(());
                }
            };

            let source = songbird::ytdl(&quote.0).await?;

            match manager.join(guild.id, connect_to).await {
                (handler, Ok(_)) => {
                    let mut handler = handler.lock().await;
                    let track = handler.play_source(source);

                    let tracks_lock = {
                        let data_read = ctx.data.read().await;
                        data_read
                            .get::<Tracks>()
                            .expect("Expected a database in TypeMap.")
                            .clone()
                    };

                    let mut tracks = tracks_lock.lock().await;
                    tracks.insert(guild.id.0, track);
                }
                (_, Err(err)) => {
                    msg.reply(ctx, "Faield to join").await?;
                    return Err(err.into());
                }
            }

            msg.channel_id.say(&ctx.http, &quote.1).await?;
        }
    }

    Ok(())
}
