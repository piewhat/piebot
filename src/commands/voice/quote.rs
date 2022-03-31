use futures::TryStreamExt;
use rand::prelude::*;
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

    let mut quotes: Vec<(String, String)> = vec![];
    if let Some(guild) = msg.guild(&ctx.cache).await {
        if !args.is_empty() {
            if let Ok(row) = sqlx::query!(
                "SELECT * FROM quote WHERE guild_id = $1 AND LOWER(name) LIKE $2",
                &i64::from(guild.id),
                &format!("%{}%", &args.message().to_lowercase()),
            )
            .fetch_one(&pool)
            .await
            {
                quotes.push((row.url, row.name));
            };
        } else {
            let mut rows = sqlx::query!(
                "SELECT * FROM quote WHERE guild_id = $1",
                &i64::from(guild.id),
            )
            .fetch(&pool);

            while let Some(row) = rows.try_next().await? {
                quotes.push((row.url, row.name));
            }
        }

        let quote = match quotes.choose(&mut rand::thread_rng()) {
            Some(x) => x,
            None => return Ok(()),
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
