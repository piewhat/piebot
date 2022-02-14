use rand::prelude::*;
use serenity::framework::standard::Args;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;
use serenity::Result as SerenityResult;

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

    let conn = pool.get().await?;

    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id,
        None => return Err("Guild match failed.".into()),
    };

    let mut quotes: Vec<(String, String)> = vec![];

    if args.message().len() != 0 {
        for row in &conn
            .query(
                "SELECT * FROM quote WHERE guild_id = $1 AND LOWER(name) LIKE $2",
                &[
                    &i64::from(guild_id),
                    &format!("%{}%", &args.message().to_lowercase()),
                ],
            )
            .await?
        {
            let url: String = row.get("url");
            let name: String = row.get("name");

            quotes.push((url, name));
        }
    } else {
        for row in &conn
            .query(
                "SELECT * FROM quote WHERE guild_id = $1",
                &[&i64::from(guild_id)],
            )
            .await?
        {
            let url: String = row.get("url");
            let name: String = row.get("name");
            quotes.push((url, name));
        }
    }

    let quote = match quotes.choose(&mut rand::thread_rng()) {
        Some(x) => x,
        None => return Err("Failed to pick wisdom.".into()),
    };

    let guild = msg.guild(&ctx.cache).await.unwrap();

    //let _ = msg.channel_id.say(&ctx.http, q).await;

    let manager = songbird::get(ctx)
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    let channel_id = guild
        .voice_states
        .get(&msg.author.id)
        .and_then(|voice_state| voice_state.channel_id);

    let connect_to = match channel_id {
        Some(channel) => channel,
        None => {
            check_msg(msg.reply(ctx, "Not in a voice channel").await);

            return Ok(());
        }
    };

    let handler = manager.join(guild_id, connect_to).await;

    let source = match songbird::ytdl(&quote.0).await {
        Ok(source) => source,
        Err(why) => {
            println!("Err starting source: {:?}", why);

            check_msg(msg.channel_id.say(&ctx.http, "Error sourcing ffmpeg").await);

            return Ok(());
        }
    };

    let t = handler.0.lock().await.play_source(source);

    let tracks_lock = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Tracks>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    {
        let mut tracks = tracks_lock.lock().await;
        tracks.insert(guild.id.0, t);
    }

    check_msg(msg.channel_id.say(&ctx.http, &quote.1).await);

    Ok(())
}

fn check_msg(result: SerenityResult<Message>) {
    if let Err(why) = result {
        println!("Error sending message: {:?}", why);
    }
}
