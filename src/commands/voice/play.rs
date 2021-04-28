use std::{env, time::Duration};

use serenity::client::Context;
use serenity::Result as SerenityResult;
use serenity::{
    framework::standard::{macros::command, Args, CommandResult},
    model::channel::Message,
};

use crate::Tracks;

#[command]
#[only_in(guilds)]
#[aliases("p")]
async fn play(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let mut url = match args.clone().single::<String>() {
        Ok(url) => url,
        Err(_) => {
            if msg.attachments.len() == 0 {
                let _ = msg.channel_id.say(
                    &ctx.http,
                    "Must provide a URL to a video or audio or upload a video or audio file.",
                );
                return Ok(());
            }

            msg.attachments[0].url.clone()
        }
    };

    let mut time = 0;

    if !url.starts_with("http") {
        let key = env::var("GOOGLE_API_KEY").expect("Expected a GOOGLE_API_KEY in the environment");
        let endpoint = &format!("https://www.googleapis.com/youtube/v3/search?type=video&q={}&maxResults=1&part=snippet&key={}", args.message(), key);

        let search_results = reqwest::Client::new()
            .get(endpoint)
            .send()
            .await?
            .json::<serde_json::Value>()
            .await?;

        let id = match search_results["items"][0]["id"]["videoId"].as_str() {
            Some(id) => id,
            None => {
                let _ = msg.channel_id.say(&ctx.http, "No results.");
                return Ok(());
            }
        };

        url = format!("https://www.youtube.com/watch?v={}", id);
    }

    if url.contains("youtu.be/") && url.contains("t=") {
        let split_url: Vec<&str> = url.split("t=").collect();
        let start = split_url[1];
        time = start.parse::<u64>()?;
    }

    let guild = msg.guild(&ctx.cache).await.unwrap();
    let guild_id = guild.id;

    let manager = songbird::get(ctx)
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    let handler_lock = match manager.get(guild_id) {
        Some(handler_lock) => handler_lock,
        None => {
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
            handler.0
        }
    };

    let source = match songbird::ytdl(&url).await {
        Ok(source) => source,
        Err(why) => {
            println!("Err starting source: {:?}", why);

            check_msg(msg.channel_id.say(&ctx.http, "Error sourcing ffmpeg").await);

            return Ok(());
        }
    };

    let mut handler = handler_lock.lock().await;
    let t = handler.play_source(source);

    let _ = t.seek_time(Duration::from_secs(time))?;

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

    //check_msg(msg.channel_id.say(&ctx.http, "Playing song").await);

    Ok(())
}

fn check_msg(result: SerenityResult<Message>) {
    if let Err(why) = result {
        println!("Error sending message: {:?}", why);
    }
}
