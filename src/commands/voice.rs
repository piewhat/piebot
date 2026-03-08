use std::{sync::Arc, time::Duration};

use crate::{Context, Error};
use futures::{Stream, StreamExt};
use poise::{CreateReply, Modal, serenity_prelude::*};
use songbird::input::YoutubeDl;
use songbird::tracks::{PlayMode, TrackHandle};

async fn register_direct_track(ctx: &Context<'_>, guild_id: GuildId, handle: TrackHandle) {
    let direct_tracks = Arc::clone(&ctx.data().direct_tracks);
    let mut direct_tracks = direct_tracks.write().await;
    direct_tracks
        .entry(guild_id.get())
        .or_default()
        .push(handle);
}

async fn clear_direct_tracks(ctx: &Context<'_>, guild_id: GuildId) {
    let direct_tracks = Arc::clone(&ctx.data().direct_tracks);
    let mut direct_tracks = direct_tracks.write().await;
    direct_tracks.remove(&guild_id.get());
}

#[poise::command(
    slash_command,
    description_localized("en-US", "Play any url"),
    guild_only
)]
pub async fn p(
    ctx: Context<'_>,
    #[description = "Youtube search or URL"] query: String,
) -> Result<(), Error> {
    let http_client = ctx.data().http_client.clone();

    let (guild_id, channel_id) = {
        let guild = ctx.guild().unwrap();
        let channel_id = guild
            .voice_states
            .get(&ctx.author().id)
            .and_then(|voice_state| voice_state.channel_id);

        (guild.id, channel_id)
    };

    let connect_to = match channel_id {
        Some(channel) => channel,
        None => {
            return Ok(());
        }
    };

    let manager = songbird::get(ctx.serenity_context())
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    if let Ok(handler_lock) = manager.join(guild_id, connect_to).await {
        let mut handler = handler_lock.lock().await;

        let src = if !query.starts_with("http") {
            YoutubeDl::new_search(http_client, query.clone())
        } else {
            YoutubeDl::new(http_client, query.clone())
        };
        let handle = handler.play_input(src.into());
        register_direct_track(&ctx, guild_id, handle).await;

        ctx.say(query).await?;
    }

    Ok(())
}

#[poise::command(
    slash_command,
    description_localized("en-US", "Queue any playable url"),
    guild_only
)]
pub async fn pq(
    ctx: Context<'_>,
    #[description = "Youtube search or URL"] query: String,
) -> Result<(), Error> {
    let http_client = ctx.data().http_client.clone();

    let (guild_id, channel_id) = {
        let guild = ctx.guild().unwrap();
        let channel_id = guild
            .voice_states
            .get(&ctx.author().id)
            .and_then(|voice_state| voice_state.channel_id);

        (guild.id, channel_id)
    };

    let connect_to = match channel_id {
        Some(channel) => channel,
        None => {
            return Ok(());
        }
    };

    let manager = songbird::get(ctx.serenity_context())
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    if let Ok(handler_lock) = manager.join(guild_id, connect_to).await {
        let mut handler = handler_lock.lock().await;

        let src = if !query.starts_with("http") {
            YoutubeDl::new_search(http_client, query.clone())
        } else {
            YoutubeDl::new(http_client, query.clone())
        };
        handler.enqueue_input(src.into()).await;
        ctx.say(format!("Added {} to queue", query)).await?;
    }

    Ok(())
}

#[derive(poise::Modal)]
#[name = "Queue"]
struct QueueModal {
    #[name = "Each line can be a search or link"]
    #[paragraph]
    queue: String,
}

#[poise::command(
    slash_command,
    description_localized("en-US", "Start the queue"),
    guild_only,
    rename = "q",
    subcommands("q_add", "q_skip")
)]
pub async fn queue(_ctx: Context<'_>) -> Result<(), Error> {
    Ok(())
}

#[poise::command(
    slash_command,
    description_localized("en-US", "Add links or Youtube searches"),
    guild_only,
    rename = "add"
)]
pub async fn q_add(ctx: Context<'_>) -> Result<(), Error> {
    let queue = if let Context::Application(ctx) = ctx {
        if let Some(data) = QueueModal::execute(ctx).await? {
            data.queue
        } else {
            return Ok(());
        }
    } else {
        return Ok(());
    };

    let (guild_id, channel_id) = {
        let guild = ctx.guild().unwrap();
        let channel_id = guild
            .voice_states
            .get(&ctx.author().id)
            .and_then(|voice_state| voice_state.channel_id);

        (guild.id, channel_id)
    };

    let connect_to = match channel_id {
        Some(channel) => channel,
        None => {
            return Ok(());
        }
    };

    let manager = songbird::get(ctx.serenity_context())
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    let http_client = ctx.data().http_client.clone();
    if let Ok(handler_lock) = manager.join(guild_id, connect_to).await {
        let mut handler = handler_lock.lock().await;
        let queue_vec = queue.split("\n");
        for q in queue_vec {
            if q.trim().is_empty() {
                continue;
            }

            let http_client = http_client.clone();
            let src = if !q.starts_with("http") {
                YoutubeDl::new_search(http_client, q.to_owned())
            } else {
                YoutubeDl::new(http_client, q.to_owned())
            };
            handler.enqueue_input(src.into()).await;
        }

        ctx.say("Added entries to queue").await?;
    };

    Ok(())
}

#[poise::command(slash_command, guild_only, rename = "skip")]
pub async fn q_skip(ctx: Context<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();

    let manager = songbird::get(ctx.serenity_context())
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    if let Some(handler_lock) = manager.get(guild_id) {
        let handler = handler_lock.lock().await;
        handler.queue().skip()?;
        ctx.reply("Skipped").await?;
    } else {
        ctx.reply("Nothing is playing").await?;
    }

    Ok(())
}

#[poise::command(
    slash_command,
    description_localized("en-US", "Increase the volume of all playing tracks by 1000%"),
    guild_only
)]
pub async fn killme(ctx: Context<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();

    let manager = songbird::get(ctx.serenity_context())
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    let Some(handler_lock) = manager.get(guild_id) else {
        ctx.say("Nothing is playing").await?;
        return Ok(());
    };

    let queued_tracks = {
        let handler = handler_lock.lock().await;
        handler.queue().current_queue()
    };

    let direct_tracks = {
        let direct_tracks = Arc::clone(&ctx.data().direct_tracks);
        let direct_tracks = direct_tracks.read().await;
        direct_tracks
            .get(&guild_id.get())
            .cloned()
            .unwrap_or_default()
    };

    let mut changed = 0_u32;
    for track in queued_tracks {
        let info = track.get_info().await?;
        if matches!(info.playing, PlayMode::Play) {
            track.set_volume(info.volume * 11.0)?;
            changed += 1;
        }
    }

    let mut active_direct_tracks = Vec::new();
    for track in direct_tracks {
        if let Ok(info) = track.get_info().await {
            if !info.playing.is_done() {
                active_direct_tracks.push(track.clone());
            }

            if matches!(info.playing, PlayMode::Play) {
                track.set_volume(info.volume * 11.0)?;
                changed += 1;
            }
        }
    }

    let direct_tracks = Arc::clone(&ctx.data().direct_tracks);
    let mut direct_tracks = direct_tracks.write().await;
    if active_direct_tracks.is_empty() {
        direct_tracks.remove(&guild_id.get());
    } else {
        direct_tracks.insert(guild_id.get(), active_direct_tracks);
    }

    if changed == 0 {
        ctx.say("Nothing is playing").await?;
    } else {
        ctx.say(format!("Increased volume for {changed} track(s) by 1000%"))
            .await?;
    }

    Ok(())
}

#[poise::command(
    slash_command,
    description_localized("en-US", "Play audio files"),
    guild_only
)]
pub async fn pfile(ctx: Context<'_>, file: Attachment) -> Result<(), Error> {
    let http_client = ctx.data().http_client.clone();
    let src = YoutubeDl::new(http_client, file.url);

    let (guild_id, channel_id) = {
        let guild = ctx.guild().unwrap();
        let channel_id = guild
            .voice_states
            .get(&ctx.author().id)
            .and_then(|voice_state| voice_state.channel_id);

        (guild.id, channel_id)
    };

    let connect_to = match channel_id {
        Some(channel) => channel,
        None => {
            return Ok(());
        }
    };

    let manager = songbird::get(ctx.serenity_context())
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    if let Ok(handler_lock) = manager.join(guild_id, connect_to).await {
        let mut handler = handler_lock.lock().await;
        let handle = handler.play_input(src.into());
        register_direct_track(&ctx, guild_id, handle).await;
        ctx.say(format!("Playing {}", file.filename)).await?;
    }

    Ok(())
}

#[poise::command(
    slash_command,
    description_localized("en-US", "Stop playing"),
    guild_only
)]
pub async fn dc(ctx: Context<'_>) -> Result<(), Error> {
    let reply = ctx.say("Attempting to stop").await?;
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context())
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    if let Some(handler_lock) = manager.get(guild_id) {
        let mut handler = handler_lock.lock().await;
        handler.stop();
        clear_direct_tracks(&ctx, guild_id).await;
        reply
            .edit(ctx, CreateReply::default().content("Stopped"))
            .await?;
    } else {
        reply
            .edit(ctx, CreateReply::default().content("Failed to stop"))
            .await?;
    }

    Ok(())
}

#[poise::command(
    slash_command,
    description_localized("en-US", "Leave the channel"),
    guild_only
)]
pub async fn leave(ctx: Context<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();

    let manager = songbird::get(ctx.serenity_context())
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();

    manager.remove(guild_id).await?;
    clear_direct_tracks(&ctx, guild_id).await;
    ctx.say("Goodbye").await?;

    Ok(())
}

pub async fn autocomplete_quote<'a>(
    ctx: Context<'_>,
    partial: &'a str,
) -> impl Stream<Item = String> + 'a {
    let guild_id = ctx.guild_id().unwrap();
    let quotes = Arc::clone(&ctx.data().quotes);
    let quotes = quotes.read().await;
    let quotes = quotes.get(&guild_id.get()).map_or(vec![], |x| x.to_owned());

    futures::stream::iter(quotes).filter(move |name| {
        futures::future::ready(name.to_lowercase().contains(&partial.to_lowercase()))
    })
}

#[poise::command(
    slash_command,
    description_localized("en-US", "Play a quote"),
    guild_only
)]
pub async fn quote(
    ctx: Context<'_>,
    #[autocomplete = "autocomplete_quote"] quote: Option<String>,
) -> Result<(), Error> {
    let pool = ctx.data().pool.clone();
    let guild_id = ctx.guild_id().unwrap();

    ctx.defer().await?;

    let quote = if let Some(quote) = quote {
        sqlx::query!(
            "SELECT user_id, name, url, time FROM quote WHERE guild_id = $1 AND LOWER(name) LIKE $2 LIMIT 1",
            &i64::from(guild_id),
            format!("%{}%", &quote).to_lowercase(),
        )
        .map(|r| (r.user_id, r.name, r.url, r.time))
        .fetch_optional(&pool)
        .await?
    } else {
        sqlx::query!(
            "SELECT user_id, name, url, time FROM quote WHERE guild_id = $1 ORDER BY RANDOM () LIMIT 1",
            &i64::from(guild_id),
        )
        .map(|r| (r.user_id, r.name, r.url, r.time))
        .fetch_optional(&pool)
        .await?
    };

    let quote = if let Some(quote) = quote {
        quote
    } else {
        ctx.say("I can't find that one").await?;
        return Ok(());
    };

    let (user_id, name, url, time) = quote;

    let source = songbird::input::File::new(format!("./data/quotes/{}", &url)).into();
    let (guild_id, channel_id) = {
        let guild = ctx.guild().unwrap();
        let channel_id = guild
            .voice_states
            .get(&ctx.author().id)
            .and_then(|voice_state| voice_state.channel_id);

        (guild.id, channel_id)
    };

    let connect_to = match channel_id {
        Some(channel) => channel,
        None => {
            return Ok(());
        }
    };

    let manager = songbird::get(ctx.serenity_context())
        .await
        .expect("Songbird Voice client placed in at initialisation.")
        .clone();
    {
        if let Ok(handler_lock) = manager.join(guild_id, connect_to).await {
            let mut handler = handler_lock.lock().await;
            let handle = handler.play_input(source);
            register_direct_track(&ctx, guild_id, handle).await;
        }
    }

    let user = ctx.http().get_user((user_id as u64).into()).await?;
    let uuid_info = ctx.id();
    let reply = {
        let button = CreateButton::new(uuid_info.to_string())
            .label("Info")
            .style(ButtonStyle::Primary);
        let row = CreateActionRow::Buttons(vec![button]);

        poise::CreateReply::default()
            .content(name)
            .components(vec![row])
    };

    let message = ctx.send(reply).await?;
    let mut message = message.into_message().await?;
    if user_id == 0 {
        return Ok(());
    }

    let embed = CreateEmbed::new()
        .title(format!("Added by {}", user.name))
        .timestamp(
            Timestamp::from_unix_timestamp(time.unwrap_or_default().and_utc().timestamp())
                .unwrap_or_else(|_| Timestamp::now()),
        );

    let interaction = match message
        .await_component_interaction(&ctx.serenity_context().shard)
        .timeout(Duration::from_secs(120))
        .await
    {
        Some(x) => x,
        None => {
            return Ok(());
        }
    };

    let button = CreateButton::new(uuid_info.to_string())
        .label("Info")
        .style(ButtonStyle::Primary)
        .disabled(true);
    let row = CreateActionRow::Buttons(vec![button]);

    message
        .edit(&ctx, EditMessage::new().components(vec![row]))
        .await?;

    interaction
        .create_response(
            &ctx,
            CreateInteractionResponse::UpdateMessage(
                CreateInteractionResponseMessage::default().embed(embed),
            ),
        )
        .await?;

    Ok(())
}
