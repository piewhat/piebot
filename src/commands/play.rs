use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::{OptionExt, ResultExt};
use std::sync::Arc;
use twilight_lavalink::http::{LoadResultData, LoadedTracks};
use twilight_lavalink::model::outgoing::Play;
use twilight_model::application::interaction::application_command::CommandOptionValue;
use twilight_model::application::interaction::{Interaction, InteractionData};
use twilight_model::gateway::payload::outgoing::UpdateVoiceState;
use twilight_model::http::interaction::{InteractionResponse, InteractionResponseType};
use twilight_util::builder::InteractionResponseDataBuilder;

pub async fn handle(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let data = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data,
        _ => return Ok(()),
    };

    let guild_id = match interaction.guild_id {
        Some(id) => id,
        None => {
            return ctx
                .handle_error(&interaction, "Command can only be used in a guild")
                .await;
        }
    };

    let query_opt = data.options.iter().find_map(|opt| {
        if let CommandOptionValue::String(s) = &opt.value {
            Some(s)
        } else {
            None
        }
    });

    let attachment_opt = data.options.iter().find_map(|opt| {
        if let CommandOptionValue::Attachment(id) = opt.value {
            data.resolved.as_ref().and_then(|r| r.attachments.get(&id))
        } else {
            None
        }
    });

    let final_query = if let Some(attachment) = attachment_opt {
        attachment.url.clone()
    } else if let Some(q) = query_opt {
        if q.starts_with("http://") || q.starts_with("https://") {
            q.to_string()
        } else {
            format!("ytsearch:{}", q)
        }
    } else {
        return ctx
            .handle_error(
                &interaction,
                "You must provide either a search query or an audio file",
            )
            .await;
    };

    let node = ctx.lavalink.best().await.or_raise(|| {
        AppError::new(
            ErrorKind::Lavalink,
            "No music nodes are currently available",
        )
    })?;

    let request = twilight_lavalink::http::load_track(
        node.config().address,
        &final_query,
        &node.config().authorization,
    )
    .or_raise(|| AppError::new(ErrorKind::Lavalink, "Failed to create Lavalink request"))?;

    let scheme = if node.config().enable_tls {
        "https"
    } else {
        "http"
    };
    let url = format!(
        "{}://{}{}",
        scheme,
        node.config().address,
        request
            .uri()
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or("")
    );

    let response = ctx
        .reqwest
        .get(url)
        .header("Authorization", &node.config().authorization)
        .send()
        .await
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "Failed to communicate with Lavalink"))?;

    let bytes = response
        .bytes()
        .await
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "Failed to read Lavalink response"))?;

    let loaded = serde_json::from_slice::<LoadedTracks>(&bytes)
        .or_raise(|| AppError::new(ErrorKind::Internal, "Failed to parse Lavalink response"))?;

    let track = match loaded.data {
        LoadResultData::Track(track) => track,
        LoadResultData::Search(tracks) if !tracks.is_empty() => tracks[0].clone(),
        LoadResultData::Playlist(playlist) if !playlist.tracks.is_empty() => {
            playlist.tracks[0].clone()
        }
        LoadResultData::Error(exception) => {
            let is_age_restricted = exception
                .message
                .as_ref()
                .map(|m| m.to_lowercase().contains("requires login"))
                .unwrap_or(false)
                || exception.cause.to_lowercase().contains("requires login");

            let err_msg = if is_age_restricted {
                "This video requires login and cannot be played."
            } else {
                "No tracks found for your query"
            };
            return ctx.handle_error(&interaction, err_msg).await;
        }
        _ => {
            return ctx
                .handle_error(&interaction, "No tracks found for your query")
                .await;
        }
    };

    let user_id = interaction
        .member
        .as_ref()
        .and_then(|m| m.user.as_ref())
        .map(|u| u.id)
        .or_else(|| interaction.user.as_ref().map(|u| u.id))
        .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Failed to get user ID"))?;

    let channel_id = ctx
        .cache
        .voice_state(user_id, guild_id)
        .map(|vs| vs.channel_id());

    let channel_id = match channel_id {
        Some(id) => id,
        None => exn::bail!(AppError::new(
            ErrorKind::Discord,
            "You must be in a voice channel to use this command"
        )),
    };

    let gateway = ctx
        .gateway
        .get()
        .ok_or_raise(|| AppError::new(ErrorKind::Internal, "Gateway sender not initialized"))?;
    gateway
        .command(&UpdateVoiceState::new(
            guild_id,
            Some(channel_id),
            false,
            false,
        ))
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send join command to gateway"))?;

    let player = ctx
        .lavalink
        .player(guild_id)
        .await
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "Failed to get player for guild"))?;

    let mut queue = ctx.queues.entry(guild_id).or_default();
    queue.push_back(track.clone());

    let content = if queue.len() == 1 {
        let play_event = Play::new(guild_id, track.encoded, None, None, true);
        player.send(play_event).or_raise(|| {
            AppError::new(
                ErrorKind::Lavalink,
                "Failed to send play command to Lavalink",
            )
        })?;
        format!("Now playing: **{}**", track.info.title)
    } else {
        format!("Added to queue: **{}**", track.info.title)
    };

    let response_data = InteractionResponseDataBuilder::new()
        .content(content)
        .build();

    let response = InteractionResponse {
        kind: InteractionResponseType::ChannelMessageWithSource,
        data: Some(response_data),
    };

    ctx.http
        .interaction(interaction.application_id)
        .create_response(interaction.id, &interaction.token, &response)
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send play response"))?;

    Ok(())
}
