use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::{OptionExt, ResultExt};
use std::sync::Arc;
use twilight_lavalink::http::LoadResultData;
use twilight_lavalink::model::outgoing::Play;
use twilight_model::application::command::{CommandOptionChoice, CommandOptionChoiceValue};
use twilight_model::application::interaction::application_command::CommandOptionValue;
use twilight_model::application::interaction::{Interaction, InteractionData};
use twilight_model::gateway::payload::outgoing::UpdateVoiceState;
use twilight_model::http::interaction::{
    InteractionResponse, InteractionResponseData, InteractionResponseType,
};

/// Handles the /quote slash command.
pub async fn handle(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    ctx.http
        .interaction(ctx.application_id)
        .create_response(
            interaction.id,
            &interaction.token,
            &InteractionResponse {
                kind: InteractionResponseType::DeferredChannelMessageWithSource,
                data: None,
            },
        )
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to acknowledge interaction"))?;

    let guild_id = match interaction.guild_id {
        Some(id) => id,
        None => {
            return ctx
                .handle_error(&interaction, "Command must be used in a guild")
                .await;
        }
    };

    let data = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data,
        _ => return Ok(()),
    };

    let name_or_url_opt = data
        .options
        .iter()
        .find(|opt| opt.name == "name")
        .and_then(|opt| match &opt.value {
            CommandOptionValue::String(s) => Some(s.as_str()),
            _ => None,
        });

    let quote: Option<(String, String)> = if let Some(input) = name_or_url_opt {
        // Search by URL (for unique identification from autocomplete) or by name (case-insensitive)
        sqlx::query!(
            r#"SELECT name, url FROM "quote" WHERE guild_id = $1 AND (url = $2 OR name ILIKE $2) LIMIT 1"#,
            guild_id.get() as i64,
            input
        )
        .fetch_optional(&ctx.db)
        .await
        .or_raise(|| {
            AppError::new(
                ErrorKind::Internal,
                "Database error while fetching specific quote",
            )
        })?
        .map(|r| (r.name, r.url))
    } else {
        sqlx::query!(
            r#"SELECT name, url FROM "quote" WHERE guild_id = $1 ORDER BY RANDOM() LIMIT 1"#,
            guild_id.get() as i64
        )
        .fetch_optional(&ctx.db)
        .await
        .or_raise(|| {
            AppError::new(
                ErrorKind::Internal,
                "Database error while fetching random quote",
            )
        })?
        .map(|r| (r.name, r.url))
    };

    let (name, filename) = match quote {
        Some(q) => q,
        None => {
            send_error_response(&ctx, &interaction, "No quote found for this guild.").await?;
            return Ok(());
        }
    };

    let user_id = interaction
        .member
        .as_ref()
        .and_then(|m| m.user.as_ref())
        .or(interaction.user.as_ref())
        .map(|u| u.id)
        .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Could not determine user ID"))?;

    let channel_id = ctx
        .cache
        .voice_state(user_id, guild_id)
        .map(|vs| vs.channel_id());

    let channel_id = match channel_id {
        Some(id) => id,
        None => {
            send_error_response(
                &ctx,
                &interaction,
                "You must be in a voice channel to use this command.",
            )
            .await?;
            return Ok(());
        }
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

    let node = ctx
        .lavalink
        .best()
        .await
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "No available Lavalink nodes"))?;

    let file_path = format!("/quotes/{}", urlencoding::encode(&filename));

    let lavalink_url = format!(
        "http://{}/v4/loadtracks?identifier={}",
        node.config().address,
        file_path
    );

    let loaded = ctx
        .reqwest
        .get(&lavalink_url)
        .header("Authorization", &node.config().authorization)
        .send()
        .await
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "Failed to request track from Lavalink"))?
        .json::<twilight_lavalink::http::LoadedTracks>()
        .await
        .or_raise(|| {
            AppError::new(
                ErrorKind::Lavalink,
                "Failed to parse track response from Lavalink",
            )
        })?;

    let track = match loaded.data {
        LoadResultData::Track(t) => t,
        LoadResultData::Playlist(p) if !p.tracks.is_empty() => p.tracks[0].clone(),
        LoadResultData::Search(tracks) if !tracks.is_empty() => tracks[0].clone(),
        _ => {
            send_error_response(
                &ctx,
                &interaction,
                "The quote file could not be loaded by Lavalink.",
            )
            .await?;
            return Ok(());
        }
    };

    let player = ctx.lavalink.player(guild_id).await.or_raise(|| {
        AppError::new(
            ErrorKind::Lavalink,
            "Failed to get or create player for guild",
        )
    })?;

    player
        .send(Play::new(guild_id, track.encoded, None, None, false))
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "Failed to send play command to player"))?;

    ctx.http
        .interaction(ctx.application_id)
        .update_response(&interaction.token)
        .content(Some(&format!("Playing quote: **{}**", name)))
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send command response"))?;

    Ok(())
}

async fn send_error_response(
    ctx: &BotContext,
    interaction: &Interaction,
    message: &str,
) -> Result<()> {
    ctx.http
        .interaction(ctx.application_id)
        .update_response(&interaction.token)
        .content(Some(message))
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send error response"))?;

    Ok(())
}

/// Handles autocomplete suggestions for the /quote command.
pub async fn handle_autocomplete(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let guild_id = interaction.guild_id.ok_or_raise(|| {
        AppError::new(ErrorKind::Discord, "Autocomplete only available in guilds")
    })?;

    let data = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data,
        _ => return Ok(()),
    };

    let focused_option = data
        .options
        .iter()
        .find(|opt| matches!(opt.value, CommandOptionValue::Focused(_, _)));

    let value = focused_option
        .and_then(|opt| {
            if let CommandOptionValue::Focused(val, _) = &opt.value {
                Some(val.as_str())
            } else {
                None
            }
        })
        .unwrap_or("");

    let quotes = sqlx::query!(
        r#"SELECT name, url FROM "quote" WHERE guild_id = $1 AND name ILIKE $2 LIMIT 25"#,
        guild_id.get() as i64,
        format!("{}%", value)
    )
    .fetch_all(&ctx.db)
    .await
    .or_raise(|| {
        AppError::new(
            ErrorKind::Internal,
            "Database error during autocomplete fetch",
        )
    })?;

    let choices = quotes
        .into_iter()
        .map(|q| CommandOptionChoice {
            name: q.name.clone(),
            name_localizations: None,
            value: CommandOptionChoiceValue::String(q.url),
        })
        .collect::<Vec<_>>();

    let response = InteractionResponse {
        kind: InteractionResponseType::ApplicationCommandAutocompleteResult,
        data: Some(InteractionResponseData {
            choices: Some(choices),
            ..Default::default()
        }),
    };

    ctx.http
        .interaction(ctx.application_id)
        .create_response(interaction.id, &interaction.token, &response)
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send autocomplete response"))?;

    Ok(())
}
