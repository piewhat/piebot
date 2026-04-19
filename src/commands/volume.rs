use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::ResultExt;
use std::sync::Arc;
use twilight_lavalink::model::outgoing::Volume;
use twilight_model::application::interaction::application_command::CommandOptionValue;
use twilight_model::application::interaction::{Interaction, InteractionData};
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

    let volume_val = data.options.iter().find_map(|opt| {
        if let CommandOptionValue::Integer(v) = opt.value {
            Some(v)
        } else {
            None
        }
    });

    let player = ctx
        .lavalink
        .player(guild_id)
        .await
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "Failed to get player for guild"))?;

    let content = if let Some(vol) = volume_val {
        player.send(Volume::new(guild_id, vol)).or_raise(|| {
            AppError::new(
                ErrorKind::Lavalink,
                "Failed to send volume command to Lavalink",
            )
        })?;
        format!("Volume set to **{}%**", vol)
    } else {
        format!("Current volume: **{}%**", player.volume())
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
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send volume response"))?;

    Ok(())
}
