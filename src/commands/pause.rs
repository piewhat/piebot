use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::{OptionExt, ResultExt};
use std::sync::Arc;
use twilight_lavalink::model::outgoing::Pause;
use twilight_model::application::interaction::Interaction;
use twilight_model::http::interaction::{InteractionResponse, InteractionResponseType};
use twilight_util::builder::InteractionResponseDataBuilder;

pub async fn handle(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let guild_id = interaction
        .guild_id
        .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Command can only be used in a guild"))?;
    let player = ctx
        .lavalink
        .player(guild_id)
        .await
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "Player not found for this guild"))?;

    let new_paused = !player.paused();
    player
        .send(Pause::new(guild_id, new_paused))
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "Failed to send pause command"))?;

    let content = if new_paused {
        "Music paused."
    } else {
        "Music resumed."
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
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send pause response"))?;

    Ok(())
}
