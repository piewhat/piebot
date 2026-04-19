use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::{OptionExt, ResultExt};
use std::sync::Arc;
use twilight_lavalink::model::outgoing::Stop;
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

    // Sending stop will trigger TrackEnd event with reason Stopped,
    // which the event handler uses to play the next track in the queue.
    player
        .send(Stop::new(guild_id))
        .or_raise(|| AppError::new(ErrorKind::Lavalink, "Failed to send skip command"))?;

    let response_data = InteractionResponseDataBuilder::new()
        .content("Skipped")
        .build();

    let response = InteractionResponse {
        kind: InteractionResponseType::ChannelMessageWithSource,
        data: Some(response_data),
    };

    ctx.http
        .interaction(interaction.application_id)
        .create_response(interaction.id, &interaction.token, &response)
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send skip response"))?;

    Ok(())
}
