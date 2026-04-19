use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::{OptionExt, ResultExt};
use std::sync::Arc;
use twilight_lavalink::model::outgoing::Destroy;
use twilight_model::application::interaction::Interaction;
use twilight_model::gateway::payload::outgoing::update_voice_state::UpdateVoiceState;
use twilight_model::http::interaction::{InteractionResponse, InteractionResponseType};
use twilight_util::builder::InteractionResponseDataBuilder;

pub async fn handle(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let guild_id = interaction
        .guild_id
        .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Command can only be used in a guild"))?;

    let sender = ctx
        .gateway
        .get()
        .ok_or_raise(|| AppError::new(ErrorKind::Internal, "Gateway sender not initialized"))?;

    sender
        .command(&UpdateVoiceState::new(guild_id, None, false, false))
        .or_raise(|| {
            AppError::new(
                ErrorKind::Discord,
                "Failed to send leave command to gateway",
            )
        })?;

    if let Ok(player) = ctx.lavalink.player(guild_id).await {
        player.send(Destroy::new(guild_id)).or_raise(|| {
            AppError::new(
                ErrorKind::Lavalink,
                "Failed to send destroy command to Lavalink",
            )
        })?;
    }

    // Clear the queue so the event handler doesn't play the next track.
    ctx.queues.remove(&guild_id);

    let response_data = InteractionResponseDataBuilder::new()
        .content("Disconnected from voice channel")
        .build();

    let response = InteractionResponse {
        kind: InteractionResponseType::ChannelMessageWithSource,
        data: Some(response_data),
    };

    ctx.http
        .interaction(interaction.application_id)
        .create_response(interaction.id, &interaction.token, &response)
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send leave response"))?;

    Ok(())
}
