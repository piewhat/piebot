//! The `!join` and `!leave` voice commands.
//!
//! `!join <#123>` / `!join 123` resolves the target (via
//! [`parse_channel_target`], which also accepts a `<#id>` mention), validates
//! with `GetChannel` that it is a voice channel in this guild, then asks the
//! [`VoiceSessionManager`] supervisor to drive the handshake (gateway op 4 →
//! `VOICE_SERVER_UPDATE` grant → LiveKit connect → test tone).
//!
//! `!leave` asks the supervisor to disconnect from the guild's voice channel.

use fluxer_neptunium::{
    cache::CachedMessage,
    http::endpoints::channel::GetChannel,
    model::{
        channel::ChannelType,
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker},
        },
    },
    prelude::*,
};

use exn::ResultExt;

use crate::{
    context::BotContext,
    error::{AppError, Result},
    voice::target::parse_channel_target,
};

/// Handles `!join [target]`.
pub async fn handle_join(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    target: Option<String>,
) -> Result<()> {
    let Some(target) = target else {
        // TODO(voice): with no target, join the caller's current voice
        // channel. That needs voice-state tracking (VOICE_STATE_UPDATE
        // events or a guild-with-states fetch); deferred to increment 2.
        let msg = format!(
            "Name a voice channel to join: `{}join <#voice-channel>` or `{}join <voice-channel-id>`.",
            ctx.config.prefix, ctx.config.prefix
        );
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    };

    let Some(channel_id) = parse_channel_target(&target) else {
        let msg = format!(
            "I could not read `{target}` as a channel. Use a channel mention (`<#123>`) \
             or a channel ID."
        );
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    };
    let channel_id = Id::<ChannelMarker>::from(channel_id);

    // Validate the channel: it must exist and be a voice channel in this guild.
    let channel = fluxer
        .get_http_client()
        .execute(GetChannel { channel_id })
        .await
        .or_raise(|| {
            AppError::internal(format!("Failed to fetch channel <#{channel_id}>"))
        })?;

    if channel.r#type != ChannelType::GuildVoice || channel.guild_id != Some(guild_id) {
        let msg = format!("<#{channel_id}> is not a voice channel in this server.");
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    }

    let reply = ctx
        .services
        .voice
        .join(guild_id, channel_id, message.author.load().id)
        .await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// Handles `!leave`.
pub async fn handle_leave(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    let reply = ctx.services.voice.leave(guild_id).await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}