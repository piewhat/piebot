//! The `!join`, `!leave`, `!play`, `!skip`, `!stop`, and `!queue` commands.
//!
//! `!join <#123>` / `!join 123` resolves the target (via
//! [`parse_channel_target`], which also accepts a `<#id>` mention), validates
//! with `GetChannel` that it is a voice channel in this guild, then asks the
//! [`VoiceSessionManager`] supervisor to drive the handshake (gateway op 4 →
//! `VOICE_SERVER_UPDATE` grant → LiveKit connect). With no target the caller's
//! current voice channel is resolved from the voice-state registry (tracked
//! from `VOICE_STATE_UPDATE` events and the `GUILD_CREATE` snapshot).
//!
//! `!play <query|url>` resolves the query through the NodeLink music server
//! and starts playback (or queues behind the current track); `!skip` and
//! `!stop` drive the queue; `!queue` lists it. `!leave` asks the supervisor
//! to disconnect from the guild's voice channel.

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
    let user_id = message.author.load().id;

    // Resolve the target: an explicit channel mention/ID, or — when nothing
    // was given — the voice channel the caller is in right now.
    let channel_id = match target {
        Some(target) => {
            let Some(id) = parse_channel_target(&target) else {
                let msg = format!(
                    "I could not read `{target}` as a channel. Use a channel mention (`<#123>`) \
                     or a channel ID."
                );
                crate::error::fluxer(message.reply(fluxer, msg).await)?;
                return Ok(());
            };
            Id::<ChannelMarker>::from(id)
        }
        None => match ctx.services.voice_states.channel_of(user_id) {
            Some(location) if location.guild_id == guild_id => location.channel_id,
            _ => {
                let msg = format!(
                    "I do not see you in a voice channel here. Join one, then run `{}join` \
                     again — or name a channel: `{}join <#voice-channel>`.",
                    ctx.config.prefix, ctx.config.prefix
                );
                crate::error::fluxer(message.reply(fluxer, msg).await)?;
                return Ok(());
            }
        },
    };

    // Validate the channel: it must exist and be a voice channel in this guild.
    let channel = fluxer
        .get_http_client()
        .execute(GetChannel { channel_id })
        .await
        .or_raise(|| AppError::internal(format!("Failed to fetch channel <#{channel_id}>")))?;

    if channel.r#type != ChannelType::GuildVoice || channel.guild_id != Some(guild_id) {
        let msg = format!("<#{channel_id}> is not a voice channel in this server.");
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    }

    let reply = ctx.services.voice.join(guild_id, channel_id, user_id).await;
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

/// Handles `!play <query>`.
pub async fn handle_play(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    query: String,
) -> Result<()> {
    if query.trim().is_empty() {
        let msg = format!(
            "What should I play? `{}play <song, playlist, or URL>`.",
            ctx.config.prefix
        );
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    }

    let reply = ctx.services.voice.play(guild_id, query).await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// Handles `!skip`.
pub async fn handle_skip(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    let reply = ctx.services.voice.skip(guild_id).await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// Handles `!stop`.
pub async fn handle_stop(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    let reply = ctx.services.voice.stop(guild_id).await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// Handles `!queue`.
pub async fn handle_queue(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    let reply = ctx.services.voice.queue(guild_id).await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}
