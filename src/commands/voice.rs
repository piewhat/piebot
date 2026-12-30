//! The `!join`, `!leave`, `!play`, `!skip`, `!stop`, and `!queue` commands.
//!
//! `!join <#123>` / `!join 123` / `!join Music` resolves the target (a
//! channel mention, ID, or voice-channel name via [`resolve_channel_name`]),
//! validates with `GetChannel` that it is a voice channel in this guild, then
//! asks the [`VoiceSessionManager`] supervisor to drive the handshake
//! (gateway op 4 → `VOICE_SERVER_UPDATE` grant → LiveKit connect). With no
//! target the caller's current voice channel is resolved from the voice-state
//! registry (tracked from `VOICE_STATE_UPDATE` events and the `GUILD_CREATE`
//! snapshot).
//!
//! `!play <query|url>` resolves the query through the Lavalink music server
//! and starts playback (or queues behind the current track), auto-joining the
//! author's voice channel when the bot is not connected; `!skip` and `!stop`
//! drive the queue; `!queue` lists it. `!leave` asks the supervisor to
//! disconnect from the guild's voice channel.

use fluxer_neptunium::{
    cache::CachedMessage,
    http::endpoints::{channel::GetChannel, guild::ListGuildChannels},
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
    voice::target::{ChannelNameResolution, parse_channel_target, resolve_channel_name},
};

/// How many voice-channel names to list in a "did you mean" hint.
const CHANNEL_HINT_LIMIT: usize = 5;

/// Renders a list of channel names as comma-separated backticked names.
fn format_channel_names(names: &[String]) -> String {
    names
        .iter()
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Resolves a `!join <name>` target against the guild's voice channels,
/// listing them from the API.
async fn resolve_named_voice_channel(
    fluxer: &Context,
    guild_id: Id<GuildMarker>,
    target: &str,
) -> Result<ChannelNameResolution> {
    let channels = fluxer
        .get_http_client()
        .execute(ListGuildChannels { guild_id })
        .await
        .or_raise(|| {
            AppError::internal(format!("Failed to list the channels of guild {guild_id}"))
        })?;

    // Only voice channels are joinable targets; text channels with the same
    // name are skipped so they cannot shadow (or be chosen as) a target.
    let voice_channels: Vec<(u64, String)> = channels
        .iter()
        .filter(|channel| channel.r#type == ChannelType::GuildVoice)
        .filter_map(|channel| {
            channel
                .name
                .as_ref()
                .map(|name| (u64::from(channel.id), name.clone()))
        })
        .collect();

    Ok(resolve_channel_name(
        target,
        &voice_channels,
        CHANNEL_HINT_LIMIT,
    ))
}

/// Handles `!join [target]`.
pub async fn handle_join(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    target: Option<String>,
) -> Result<()> {
    let user_id = message.author.load().id;

    // Resolve the target: an explicit channel mention/ID, a voice-channel
    // name, or — when nothing was given — the caller's current voice channel.
    let channel_id = match target {
        Some(target) => {
            if let Some(id) = parse_channel_target(&target) {
                Id::<ChannelMarker>::from(id)
            } else {
                match resolve_named_voice_channel(fluxer, guild_id, &target).await? {
                    ChannelNameResolution::Found(id) => Id::<ChannelMarker>::from(id),
                    ChannelNameResolution::Ambiguous(names) => {
                        let msg = format!(
                            "`{target}` matches several voice channels: {}. Be more specific, \
                             or use a channel mention (`<#123>`).",
                            format_channel_names(&names)
                        );
                        crate::error::fluxer(message.reply(fluxer, msg).await)?;
                        return Ok(());
                    }
                    ChannelNameResolution::NotFound(names) => {
                        let hint = if names.is_empty() {
                            String::new()
                        } else {
                            format!(" Voice channels here: {}.", format_channel_names(&names))
                        };
                        let msg = format!(
                            "I could not find a voice channel called `{target}`.{hint} Use a \
                             channel mention (`<#123>`) or a channel ID."
                        );
                        crate::error::fluxer(message.reply(fluxer, msg).await)?;
                        return Ok(());
                    }
                }
            }
        }
        None => match ctx.services.voice_states.channel_of(user_id) {
            Some(location) if location.guild_id == guild_id => location.channel_id,
            _ => {
                let msg = format!(
                    "I do not see you in a voice channel here. Join one, then run `{}join` \
                     again — or name a channel: `{}join Music`.",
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

    let reply = ctx
        .services
        .voice
        .join(guild_id, channel_id, user_id, &ctx.config.prefix)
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

    let user_id = message.author.load().id;
    // The author's current voice channel in this guild, if any: used to
    // auto-join when the bot is not connected.
    let author_channel = ctx
        .services
        .voice_states
        .channel_of(user_id)
        .filter(|location| location.guild_id == guild_id)
        .map(|location| location.channel_id);

    let reply = ctx
        .services
        .voice
        .play(guild_id, author_channel, query, &ctx.config.prefix)
        .await;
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
    let reply = ctx.services.voice.skip(guild_id, &ctx.config.prefix).await;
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
    let reply = ctx.services.voice.stop(guild_id, &ctx.config.prefix).await;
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
    let reply = ctx.services.voice.queue(guild_id, &ctx.config.prefix).await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// Handles `!pause`.
pub async fn handle_pause(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    let reply = ctx.services.voice.pause(guild_id, &ctx.config.prefix).await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// Handles `!resume`.
pub async fn handle_resume(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    let reply = ctx
        .services
        .voice
        .resume(guild_id, &ctx.config.prefix)
        .await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// Handles `!restart`.
pub async fn handle_restart(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    let reply = ctx
        .services
        .voice
        .restart(guild_id, &ctx.config.prefix)
        .await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// Handles `!prev`.
pub async fn handle_prev(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    let reply = ctx.services.voice.prev(guild_id, &ctx.config.prefix).await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// Handles `!volume [0-200]`.
pub async fn handle_volume(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: crate::commands::parse::VolumeArgs,
) -> Result<()> {
    use crate::commands::parse::VolumeArgs;
    use crate::voice::VolumeRequest;

    let prefix = &ctx.config.prefix;
    let (request, early_reply) = match args {
        VolumeArgs::Show => (VolumeRequest::Show, None),
        VolumeArgs::Set { percent, clamped } => (VolumeRequest::Set { percent, clamped }, None),
        VolumeArgs::NotANumber { token } => (
            VolumeRequest::Show,
            Some(format!(
                "`{token}` is not a volume. Use `{prefix}volume <0-200>`, e.g. `{prefix}volume 150`."
            )),
        ),
    };
    let reply = match early_reply {
        Some(msg) => msg,
        None => ctx.services.voice.volume(guild_id, request, prefix).await,
    };
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::format_channel_names;

    #[test]
    fn formats_channel_names_escaped_and_comma_separated() {
        let names = vec!["Music".to_string(), "Gaming".to_string()];
        assert_eq!(format_channel_names(&names), "`Music`, `Gaming`");
    }

    #[test]
    fn formats_empty_channel_name_list() {
        assert_eq!(format_channel_names(&[]), "");
    }
}
