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
//! and starts playback (or queues behind the current track). The caller must
//! be in a voice channel: the bot auto-joins it when not connected, moves to
//! it when connected elsewhere, and plays as-is when already there. A
//! now-playing message with reaction controls is posted in the command's
//! channel and edited in place. `!skip` and `!stop` drive the queue; `!queue`
//! lists it. `!leave` asks the supervisor to disconnect from the guild's voice
//! channel.
//!
//! [`handle_reaction_add`] is the reaction-side handler for the now-playing
//! controls: it forwards a tap to the guild actor (which owns the voice state)
//! and clears the user's reaction afterwards.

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
    context::{BotContext, display_name},
    error::{AppError, Result},
    voice::{
        ReactionOutcome, now_playing,
        target::{ChannelNameResolution, parse_channel_target, resolve_channel_name},
        voice_states::VoiceLocation,
    },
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

/// Resolves the voice channel a `!play` should use for its caller: the caller's
/// current voice channel in this guild. Presence is required — there is no
/// "play into a channel you are not in" — and the error is prefix-aware.
///
/// Pure, so the presence decision is unit-testable without a live session.
/// The session itself decides whether that means auto-join (bot not connected),
/// move (bot connected elsewhere) or play as-is (same channel).
fn play_channel_for(
    location: Option<VoiceLocation>,
    guild_id: Id<GuildMarker>,
    prefix: &str,
) -> std::result::Result<Id<ChannelMarker>, String> {
    match location.filter(|location| location.guild_id == guild_id) {
        Some(location) => Ok(location.channel_id),
        None => Err(format!(
            "I do not see you in a voice channel here. Join one, then run `{prefix}play <query>` — I will join (or move to) your channel and play there."
        )),
    }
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

    let author = message.author.load();
    let user_id = author.id;
    // The presence gate: the caller must be in a voice channel in this guild.
    // The bot joins that channel, moves to it when connected elsewhere, or
    // stays put and plays when already there (all decided by the session).
    let location = ctx.services.voice_states.channel_of(user_id);
    let channel_id = match play_channel_for(location, guild_id, &ctx.config.prefix) {
        Ok(channel_id) => channel_id,
        Err(msg) => {
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            return Ok(());
        }
    };

    let reply = ctx
        .services
        .voice
        .play(
            guild_id,
            Some(channel_id),
            query,
            Some(display_name(&author)),
            Some(message.channel_id),
            &ctx.config.prefix,
        )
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

/// Forwards a reaction-add event to the voice reaction-control surface. This
/// runs on the framework's reaction-event task, not on the guild actor, so it
/// never touches voice state directly: it maps the emoji, checks the event is
/// a guild reaction, asks the guild's actor whether this is a control on its
/// now-playing message ([`VoiceSessionManager::reaction_control`]), and — only
/// when the actor says it handled it — removes the user's reaction so the
/// control can be tapped again.
///
/// The bot's own reactions are ignored (they are the control buttons the bot
/// adds itself; a reaction event for them must not trigger an action). A
/// reaction that is not on a now-playing message is left alone.
pub async fn handle_reaction_add(
    app: &BotContext,
    fluxer: &Context,
    event: &fluxer_neptunium::cached_payload::CachedMessageReactionAdd,
) -> Result<()> {
    // The controls only exist on the now-playing message, which is posted in a
    // guild; a DM reaction has no guild actor and is ignored.
    let Some(guild_id) = event.guild_id else {
        return Ok(());
    };

    // Ignore the bot's own reactions: adding the control emojis to the message
    // fires reaction-add events for the bot, which must not trigger anything.
    if event.user_id == app.config.user_id {
        return Ok(());
    }

    // Cheap pre-filter: an emoji that is not one of the controls can never be a
    // control action, so skip the actor round-trip. The actor re-checks the
    // emoji itself (defence in depth), this just avoids a hop per stray emoji.
    if now_playing::reaction_control(&event.emoji).is_none() {
        return Ok(());
    }

    let outcome = app
        .services
        .voice
        .reaction_control(
            guild_id,
            event.message_id,
            event.channel_id,
            event.user_id,
            event.emoji.clone(),
        )
        .await;
    if outcome == ReactionOutcome::Handled {
        // Clear the tap so the control is reusable. Best effort: a missing
        // permission just leaves the reaction in place.
        now_playing::clear_user_reaction(
            fluxer,
            event.channel_id,
            event.message_id,
            &event.emoji,
            event.user_id,
        )
        .await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{format_channel_names, play_channel_for};
    use crate::voice::voice_states::VoiceLocation;
    use fluxer_neptunium::model::id::{
        Id,
        marker::{ChannelMarker, GuildMarker},
    };

    #[test]
    fn formats_channel_names_escaped_and_comma_separated() {
        let names = vec!["Music".to_string(), "Gaming".to_string()];
        assert_eq!(format_channel_names(&names), "`Music`, `Gaming`");
    }

    #[test]
    fn formats_empty_channel_name_list() {
        assert_eq!(format_channel_names(&[]), "");
    }

    #[test]
    fn play_uses_the_callers_channel_when_present() {
        let guild = Id::<GuildMarker>::new(1);
        let location = VoiceLocation {
            guild_id: guild,
            channel_id: Id::<ChannelMarker>::new(9),
        };
        assert_eq!(
            play_channel_for(Some(location), guild, "!"),
            Ok(Id::<ChannelMarker>::new(9))
        );
    }

    #[test]
    fn play_refuses_a_caller_who_is_not_in_voice() {
        let guild = Id::<GuildMarker>::new(1);
        let denied = play_channel_for(None, guild, "!").expect_err("must refuse");
        assert!(
            denied.contains("not see you in a voice channel"),
            "{denied}"
        );
        assert!(
            denied.contains("`!play"),
            "error should be prefix-aware: {denied}"
        );
    }

    #[test]
    fn play_ignores_a_channel_in_another_guild() {
        let guild = Id::<GuildMarker>::new(1);
        let other = VoiceLocation {
            guild_id: Id::<GuildMarker>::new(2),
            channel_id: Id::<ChannelMarker>::new(9),
        };
        assert!(play_channel_for(Some(other), guild, "!").is_err());
    }
}
