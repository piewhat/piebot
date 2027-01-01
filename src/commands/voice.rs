//! The `!join`, `!leave`, `!play`, `!quote`, `!skip`, `!stop`, and `!queue`
//! commands.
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
//! `!play <query|url>` resolves the query through yt-dlp or Spotify
//! and starts playback (or queues behind the current track). The caller must
//! be in a voice channel: the bot auto-joins it when not connected, moves to
//! it when connected elsewhere, and plays as-is when already there. A
//! now-playing message with reaction controls is posted in the command's
//! channel and edited in place. `!skip` and `!stop` drive the queue; `!queue`
//! lists it. `!leave` asks the supervisor to disconnect from the guild's voice
//! channel.
//!
//! `!quote [name]` plays a quote clip (a random one with no argument) over
//! whatever is playing, pausing it and resuming it afterwards; it requires the
//! caller to be in a voice channel and auto-joins the same way `!play` does.
//! `!quote get <name>` uploads the clip file as an attachment and is not
//! gated.
//!
//! **Voice-presence rule.** `!play` and `!quote` require the caller to be in
//! *a* voice channel (the bot joins or moves to them). Every other voice
//! command (`!skip`, `!stop`, `!leave`, `!pause`, `!resume`, `!restart`,
//! `!prev`, `!volume`, `!queue`) requires the caller to be in the **same**
//! voice channel as the bot's live session
//! ([`crate::voice::same_voice_channel`], via [`control_gate`]); when the bot is
//! not connected the session's "Not connected to voice in this server." answer
//! is kept. `!join <target>` requires the caller to be in that target channel
//! ([`join_target_gate`]); no-argument `!join` already resolves to the caller's
//! own channel. There is no admin or permission bypass: the rule is purely
//! voice-channel presence.
//!
//! [`handle_reaction_add`] is the reaction-side handler for the now-playing
//! controls: it forwards a tap to the guild actor (which owns the voice state)
//! and clears the user's reaction afterwards. The reactor must be in the
//! bot's current voice channel ([`crate::voice::same_voice_channel`], checked
//! in the actor where the bot's channel is known); a tap from elsewhere is
//! ignored silently, and its reaction is left in place.

use fluxer_neptunium::{
    cache::CachedMessage,
    http::endpoints::{
        channel::{CreateMessage, CreateMessageBody, GetChannel},
        guild::ListGuildChannels,
    },
    model::{
        channel::{
            ChannelType,
            message::{Message, MessageReference},
        },
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker, UserMarker},
        },
    },
    prelude::*,
};

use exn::ResultExt;

use crate::{
    context::{BotContext, display_name},
    error::{AppError, Result},
    voice::{
        ReactionOutcome,
        now_playing::{self, ControlAction, NowPlayingMessage},
        target::{ChannelNameResolution, parse_channel_target, resolve_channel_name},
        voice_states::VoiceLocation,
        youtube::is_url,
    },
};

/// How many voice-channel names to list in a "did you mean" hint.
const CHANNEL_HINT_LIMIT: usize = 5;

/// The immediate reply for a `!play` whose query is a URL: a URL may be a
/// playlist, which can take a while. The
/// message is edited in place with the final answer (the queued count, or the
/// failure) once the lookup finishes.
pub(crate) const LOADING_PLAYLIST: &str = "Loading playlist…";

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

    // The presence gate: the caller must be in the channel they ask the bot
    // to join (no-arg `!join` already resolved to the caller's channel, so
    // this only ever refuses an explicit target the caller is not in).
    let caller = caller_channel(ctx, user_id, guild_id);
    if let Err(msg) = join_target_gate(caller, channel_id, &ctx.config.prefix) {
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
    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "leave").await? {
        return Ok(());
    }
    let reply = ctx.services.voice.leave(guild_id).await;
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// The caller's current voice channel in `guild_id`, if any.
fn caller_channel(
    ctx: &BotContext,
    user_id: Id<UserMarker>,
    guild_id: Id<GuildMarker>,
) -> Option<Id<ChannelMarker>> {
    ctx.services
        .voice_states
        .channel_of(user_id)
        .filter(|location| location.guild_id == guild_id)
        .map(|location| location.channel_id)
}

/// The voice-presence gate for a playback-control command (`!skip`, `!stop`,
/// `!leave`, `!pause`, `!resume`, `!restart`, `!prev`, `!volume`, `!queue`):
/// when the bot has a live session, the caller must be in the bot's voice
/// channel (the same rule the reactions use, via
/// [`crate::voice::same_voice_channel`]). There is no admin or permission
/// bypass.
///
/// `bot_channel` is `None` when there is no live session: the command is let
/// through so the session itself answers "Not connected to voice in this
/// server." (and `!leave` can still cancel a pending join). Pure, so the
/// decision and its prefix-aware message are unit-testable.
fn control_gate(
    caller_channel: Option<Id<ChannelMarker>>,
    bot_channel: Option<Id<ChannelMarker>>,
    command: &str,
    prefix: &str,
) -> std::result::Result<(), String> {
    let Some(bot_channel) = bot_channel else {
        return Ok(());
    };
    if crate::voice::same_voice_channel(caller_channel, Some(bot_channel)) {
        return Ok(());
    }
    Err(format!(
        "You need to be in the same voice channel as me to use `{prefix}{command}`."
    ))
}

/// Runs [`control_gate`] for a playback-control command, looking up the
/// caller's and the bot's voice channels. On refusal it replies and returns
/// `true` (the command is done); `false` means the command should proceed.
async fn refused_by_presence_gate(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    command: &str,
) -> Result<bool> {
    let user_id = message.author.load().id;
    let bot_channel = ctx.services.voice.current_channel(guild_id).await;
    let caller = caller_channel(ctx, user_id, guild_id);
    match control_gate(caller, bot_channel, command, &ctx.config.prefix) {
        Ok(()) => Ok(false),
        Err(msg) => {
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            Ok(true)
        }
    }
}

/// Whether the caller may ask the bot to join `target_channel` with
/// `!join <target>`: they must be in that channel themselves (no-argument
/// `!join` already joins the caller's channel). Pure; the error is
/// prefix-aware.
fn join_target_gate(
    caller_channel: Option<Id<ChannelMarker>>,
    target_channel: Id<ChannelMarker>,
    prefix: &str,
) -> std::result::Result<(), String> {
    if caller_channel == Some(target_channel) {
        return Ok(());
    }
    Err(format!(
        "You need to be in <#{target_channel}> yourself before I join it — join that channel, then run `{prefix}join` again."
    ))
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
    play_channel_for_command(location, guild_id, &format!("{prefix}play <query>"))
}

/// [`play_channel_for`] for a command that names itself in the refusal: a
/// `!quote` caller is told to run `!quote`, not `!play`. `command` is the
/// fully-prefixed invocation shown in the message.
fn play_channel_for_command(
    location: Option<VoiceLocation>,
    guild_id: Id<GuildMarker>,
    command: &str,
) -> std::result::Result<Id<ChannelMarker>, String> {
    match location.filter(|location| location.guild_id == guild_id) {
        Some(location) => Ok(location.channel_id),
        None => Err(format!(
            "I do not see you in a voice channel here. Join one, then run `{command}` — I will join (or move to) your channel and play there."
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

    // A URL may be a playlist, which can take far longer to resolve than a
    // search: post an immediate "Loading playlist…" reply and edit it in place
    // with the final answer once the lookup finishes. A plain-text query is a
    // single search and keeps the single-reply flow.
    let placeholder = if is_url(&query) {
        Some(crate::error::fluxer(
            message.reply(fluxer, LOADING_PLAYLIST).await,
        )?)
    } else {
        None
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
    match placeholder {
        // The placeholder is edited in place, so the URL flow keeps replying to
        // the command message (an edit cannot carry a message reference).
        Some(placeholder) => {
            crate::error::fluxer(placeholder.edit(fluxer, reply).await)?;
        }
        // A `!play` behind a current track replies to the player message, like
        // the other playback commands; a first play falls back to the command
        // message when there is no player message to reference yet.
        None => {
            send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        }
    }
    Ok(())
}

/// Handles `!quote [name]`: plays a quote clip over whatever is playing, from
/// the caller's voice channel (auto-joining it if the bot is not connected,
/// exactly like `!play`).
///
/// The clip is resolved here, before the actor is entered: the actor has no
/// database handle. A quote clip is always a local file in `QUOTES_DIR`, so
/// nothing is downloaded at play time; a quote with no playable clip answers
/// with a plain one-line reason instead.
///
/// `name` is `None` for a random pick (`!quote`). The random pick reuses the
/// guild quote-name listing and a process-entropy roll rather than a new
/// database query, and falls back to the named path once the name is chosen.
pub async fn handle_quote(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    name: Option<String>,
) -> Result<()> {
    let prefix = &ctx.config.prefix;
    let author = message.author.load();
    let user_id = author.id;
    let guild_i64 = crate::ids::DbId::new(guild_id).as_i64();

    // The presence gate (playback branch only): the caller must be in a voice
    // channel in this guild. The bot joins that channel, moves to it when
    // connected elsewhere, or stays put and plays when already there.
    let location = ctx.services.voice_states.channel_of(user_id);
    let channel_id = match play_channel_for_command(location, guild_id, &format!("{prefix}quote")) {
        Ok(channel_id) => channel_id,
        Err(msg) => {
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            return Ok(());
        }
    };

    // Pick the quote: the named one, or a random name from the guild listing.
    // A name of only whitespace behaves like no name at all.
    let Some(name) = name
        .map(|name| name.trim().to_string())
        .filter(|n| !n.is_empty())
    else {
        return quote_random(ctx, fluxer, message, guild_id, guild_i64, channel_id).await;
    };
    quote_play(ctx, fluxer, message, guild_id, guild_i64, channel_id, &name).await
}

/// Resolves a random quote name from the guild's listing and plays it.
async fn quote_random(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    guild_i64: i64,
    channel_id: Id<ChannelMarker>,
) -> Result<()> {
    let prefix = &ctx.config.prefix;
    let names = crate::commands::browse::list_guild_quotes(&ctx.services.db, guild_i64).await?;
    let Some(name) = pick_random(&names) else {
        let msg = format!(
            "No quotes are saved in this server yet. Add one: `{prefix}add quote <name>` with a sound attached."
        );
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    };
    let name = name.clone();
    quote_play(ctx, fluxer, message, guild_id, guild_i64, channel_id, &name).await
}

/// Looks `name` up, resolves its local clip file, and asks the supervisor to
/// play it.
async fn quote_play(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    guild_i64: i64,
    channel_id: Id<ChannelMarker>,
    name: &str,
) -> Result<()> {
    let row = crate::commands::browse::find_quote(&ctx.services.db, guild_i64, name).await?;
    let Some(row) = row else {
        crate::error::fluxer(message.reply(fluxer, "Quote not found.").await)?;
        return Ok(());
    };

    let quotes = crate::voice::quote::QuotesDir::from_env();
    let clip = match crate::voice::quote::resolve(&quotes, &row.name, &row.url) {
        Ok(path) => path,
        Err(err) => {
            crate::error::fluxer(message.reply(fluxer, err.to_string()).await)?;
            return Ok(());
        }
    };

    let reply = ctx
        .services
        .voice
        .play_quote(
            guild_id,
            row.name.clone(),
            clip,
            Some(channel_id),
            &ctx.config.prefix,
        )
        .await;
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
}

/// Picks one entry at random from `choices` with a process-entropy roll, or
/// `None` when the list is empty.
///
/// `rand` is not a dependency of this crate and one pick per `!quote` needs
/// neither cryptographic quality nor a new dependency: [`RandomState`] is
/// seeded from OS entropy (plus a per-instance counter) and the clock is mixed
/// in, so repeated picks in one process do not repeat a sequence. The same
/// generator the queue shuffle uses.
///
/// [`RandomState`]: std::collections::hash_map::RandomState
fn pick_random<T>(choices: &[T]) -> Option<&T> {
    use std::hash::{BuildHasher, Hasher};

    if choices.is_empty() {
        return None;
    }
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos() as u64);
    hasher.write_u64(nanos);
    let seed = hasher.finish();
    // Rejection sampling so a small bound is not biased by the machine word's
    // width (the same rule as the queue shuffle's generator).
    let bound = choices.len() as u64;
    let limit = u64::MAX - (u64::MAX % bound);
    let mut state = seed;
    loop {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        let value = z ^ (z >> 31);
        if value < limit {
            let index = usize::try_from(value % bound).unwrap_or(0);
            return choices.get(index);
        }
    }
}

/// Sends a playback command's reply, replying **to the now-playing (player)
/// message** when the guild has one: the message carries a message reference
/// to the player message and is posted in the player's channel (a reply
/// reference targets a message in the same channel). That way a user can click
/// the reply to jump back to the player, which moves further up the screen with
/// every message.
///
/// When there is no player message (nothing playing, not connected, or the
/// message was deleted) this falls back to the normal reply to the command
/// message. A referenced send that fails (for example the bot cannot post in
/// the player's channel any more) also falls back to the command-channel reply,
/// so a command is never silently answered with nothing.
pub(crate) async fn send_playback_reply(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    reply: String,
) -> Result<()> {
    send_playback_reply_message(ctx, fluxer, message, guild_id, reply).await?;
    Ok(())
}

/// The message a playback reply was posted as, kept so a caller can edit it in
/// place afterwards (the "Loading playlist…" placeholder). It is either the
/// message threaded onto the player (controls) card or the plain reply to the
/// command message when there was no card to reference.
pub(crate) enum PlaybackReplyMessage {
    /// Posted as a reference to the player message, in the player's channel.
    Threaded(Box<Message>),
    /// Posted as a plain reply to the command message.
    Plain(Cached<CachedMessage>),
}

impl PlaybackReplyMessage {
    /// Replaces this reply's content with `reply` (the in-place edit of the
    /// "Loading playlist…" placeholder).
    pub(crate) async fn edit(self, fluxer: &Context, reply: String) -> Result<()> {
        match self {
            Self::Threaded(message) => {
                crate::error::fluxer((*message).edit(fluxer, reply).await)?;
            }
            Self::Plain(message) => {
                crate::error::fluxer(message.edit(fluxer, reply).await)?;
            }
        }
        Ok(())
    }
}

/// Builds the request that posts `reply` as a reference to `player` (the
/// now-playing/controls message): it goes in the player's channel — a reply
/// reference targets a message in the same channel — with mentions suppressed.
///
/// `None` (no player message: nothing playing, not connected, or the message
/// was deleted) means the reply must instead go through the plain
/// `message.reply(..)` path, so the routing decision lives here and is
/// testable without an HTTP client.
#[must_use]
pub(crate) fn playback_reply_request(
    player: Option<&NowPlayingMessage>,
    reply: &str,
) -> Option<CreateMessage> {
    let player = player?;
    let body = CreateMessageBody::builder()
        .content(reply.to_string())
        .allowed_mentions(crate::mentions::suppressed())
        .message_reference(
            MessageReference::builder()
                .channel_id(player.channel_id)
                .message_id(player.message_id)
                .build(),
        )
        .build();
    Some(
        CreateMessage::builder()
            .channel_id(player.channel_id)
            .message(body)
            .build(),
    )
}

/// Like [`send_playback_reply`], but returns the message it posted so a caller
/// that needs to edit the answer afterwards (the "Loading playlist…"
/// placeholder) can still thread it onto the player card.
pub(crate) async fn send_playback_reply_message(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    reply: String,
) -> Result<PlaybackReplyMessage> {
    let player = ctx.services.voice.now_playing_message(guild_id).await;
    if let Some(request) = playback_reply_request(player.as_ref(), &reply)
        && let Ok(sent) = fluxer.get_http_client().execute(request).await
    {
        return Ok(PlaybackReplyMessage::Threaded(Box::new(sent)));
    }
    let sent = crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(PlaybackReplyMessage::Plain(sent))
}

/// Handles `!skip`.
pub async fn handle_skip(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "skip").await? {
        return Ok(());
    }
    let reply = ctx.services.voice.skip(guild_id, &ctx.config.prefix).await;
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
}

/// Handles `!stop`.
pub async fn handle_stop(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "stop").await? {
        return Ok(());
    }
    let reply = ctx.services.voice.stop(guild_id, &ctx.config.prefix).await;
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
}

/// Handles `!queue`.
pub async fn handle_queue(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "queue").await? {
        return Ok(());
    }
    let reply = ctx.services.voice.queue(guild_id, &ctx.config.prefix).await;
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
}

/// Handles `!pause`.
pub async fn handle_pause(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "pause").await? {
        return Ok(());
    }
    let reply = ctx.services.voice.pause(guild_id, &ctx.config.prefix).await;
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
}

/// Handles `!resume`.
pub async fn handle_resume(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "resume").await? {
        return Ok(());
    }
    let reply = ctx
        .services
        .voice
        .resume(guild_id, &ctx.config.prefix)
        .await;
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
}

/// Handles `!restart`.
pub async fn handle_restart(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "restart").await? {
        return Ok(());
    }
    let reply = ctx
        .services
        .voice
        .restart(guild_id, &ctx.config.prefix)
        .await;
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
}

/// Handles `!prev`.
pub async fn handle_prev(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "prev").await? {
        return Ok(());
    }
    let reply = ctx.services.voice.prev(guild_id, &ctx.config.prefix).await;
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
}

/// Handles `!player`: posts a fresh now-playing message (with its reaction
/// controls) in the channel the command was run in and deletes the previous
/// card, so the controls are back within reach after the card scrolled up.
/// Playback is untouched: the same track keeps playing.
///
/// The card is the command's output, so a successful repost posts nothing
/// else: the actor answers with an empty reply, which is dropped here. Error
/// answers (not connected, nothing playing, a failed repost) are still posted.
pub async fn handle_player(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<()> {
    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "player").await? {
        return Ok(());
    }
    let reply = ctx
        .services
        .voice
        .repost_player(guild_id, message.channel_id, &ctx.config.prefix)
        .await;
    let Some(reply) = player_reply_to_post(reply) else {
        return Ok(());
    };
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
}

/// The text `!player` should post for the actor's `reply`. The reposted card
/// is the command's output, so the actor's success answer is empty and posts
/// nothing; anything else is an error (not connected, nothing playing, a
/// supervisor failure) the user has to see. Pure so the decision is testable.
fn player_reply_to_post(reply: String) -> Option<String> {
    (!reply.is_empty()).then_some(reply)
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

    if refused_by_presence_gate(ctx, fluxer, message, guild_id, "volume").await? {
        return Ok(());
    }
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
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await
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

    // Cheap pre-filter: an emoji that is not one of the controls (or a hidden
    // easter egg like 💥) can never be a control action, so skip the actor
    // round-trip. The actor re-checks the emoji itself (defence in depth), this
    // just avoids a hop per stray emoji.
    if now_playing::reaction_action(&event.emoji).is_none() {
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
            caller_channel(app, event.user_id, guild_id),
            event.emoji.clone(),
        )
        .await;
    if outcome == ReactionOutcome::Handled {
        // Clear the tap so the control is reusable. Best effort: a missing
        // permission just leaves the reaction in place. A `HandledKept`
        // (the 💥 easter egg) stays on the message on purpose.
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

/// Handles a reaction being removed: when the removed reaction is the 💥
/// easter egg and it was on the guild's current now-playing message, the
/// remaining 💥 reactions are counted from a fresh fetch of the message and the
/// actor is told; when none are left the burst ends and the volume goes back
/// to the guild's `!volume` setting. A removal from a user outside the bot's
/// voice channel is ignored (the same voice-presence rule the add path
/// applies). Any other emoji or message is ignored without a request.
pub async fn handle_reaction_remove(
    app: &BotContext,
    fluxer: &Context,
    event: &fluxer_neptunium::cached_payload::CachedMessageReactionRemove,
) -> Result<()> {
    let Some(guild_id) = event.guild_id else {
        return Ok(());
    };
    // The bot's own reaction removals (it never adds 💥, but stay symmetric
    // with the add path) must not trigger anything.
    if event.user_id == app.config.user_id {
        return Ok(());
    }
    // Only the 💥 easter egg has a removal side effect: the controls are
    // cleared by the bot after a tap, and the burst is the only reaction whose
    // presence has to be tracked.
    if now_playing::easter_egg_control(&event.emoji) != Some(ControlAction::Blast) {
        return Ok(());
    }
    // Only the guild's current now-playing message can carry a burst: ask the
    // actor before touching the API, so a stray 💥 elsewhere costs one hop and
    // never a fetch of an unrelated message.
    let Some(current) = app.services.voice.now_playing_message(guild_id).await else {
        return Ok(());
    };
    if current.message_id != event.message_id || current.channel_id != event.channel_id {
        return Ok(());
    }
    let reactor_channel = caller_channel(app, event.user_id, guild_id);
    // The voice-presence gate, checked before any HTTP call: a remover outside
    // the bot's voice channel cannot end a burst (the same rule the add path
    // applies in the actor).
    if !crate::voice::same_voice_channel(
        reactor_channel,
        app.services.voice.current_channel(guild_id).await,
    ) {
        return Ok(());
    }

    // Count the 💥 reactions still on the message from a fresh fetch: the event
    // carries no counts.
    let message = fluxer
        .get_http_client()
        .execute(fluxer_neptunium::http::endpoints::channel::FetchMessage {
            channel_id: event.channel_id,
            message_id: event.message_id,
        })
        .await;
    let Ok(message) = message else {
        return Ok(());
    };
    let remaining = blast_reactions(message.reactions.as_deref());
    app.services.voice.blast_removed(
        guild_id,
        event.message_id,
        event.channel_id,
        event.user_id,
        reactor_channel,
        remaining,
    );
    Ok(())
}

/// How many 💥 reactions a message's reaction list still carries, summing every
/// matching entry's count (unicode emoji may be reported with or without a
/// variant selector). Custom emoji never match. Pure so the counting rule is
/// unit-testable.
fn blast_reactions(
    reactions: Option<&[fluxer_neptunium::model::channel::message::MessageReaction]>,
) -> u32 {
    reactions
        .unwrap_or_default()
        .iter()
        .filter(|reaction| {
            reaction.emoji.id.is_none()
                && reaction.emoji.name.trim_end_matches('\u{fe0f}') == now_playing::BLAST_EMOJI
        })
        .map(|reaction| reaction.count)
        .sum()
}

#[cfg(test)]
mod tests {
    use super::{
        control_gate, format_channel_names, join_target_gate, pick_random, play_channel_for,
        playback_reply_request, player_reply_to_post,
    };
    use crate::voice::now_playing::NowPlayingMessage;
    use crate::voice::same_voice_channel;
    use crate::voice::voice_states::VoiceLocation;
    use fluxer_neptunium::model::id::{
        Id,
        marker::{ChannelMarker, GuildMarker, MessageMarker},
    };

    fn channel(id: u64) -> Id<ChannelMarker> {
        Id::<ChannelMarker>::new(id)
    }

    #[test]
    fn playback_reply_threads_onto_the_player_message() {
        // With a now-playing card the reply is a reference to it and is posted
        // in the card's channel (a reply reference needs the same channel).
        let player = NowPlayingMessage {
            channel_id: channel(7),
            message_id: Id::<MessageMarker>::new(42),
        };
        let request = playback_reply_request(Some(&player), "Saved playlist `mix`.")
            .expect("a player message must produce a referenced send");
        assert_eq!(request.channel_id, channel(7));
        assert_eq!(
            request.message.content.as_deref(),
            Some("Saved playlist `mix`.")
        );
        let reference = request
            .message
            .message_reference
            .expect("the reply must carry a message reference");
        assert_eq!(reference.channel_id, Some(channel(7)));
        assert_eq!(reference.message_id, Some(Id::<MessageMarker>::new(42)));
        assert_eq!(
            request.message.allowed_mentions,
            Some(crate::mentions::suppressed())
        );
    }

    #[test]
    fn playback_reply_falls_back_to_a_plain_reply_without_a_player_message() {
        // No card (nothing playing / not connected / deleted): the caller must
        // use `message.reply(..)` instead of a referenced send.
        assert!(playback_reply_request(None, "Saved playlist `mix`.").is_none());
    }

    #[test]
    fn player_posts_nothing_when_the_repost_succeeded() {
        // A successful repost answers with an empty reply: the card itself is
        // the output, so the command must not post a second message.
        assert_eq!(player_reply_to_post(String::new()), None);
        // Error answers (not connected, nothing playing, supervisor failures)
        // are the user's only answer when no card is posted: they stay.
        for error in [
            "Not connected to voice in this server.",
            "Nothing is playing. Start something with `!play <query>`.",
            "The voice supervisor timed out; please try again in a moment.",
        ] {
            assert_eq!(
                player_reply_to_post(error.to_string()).as_deref(),
                Some(error)
            );
        }
    }

    #[test]
    fn control_gate_allows_the_bots_voice_channel() {
        assert_eq!(
            control_gate(Some(channel(9)), Some(channel(9)), "skip", "!"),
            Ok(())
        );
    }

    #[test]
    fn control_gate_refuses_another_voice_channel() {
        let denied = control_gate(Some(channel(8)), Some(channel(9)), "skip", "!")
            .expect_err("must refuse another channel");
        assert!(denied.contains("same voice channel as me"), "{denied}");
        assert!(
            denied.contains("`!skip`"),
            "error should be prefix-aware: {denied}"
        );
    }

    #[test]
    fn control_gate_refuses_a_caller_not_in_voice() {
        let denied = control_gate(None, Some(channel(9)), "volume", "?")
            .expect_err("must refuse a caller not in voice");
        assert!(
            denied.contains("`?volume`"),
            "error should be prefix-aware: {denied}"
        );
    }

    #[test]
    fn control_gate_defers_when_the_bot_has_no_session() {
        // No live session: the session answers "Not connected to voice in this
        // server." itself (and `!leave` can still cancel a pending join).
        assert_eq!(control_gate(Some(channel(9)), None, "skip", "!"), Ok(()));
        assert_eq!(control_gate(None, None, "leave", "!"), Ok(()));
    }

    #[test]
    fn join_target_gate_requires_the_caller_to_be_in_the_target() {
        assert_eq!(join_target_gate(Some(channel(9)), channel(9), "!"), Ok(()));
        let denied = join_target_gate(Some(channel(8)), channel(9), "!")
            .expect_err("must refuse a different channel");
        assert!(denied.contains("<#9>"), "{denied}");
        assert!(denied.contains("`!join`"), "prefix-aware: {denied}");
        // Not in voice at all: also refused for an explicit target.
        assert!(join_target_gate(None, channel(9), "!").is_err());
    }

    #[test]
    fn the_reaction_and_command_gates_share_one_rule() {
        // The reaction gate in the actor and the command gate here are the
        // same predicate: same channel in, anything else out.
        assert!(same_voice_channel(Some(channel(9)), Some(channel(9))));
        assert!(!same_voice_channel(Some(channel(8)), Some(channel(9))));
        assert!(!same_voice_channel(None, Some(channel(9))));
        assert!(!same_voice_channel(Some(channel(9)), None));
        assert!(!same_voice_channel(None, None));
        // A missing bot channel lets the command through (so the session can
        // answer "not connected"); a reaction has nothing to act on either way.
        assert_eq!(control_gate(Some(channel(9)), None, "queue", "!"), Ok(()));
    }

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
        // A `!quote` refusal names `!quote`, not `!play`.
        let denied =
            super::play_channel_for_command(None, guild, "?quote").expect_err("must refuse");
        assert!(denied.contains("`?quote`"), "{denied}");
        assert!(!denied.contains("play <query>"), "{denied}");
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

    #[test]
    fn pick_random_returns_a_member_and_none_for_an_empty_list() {
        // An empty guild listing has nothing to pick: the caller answers with
        // the "no quotes saved yet" note.
        let empty: Vec<String> = Vec::new();
        assert_eq!(pick_random(&empty), None);
        // One entry is always the pick.
        let single = vec!["only".to_string()];
        assert_eq!(pick_random(&single).map(String::as_str), Some("only"));
        // Every pick is a member of the list, and repeated picks vary (a
        // fixed task-visible sequence would mean the seed never moved).
        let names: Vec<String> = (0..64).map(|i| format!("quote {i}")).collect();
        let mut seen = std::collections::HashSet::new();
        for _ in 0..64 {
            let picked = pick_random(&names).expect("a pick");
            assert!(names.contains(picked), "picked a non-member: {picked}");
            seen.insert(picked.clone());
        }
        assert!(seen.len() > 1, "the roll never varied: {seen:?}");
    }

    #[test]
    fn blast_reactions_counts_only_unicode_blast_entries() {
        use fluxer_neptunium::model::channel::message::{MessageReaction, MessageReactionEmoji};

        let reaction = |name: &str, count: u32| MessageReaction {
            count,
            emoji: MessageReactionEmoji {
                animated: false,
                id: None,
                name: name.to_string(),
            },
            me: false,
        };
        // No reactions at all: nothing remains, so the burst ends.
        assert_eq!(super::blast_reactions(None), 0);
        // Only other emojis: nothing remains either.
        assert_eq!(
            super::blast_reactions(Some(&[reaction("⏭", 1), reaction("🎉", 3)])),
            0
        );
        // A 💥 entry (with or without a variant selector) is counted.
        assert_eq!(super::blast_reactions(Some(&[reaction("💥", 1)])), 1);
        assert_eq!(
            super::blast_reactions(Some(&[reaction("\u{1f4a5}\u{fe0f}", 2), reaction("⏭", 1)])),
            2
        );
        // Multiple entries for the same emoji are summed.
        assert_eq!(
            super::blast_reactions(Some(&[reaction("💥", 1), reaction("💥", 2)])),
            3
        );
    }
}
