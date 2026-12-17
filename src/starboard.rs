use std::sync::Arc;

use exn::ResultExt;
use fluxer_neptunium::{
    cached_payload::{CachedMessageReactionAdd, CachedMessageReactionRemove},
    http::endpoints::{
        channel::{
            CreateMessage, CreateMessageBody, DeleteMessage, EditMessage, EditMessageBody,
            FetchMessage,
        },
        guild::ListGuildChannels,
    },
    model::{
        channel::message::embed::{EmbedAuthorInput, RichEmbed},
        channel::{ChannelType, message::Message, message::MessageReactionEmoji},
        guild::Emoji,
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker, MessageMarker},
        },
    },
    prelude::*,
};

use crate::{
    context::{BotContext, StarboardEntry, avatar_url, display_name},
    error::{AppError, ErrorKind, Result},
};

/// The star emoji the starboard reacts to.
const STAR: &str = "⭐";
/// How many stars a message needs to reach the starboard.
const STAR_THRESHOLD: u32 = 3;
/// The name of the channel messages get starboarded to.
const STARBOARD_CHANNEL_NAME: &str = "starboard";

/// Whether the emoji of a reaction event is the star emoji.
fn is_star(emoji: &Emoji) -> bool {
    matches!(emoji, Emoji::Default(name) if name == STAR)
}

/// Whether a stored reaction is the star reaction.
fn reaction_is_star(emoji: &MessageReactionEmoji) -> bool {
    emoji.id.is_none() && emoji.name == STAR
}

/// Counts the star reactions on a message.
fn star_count(message: &Message) -> u32 {
    message
        .reactions
        .as_ref()
        .and_then(|reactions| reactions.iter().find(|r| reaction_is_star(&r.emoji)))
        .map(|r| r.count)
        .unwrap_or(0)
}

/// Fetches a message by ID.
async fn get_message(
    fluxer: &Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
) -> Result<Message> {
    fluxer
        .get_http_client()
        .execute(FetchMessage {
            channel_id,
            message_id,
        })
        .await
        .or_raise(|| {
            AppError::new(
                ErrorKind::Fluxer,
                format!("Failed to fetch message {message_id}"),
            )
        })
}

/// Finds the ID of the channel named "starboard" in the given guild.
/// Results are cached on the bot context.
pub async fn find_starboard_channel(
    ctx: &BotContext,
    fluxer: &Context,
    guild_id: Id<GuildMarker>,
) -> Result<Id<ChannelMarker>> {
    if let Some(cached) = ctx.starboard_channels.get(&guild_id) {
        return Ok(*cached);
    }

    let channels = fluxer
        .get_http_client()
        .execute(ListGuildChannels { guild_id })
        .await
        .or_raise(|| {
            AppError::new(
                ErrorKind::Fluxer,
                format!("Failed to list channels of guild {guild_id}"),
            )
        })?;

    let channel = channels
        .iter()
        .find(|c| {
            c.name.as_deref() == Some(STARBOARD_CHANNEL_NAME)
                && matches!(
                    c.r#type,
                    ChannelType::GuildText | ChannelType::GuildAnnouncement
                )
        })
        .ok_or_else(|| {
            AppError::new(
                ErrorKind::Fluxer,
                format!("No channel named '{STARBOARD_CHANNEL_NAME}' found in guild {guild_id}"),
            )
        })?;

    ctx.starboard_channels.insert(guild_id, channel.id);
    Ok(channel.id)
}

/// Formats the original message into an embed for the starboard.
fn format_starboard_embed(ctx: &BotContext, message: &Message, stars: u32) -> RichEmbed {
    let author = &message.author;

    // NOTE: The `icon_url` setter on bon builders returns a distinct type, so
    // the avatar-less and avatar-present variants are built separately.
    let author = match avatar_url(&ctx.instance_root, author) {
        Some(url) => EmbedAuthorInput::builder()
            .name(display_name(author))
            .icon_url(url)
            .build(),
        None => EmbedAuthorInput::builder()
            .name(display_name(author))
            .build(),
    };

    // Link to the original message on the Fluxer web app.
    // NOTE: the exact message URL layout is an assumption — verify against a
    // real Fluxer instance (see port notes).
    let link = format!(
        "{}/channels/{channel_id}/{channel_id}/{message_id}",
        ctx.instance_root,
        channel_id = message.channel_id,
        message_id = message.id
    );

    RichEmbed::builder()
        .color(0xFF_D7_00_u32) // Gold
        .author(author)
        .title(format!("{STAR} {stars}"))
        .description(link)
        .build()
}

/// Creates or updates the starboard entry for a message that crossed the
/// star threshold.
async fn upsert_starboard_entry(
    ctx: &BotContext,
    fluxer: &Context,
    guild_id: Id<GuildMarker>,
    message: &Message,
    stars: u32,
) -> Result<()> {
    let embed = format_starboard_embed(ctx, message, stars);

    if let Some(entry) = ctx.starboard_entries.get(&message.id) {
        let entry = *entry;
        fluxer
            .get_http_client()
            .execute(EditMessage {
                channel_id: entry.channel_id,
                message_id: entry.message_id,
                body: EditMessageBody::builder()
                    .content(message.content.clone())
                    .embeds(vec![embed])
                    .build(),
            })
            .await
            .or_raise(|| {
                AppError::new(ErrorKind::Fluxer, "Failed to update the starboard message")
            })?;
        return Ok(());
    }

    let starboard_channel_id = find_starboard_channel(ctx, fluxer, guild_id).await?;

    let sent = fluxer
        .get_http_client()
        .execute(CreateMessage {
            channel_id: starboard_channel_id,
            message: CreateMessageBody::builder()
                .content(message.content.clone())
                .embeds(vec![embed])
                .build(),
        })
        .await
        .or_raise(|| AppError::new(ErrorKind::Fluxer, "Failed to create the starboard message"))?;

    ctx.starboard_entries.insert(
        message.id,
        StarboardEntry {
            channel_id: starboard_channel_id,
            message_id: sent.id,
        },
    );

    Ok(())
}

/// Handles a star reaction being added to a message.
pub async fn handle_reaction_add(
    ctx: Arc<BotContext>,
    fluxer: &Context,
    event: &CachedMessageReactionAdd,
) -> Result<()> {
    if !is_star(&event.emoji) {
        return Ok(());
    }

    let guild_id = event
        .guild_id
        .ok_or_else(|| AppError::new(ErrorKind::Fluxer, "Starboard only works in guilds"))?;

    // Prevent starboarding messages in the starboard channel itself.
    let starboard_channel_id = find_starboard_channel(&ctx, fluxer, guild_id).await?;
    if event.channel_id == starboard_channel_id {
        return Ok(());
    }

    let message = get_message(fluxer, event.channel_id, event.message_id).await?;

    let stars = star_count(&message);
    if stars >= STAR_THRESHOLD {
        upsert_starboard_entry(&ctx, fluxer, guild_id, &message, stars).await?;
    }

    Ok(())
}

/// Handles a star reaction being removed from a message.
pub async fn handle_reaction_remove(
    ctx: Arc<BotContext>,
    fluxer: &Context,
    event: &CachedMessageReactionRemove,
) -> Result<()> {
    if !is_star(&event.emoji) {
        return Ok(());
    }

    let Some(entry) = ctx.starboard_entries.get(&event.message_id).map(|v| *v) else {
        return Ok(());
    };

    let message = get_message(fluxer, event.channel_id, event.message_id).await?;
    let stars = star_count(&message);

    if stars < STAR_THRESHOLD {
        fluxer
            .get_http_client()
            .execute(DeleteMessage {
                channel_id: entry.channel_id,
                message_id: entry.message_id,
            })
            .await
            .or_raise(|| {
                AppError::new(ErrorKind::Fluxer, "Failed to delete the starboard message")
            })?;

        ctx.starboard_entries.remove(&event.message_id);
    } else {
        let embed = format_starboard_embed(&ctx, &message, stars);
        fluxer
            .get_http_client()
            .execute(EditMessage {
                channel_id: entry.channel_id,
                message_id: entry.message_id,
                body: EditMessageBody::builder()
                    .content(message.content.clone())
                    .embeds(vec![embed])
                    .build(),
            })
            .await
            .or_raise(|| {
                AppError::new(ErrorKind::Fluxer, "Failed to update the starboard message")
            })?;
    }

    Ok(())
}
