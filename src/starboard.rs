use crate::context::{BotContext, StarboardEntry};
use crate::error::{AppError, ErrorKind, Result};
use exn::{OptionExt, ResultExt};
use reqwest;
use std::sync::Arc;
use twilight_model::channel::Message;
use twilight_model::channel::message::{Embed, EmojiReactionType};
use twilight_model::gateway::payload::incoming::{ReactionAdd, ReactionRemove};
use twilight_model::http::attachment::Attachment;
use twilight_model::id::Id;
use twilight_model::id::marker::{ChannelMarker, GuildMarker};
use twilight_util::builder::embed::{EmbedAuthorBuilder, EmbedBuilder, ImageSource};

/// Handles a reaction being added to a message.
pub async fn handle_reaction_add(ctx: Arc<BotContext>, reaction: ReactionAdd) -> Result<()> {
    match &reaction.emoji {
        EmojiReactionType::Unicode { name } if name == "⭐" => {}
        _ => return Ok(()),
    }

    let guild_id = reaction
        .guild_id
        .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Starboard only works in guilds"))?;

    let starboard_channel_id = find_starboard_channel(&ctx, guild_id)?;

    // Prevent starboarding messages in the starboard channel itself
    if reaction.channel_id == starboard_channel_id {
        return Ok(());
    }

    let message: Message = ctx
        .http
        .message(reaction.channel_id, reaction.message_id)
        .await
        .or_raise(|| {
            AppError::new(
                ErrorKind::Discord,
                format!("Failed to fetch message {}", reaction.message_id),
            )
        })?
        .model()
        .await
        .or_raise(|| AppError::new(ErrorKind::Internal, "Failed to parse message response"))?;

    let stars = message
        .reactions
        .iter()
        .find(|r| match &r.emoji {
            EmojiReactionType::Unicode { name } => name == "⭐",
            _ => false,
        })
        .map(|r| r.count)
        .unwrap_or(0);

    if stars >= 3 {
        let entry = ctx.starboard_entries.get(&message.id).map(|v| *v);
        let content = &message.content;
        let embed = format_starboard_embed(&message, stars);

        if let Some(entry) = entry {
            ctx.http
                .update_message(starboard_channel_id, entry.starboard_message_id)
                .content(Some(&content))
                .embeds(Some(&[embed]))
                .await
                .or_raise(|| {
                    AppError::new(ErrorKind::Discord, "Failed to update starboard message")
                })?;
        } else {
            let mut attachments = Vec::new();
            for (i, attachment) in message.attachments.iter().enumerate() {
                let bytes = reqwest::get(&attachment.url)
                    .await
                    .or_raise(|| {
                        AppError::new(ErrorKind::Internal, "Failed to download attachment")
                    })?
                    .bytes()
                    .await
                    .or_raise(|| {
                        AppError::new(ErrorKind::Internal, "Failed to read attachment bytes")
                    })?
                    .to_vec();

                attachments.push(Attachment {
                    description: attachment.description.clone(),
                    file: bytes,
                    filename: attachment.filename.clone(),
                    id: i as u64,
                });
            }

            let starboard_msg: Message = ctx
                .http
                .create_message(starboard_channel_id)
                .content(&content)
                .embeds(&[embed])
                .attachments(&attachments)
                .await
                .or_raise(|| {
                    AppError::new(ErrorKind::Discord, "Failed to create starboard message")
                })?
                .model()
                .await
                .or_raise(|| {
                    AppError::new(
                        ErrorKind::Internal,
                        "Failed to parse starboard message response",
                    )
                })?;

            ctx.starboard_entries.insert(
                message.id,
                StarboardEntry {
                    starboard_message_id: starboard_msg.id,
                },
            );
        }
    }

    Ok(())
}

/// Handles a reaction being removed from a message.
pub async fn handle_reaction_remove(ctx: Arc<BotContext>, reaction: ReactionRemove) -> Result<()> {
    match &reaction.emoji {
        EmojiReactionType::Unicode { name } if name == "⭐" => {}
        _ => return Ok(()),
    }

    let guild_id = reaction
        .guild_id
        .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Starboard only works in guilds"))?;

    let entry = ctx.starboard_entries.get(&reaction.message_id).map(|v| *v);
    let entry = match entry {
        Some(e) => e,
        None => return Ok(()),
    };

    let message: Message = ctx
        .http
        .message(reaction.channel_id, reaction.message_id)
        .await
        .or_raise(|| {
            AppError::new(
                ErrorKind::Discord,
                format!("Failed to fetch message {}", reaction.message_id),
            )
        })?
        .model()
        .await
        .or_raise(|| AppError::new(ErrorKind::Internal, "Failed to parse message response"))?;

    let stars = message
        .reactions
        .iter()
        .find(|r| match &r.emoji {
            EmojiReactionType::Unicode { name } => name == "⭐",
            _ => false,
        })
        .map(|r| r.count)
        .unwrap_or(0);

    let starboard_channel_id = find_starboard_channel(&ctx, guild_id)?;

    if stars < 3 {
        ctx.http
            .delete_message(starboard_channel_id, entry.starboard_message_id)
            .await
            .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to delete starboard message"))?;

        ctx.starboard_entries.remove(&reaction.message_id);
    } else {
        let content = &message.content;
        let embed = format_starboard_embed(&message, stars);

        ctx.http
            .update_message(starboard_channel_id, entry.starboard_message_id)
            .content(Some(&content))
            .embeds(Some(&[embed]))
            .await
            .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to update starboard message"))?;
    }

    Ok(())
}

/// Finds the ID of a channel named "starboard" in the given guild.
pub fn find_starboard_channel(
    ctx: &BotContext,
    guild_id: Id<GuildMarker>,
) -> Result<Id<ChannelMarker>> {
    let channels = ctx.cache.guild_channels(guild_id).ok_or_raise(|| {
        AppError::new(
            ErrorKind::Discord,
            format!("Guild {} channels not found in cache", guild_id),
        )
    })?;

    for channel_id in channels.iter() {
        if let Some(channel) = ctx.cache.channel(*channel_id) {
            if channel.name.as_deref() == Some("starboard") {
                return Ok(channel.id);
            }
        }
    }

    exn::bail!(AppError::new(
        ErrorKind::Discord,
        format!("No channel named 'starboard' found in guild {}", guild_id)
    ))
}

/// Formats the original message into an embed for the starboard.
pub fn format_starboard_embed(message: &Message, stars: u64) -> Embed {
    let mut builder = EmbedBuilder::new().color(0xFF_D7_00); // Gold

    let mut author_builder = EmbedAuthorBuilder::new(message.author.name.clone());
    if let Some(avatar) = message.author.avatar {
        let url = format!(
            "https://cdn.discordapp.com/avatars/{}/{}.png",
            message.author.id, avatar
        );
        if let Ok(src) = ImageSource::url(url) {
            author_builder = author_builder.icon_url(src);
        }
    }

    let guild_id_str = message
        .guild_id
        .map(|id| id.to_string())
        .unwrap_or_else(|| "@me".to_string());

    builder = builder
        .author(author_builder.build())
        .title(format!("⭐ {}", stars))
        .description(format!(
            "https://discord.com/channels/{}/{}/{}",
            guild_id_str, message.channel_id, message.id
        ));

    builder.build()
}
