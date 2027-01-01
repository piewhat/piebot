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
    model::gateway::payload::incoming::MessageDelete,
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
    context::{BotContext, CachedStarboardChannel, StarboardEntry, display_name},
    db::starboard as starboard_db,
    error::Result,
    ids::DbId,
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

/// Whether a message has crossed the star threshold.
fn crosses_threshold(message: &Message) -> bool {
    star_count(message) >= STAR_THRESHOLD
}

/// Fetches a message by ID.
async fn get_message(
    fluxer: &Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
) -> Result<Message> {
    crate::error::execute(
        fluxer
            .get_http_client()
            .execute(FetchMessage {
                channel_id,
                message_id,
            })
            .await,
    )
    .or_raise(|| crate::error::AppError::internal(format!("Failed to fetch message {message_id}")))
}

/// Finds the ID of the channel named "starboard" in the given guild.
///
/// Both hits and misses are cached on the bot context for
/// [`STARBOARD_CHANNEL_CACHE_TTL`] (5 minutes). Caching the miss matters: a
/// guild without a starboard channel would otherwise re-list its channels on
/// every star reaction. The TTL bounds staleness in both directions — a
/// channel created (or renamed away) later is picked up once it expires.
/// Transport errors are not cached.
pub async fn find_starboard_channel(
    ctx: &BotContext,
    fluxer: &Context,
    guild_id: Id<GuildMarker>,
) -> Result<Id<ChannelMarker>> {
    if let Some(cached) = ctx.starboard.channels.get(&guild_id)
        && cached.is_fresh()
    {
        return Ok(cached
            .channel
            .ok_or_else(|| missing_channel_error(guild_id))?);
    }

    let channels = crate::error::execute(
        fluxer
            .get_http_client()
            .execute(ListGuildChannels { guild_id })
            .await,
    )
    .or_raise(|| {
        crate::error::AppError::internal(format!("Failed to list channels of guild {guild_id}"))
    })?;

    let channel = channels.iter().find(|c| {
        c.name.as_deref() == Some(STARBOARD_CHANNEL_NAME)
            && matches!(
                c.r#type,
                ChannelType::GuildText | ChannelType::GuildAnnouncement
            )
    });

    let channel_id = channel.map(|c| c.id);
    ctx.starboard
        .channels
        .insert(guild_id, CachedStarboardChannel::new(channel_id));

    Ok(channel_id.ok_or_else(|| missing_channel_error(guild_id))?)
}

/// The error returned when a guild has no starboard channel.
fn missing_channel_error(guild_id: Id<GuildMarker>) -> crate::error::AppError {
    crate::error::AppError::internal(format!(
        "No channel named '{STARBOARD_CHANNEL_NAME}' found in guild {guild_id}"
    ))
}

/// Formats the original message into an embed for the starboard.
fn format_starboard_embed(ctx: &BotContext, message: &Message, stars: u32) -> RichEmbed {
    let author = &message.author;

    // NOTE: The `icon_url` setter on bon builders returns a distinct type, so
    // the avatar-less and avatar-present variants are built separately.
    let author = match ctx.config.instance_root.avatar_url(author) {
        Some(url) => EmbedAuthorInput::builder()
            .name(display_name(author))
            .icon_url(url)
            .build(),
        None => EmbedAuthorInput::builder()
            .name(display_name(author))
            .build(),
    };

    // Link to the original message on the Fluxer web app.
    let link = ctx.config.instance_root.message_link(message);

    RichEmbed::builder()
        .color(0xFF_D7_00_u32) // Gold
        .author(author)
        .title(format!("{STAR} {stars}"))
        .description(link)
        .build()
}

/// Looks up the starboard entry for `message_id`, consulting the in-memory
/// cache first and then the database (so entries survive a restart).
async fn lookup_entry(
    ctx: &BotContext,
    message_id: Id<MessageMarker>,
) -> Result<Option<StarboardEntry>> {
    if let Some(entry) = ctx.starboard.entries.get(&message_id) {
        return Ok(Some(*entry));
    }

    let row = starboard_db::find_starboard_entry(&ctx.services.db, DbId::new(message_id).as_i64())
        .await?;

    let Some(row) = row else {
        return Ok(None);
    };

    let entry = StarboardEntry {
        channel_id: DbId::channel(row.starboard_channel_id).inner(),
        message_id: DbId::message(row.starboard_message_id).inner(),
    };
    ctx.starboard.entries.insert(message_id, entry);
    Ok(Some(entry))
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
    // Serialize starboard mutations per original message: reaction events are
    // dispatched concurrently, so two stars arriving together can both miss
    // the entry lookup and both post a starboard message. Re-checking the
    // entry inside the lock makes the second one take the edit path.
    let lock = ctx.starboard.message_lock(message.id);
    let _guard = lock.lock().await;

    let embed = format_starboard_embed(ctx, message, stars);

    if let Some(entry) = lookup_entry(ctx, message.id).await? {
        crate::error::execute(
            fluxer
                .get_http_client()
                .execute(EditMessage {
                    channel_id: entry.channel_id,
                    message_id: entry.message_id,
                    body: EditMessageBody::builder()
                        .content(message.content.clone())
                        .embeds(vec![embed])
                        .allowed_mentions(crate::mentions::suppressed())
                        .build(),
                })
                .await,
        )
        .or_raise(|| crate::error::AppError::internal("Failed to update the starboard message"))?;
        return Ok(());
    }

    let starboard_channel_id = find_starboard_channel(ctx, fluxer, guild_id).await?;

    let sent = crate::error::execute(
        fluxer
            .get_http_client()
            .execute(CreateMessage {
                channel_id: starboard_channel_id,
                message: CreateMessageBody::builder()
                    .content(message.content.clone())
                    .embeds(vec![embed])
                    .allowed_mentions(crate::mentions::suppressed())
                    .build(),
            })
            .await,
    )
    .or_raise(|| crate::error::AppError::internal("Failed to create the starboard message"))?;

    starboard_db::save_starboard_entry(
        &ctx.services.db,
        DbId::new(message.id).as_i64(),
        DbId::new(guild_id).as_i64(),
        DbId::new(message.channel_id).as_i64(),
        DbId::new(starboard_channel_id).as_i64(),
        DbId::new(sent.id).as_i64(),
    )
    .await?;

    ctx.starboard.entries.insert(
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
        .ok_or_else(|| crate::error::AppError::internal("Starboard only works in guilds"))?;

    // Prevent starboarding messages in the starboard channel itself.
    let starboard_channel_id = find_starboard_channel(&ctx, fluxer, guild_id).await?;
    if event.channel_id == starboard_channel_id {
        return Ok(());
    }

    let message = get_message(fluxer, event.channel_id, event.message_id).await?;

    if crosses_threshold(&message) {
        let stars = star_count(&message);
        upsert_starboard_entry(&ctx, fluxer, guild_id, &message, stars).await?;
    }

    Ok(())
}

/// Handles the original message of a starboard entry being deleted: removes
/// the starboard message (best effort — it may already be gone) and drops the
/// entry from both the database and the in-memory cache.
pub async fn handle_message_delete(
    ctx: Arc<BotContext>,
    fluxer: &Context,
    event: &MessageDelete,
) -> Result<()> {
    let lock = ctx.starboard.message_lock(event.id);
    let _guard = lock.lock().await;

    let Some(entry) = lookup_entry(&ctx, event.id).await? else {
        return Ok(());
    };

    // Best effort: the starboard message may have been deleted by hand.
    if let Err(err) = crate::error::execute(
        fluxer
            .get_http_client()
            .execute(DeleteMessage {
                channel_id: entry.channel_id,
                message_id: entry.message_id,
            })
            .await,
    ) {
        tracing::debug!(
            ?err,
            "Could not delete the starboard message for a deleted original"
        );
    }

    starboard_db::delete_starboard_entry(&ctx.services.db, DbId::new(event.id).as_i64()).await?;
    ctx.starboard.entries.remove(&event.id);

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

    // Same per-message lock as the add path, so a concurrent add and remove
    // cannot interleave (e.g. post then delete, or delete then re-post).
    let lock = ctx.starboard.message_lock(event.message_id);
    let _guard = lock.lock().await;

    let Some(entry) = lookup_entry(&ctx, event.message_id).await? else {
        return Ok(());
    };

    let message = get_message(fluxer, event.channel_id, event.message_id).await?;
    let stars = star_count(&message);

    if stars < STAR_THRESHOLD {
        crate::error::execute(
            fluxer
                .get_http_client()
                .execute(DeleteMessage {
                    channel_id: entry.channel_id,
                    message_id: entry.message_id,
                })
                .await,
        )
        .or_raise(|| crate::error::AppError::internal("Failed to delete the starboard message"))?;

        starboard_db::delete_starboard_entry(
            &ctx.services.db,
            DbId::new(event.message_id).as_i64(),
        )
        .await?;
        ctx.starboard.entries.remove(&event.message_id);
    } else {
        let embed = format_starboard_embed(&ctx, &message, stars);
        crate::error::execute(
            fluxer
                .get_http_client()
                .execute(EditMessage {
                    channel_id: entry.channel_id,
                    message_id: entry.message_id,
                    body: EditMessageBody::builder()
                        .content(message.content.clone())
                        .embeds(vec![embed])
                        .allowed_mentions(crate::mentions::suppressed())
                        .build(),
                })
                .await,
        )
        .or_raise(|| crate::error::AppError::internal("Failed to update the starboard message"))?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use fluxer_neptunium::model::{
        channel::message::{
            Message, MessageFlags, MessageReaction, MessageReactionEmoji, MessageType,
        },
        guild::Emoji,
        id::{
            Id,
            marker::{ChannelMarker, EmojiMarker, MessageMarker},
        },
        jiff,
        user::{PartialUser, flags::PublicUserFlags},
    };

    use super::{STAR, STAR_THRESHOLD, crosses_threshold, is_star, reaction_is_star, star_count};

    fn star_reaction(count: u32) -> MessageReaction {
        MessageReaction {
            count,
            emoji: MessageReactionEmoji {
                animated: false,
                id: None,
                name: STAR.to_string(),
            },
            me: false,
        }
    }

    fn message_with(reactions: Vec<MessageReaction>) -> Message {
        Message {
            id: Id::<MessageMarker>::new(1),
            channel_id: Id::<ChannelMarker>::new(1),
            author: PartialUser {
                id: Id::new(1),
                username: "pie".to_string(),
                global_name: None,
                avatar: None,
                avatar_color: None,
                bot: false,
                discriminator: "0".to_string(),
                flags: PublicUserFlags::empty(),
                system: false,
                mention_flags: None,
            },
            webhook_id: None,
            r#type: MessageType::Regular,
            flags: MessageFlags::empty(),
            content: String::new(),
            timestamp: jiff::Timestamp::from_second(0).unwrap(),
            edited_timestamp: None,
            pinned: false,
            mention_everyone: false,
            tts: false,
            mentions: Vec::new(),
            mention_roles: Vec::new(),
            mention_channels: None,
            users: None,
            embeds: Vec::new(),
            attachments: Vec::new(),
            stickers: Vec::new(),
            reactions: if reactions.is_empty() {
                None
            } else {
                Some(reactions)
            },
            message_reference: None,
            message_snapshots: None,
            nonce: None,
            call: None,
            referenced_message: None,
            thread: None,
        }
    }

    #[test]
    fn counts_star_reactions() {
        let msg = message_with(vec![
            star_reaction(2),
            MessageReaction {
                count: 5,
                emoji: MessageReactionEmoji {
                    animated: false,
                    id: None,
                    name: "🎉".to_string(),
                },
                me: false,
            },
        ]);
        assert_eq!(star_count(&msg), 2);
    }

    #[test]
    fn no_reactions_is_zero() {
        let msg = message_with(vec![]);
        assert_eq!(star_count(&msg), 0);
    }

    #[test]
    fn threshold_boundaries() {
        let below = message_with(vec![star_reaction(STAR_THRESHOLD - 1)]);
        let at = message_with(vec![star_reaction(STAR_THRESHOLD)]);
        let above = message_with(vec![star_reaction(STAR_THRESHOLD + 1)]);

        assert!(!crosses_threshold(&below));
        assert!(crosses_threshold(&at));
        assert!(crosses_threshold(&above));
    }

    #[test]
    fn ignores_custom_emoji() {
        let msg = message_with(vec![MessageReaction {
            count: 10,
            emoji: MessageReactionEmoji {
                animated: false,
                id: Some(Id::<EmojiMarker>::new(123)),
                name: STAR.to_string(),
            },
            me: false,
        }]);
        assert_eq!(star_count(&msg), 0);
    }

    #[test]
    fn is_star_matches_unicode_only() {
        assert!(is_star(&Emoji::Default(STAR.to_string())));
        assert!(!is_star(&Emoji::Default("🎉".to_string())));
        assert!(!is_star(&Emoji::Custom {
            name: STAR.to_string(),
            id: Id::<EmojiMarker>::new(1),
            animated: false,
        }));
    }

    #[test]
    fn reaction_is_star_requires_no_id() {
        assert!(reaction_is_star(&MessageReactionEmoji {
            animated: false,
            id: None,
            name: STAR.to_string(),
        }));
        assert!(!reaction_is_star(&MessageReactionEmoji {
            animated: false,
            id: Some(Id::<EmojiMarker>::new(1)),
            name: STAR.to_string(),
        }));
    }
}
