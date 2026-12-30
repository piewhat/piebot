//! Direct-message delivery for the numbered-list remove flow.
//!
//! Fluxer bots can DM: `POST /users/@me/channels` with a recipient id opens
//! (or returns the existing) DM channel — exposed by neptunium as
//! `CreatePrivateChannel::Dm`. [`send_listing`] finds (or creates) the DM
//! channel with a user and sends the listing messages there, returning
//! `None` when DMs are not possible (channel creation failed, e.g. because
//! the user has DMs closed) or when no message was delivered at all, so the
//! caller can fall back to replying in the guild.

use fluxer_neptunium::{
    model::{
        channel::ChannelType,
        id::{
            Id,
            marker::{ChannelMarker, UserMarker},
        },
    },
    prelude::*,
};

/// Sends `messages` (in order) to the user's DM channel with the bot.
///
/// Returns the DM channel id, or `None` when the channel could not be found
/// or created, or when not a single message could be delivered — the caller
/// then answers in the guild instead. If sending fails after at least one
/// message was delivered, the messages sent so far are enough for the caller
/// to act (the numbering is global), so this still reports the channel id.
pub async fn send_listing(
    fluxer: &Context,
    user_id: Id<UserMarker>,
    messages: &[String],
) -> Option<Id<ChannelMarker>> {
    // Reuse an existing DM channel when the gateway cache already knows one,
    // otherwise ask the API to open (or return) the DM channel.
    let channel_id = match existing_dm_channel(fluxer, user_id) {
        Some(id) => Some(id),
        None => fluxer
            .get_http_client()
            .execute(fluxer_neptunium::http::endpoints::channel::CreatePrivateChannel::Dm(user_id))
            .await
            .ok()
            .map(|channel| channel.id),
    }?;

    let mut delivered = false;
    for message in messages {
        // A send failure mid-listing is not fatal: the first chunk already
        // carries the numbering the caller needs.
        // Built and executed directly against the HTTP client, so the client's
        // `default_allowed_mentions` hook is not applied — suppress mentions
        // explicitly (the listing echoes stored wisdom/quote text).
        let body = fluxer_neptunium::http::endpoints::channel::CreateMessageBody::builder()
            .content(message.clone())
            .allowed_mentions(crate::mentions::suppressed())
            .build();
        if fluxer
            .get_http_client()
            .execute(
                fluxer_neptunium::http::endpoints::channel::CreateMessage::builder()
                    .channel_id(channel_id)
                    .message(body)
                    .build(),
            )
            .await
            .is_err()
        {
            break;
        }
        delivered = true;
    }
    delivered_channel(channel_id, delivered)
}

/// Decides what [`send_listing`] reports back to its caller: the DM channel
/// id only when at least one message was actually delivered. Reporting `None`
/// on zero deliveries makes the caller fall back to the guild instead of
/// claiming a DM was sent that never arrived.
fn delivered_channel(channel_id: Id<ChannelMarker>, delivered: bool) -> Option<Id<ChannelMarker>> {
    delivered.then_some(channel_id)
}

/// Looks for an existing DM channel with `user_id` in the gateway cache.
fn existing_dm_channel(fluxer: &Context, user_id: Id<UserMarker>) -> Option<Id<ChannelMarker>> {
    fluxer.cache.channels.iter().find_map(|entry| {
        let channel = entry.value().load();
        (channel.r#type == ChannelType::Dm
            && channel
                .recipients
                .as_ref()
                .is_some_and(|recipients| recipients.iter().any(|r| r.id == user_id)))
        .then(|| *entry.key())
    })
}

#[cfg(test)]
mod tests {
    use fluxer_neptunium::model::id::Id;

    use super::delivered_channel;

    #[test]
    fn reports_the_channel_only_when_something_was_delivered() {
        let channel_id = Id::new(42);
        assert_eq!(delivered_channel(channel_id, true), Some(channel_id));
        // No message got through (e.g. the very first send failed): report
        // `None` so the caller falls back to the guild rather than claiming
        // the listing was DM'd.
        assert_eq!(delivered_channel(channel_id, false), None);
    }
}
