//! Shared arrow-reaction paging plumbing.
//!
//! Two features flip a bot message between pages with `⬅` / `➡` reactions:
//! the `!image` result browser ([`super::image_results`]) and the `!quotes` /
//! `!wisdoms` listings ([`super::browse`]). Both need the same reaction →
//! direction mapping, the same wraparound index math, the same best-effort
//! reaction add/clear calls and the same bounded
//! `message id -> entry` store, so they live here instead of being duplicated.

use std::{collections::VecDeque, sync::Arc};

use fluxer_neptunium::{
    http::endpoints::channel::{
        AddReaction, DeleteReaction, EditMessage, EditMessageBody, Reaction,
    },
    model::{
        guild::Emoji,
        id::{
            Id,
            marker::{ChannelMarker, MessageMarker, UserMarker},
        },
    },
    prelude::*,
};

use exn::ResultExt;

use crate::error::{AppError, Result};

/// The reaction for the previous page.
pub const PREVIOUS_EMOJI: &str = "⬅";
/// The reaction for the next page.
pub const NEXT_EMOJI: &str = "➡";

/// How many control-reaction messages are tracked before the oldest is evicted.
pub const MAX_TRACKED_MESSAGES: usize = 100;

/// Which way an arrow moves through the results / pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// Towards the start of the list.
    Previous,
    /// Towards the end of the list.
    Next,
}

/// The index after `index`, wrapping from the last entry back to the first.
#[must_use]
pub fn next_index(index: usize, len: usize) -> usize {
    if len == 0 { 0 } else { (index + 1) % len }
}

/// The index before `index`, wrapping from the first entry back to the last.
#[must_use]
pub fn previous_index(index: usize, len: usize) -> usize {
    if len == 0 { 0 } else { (index + len - 1) % len }
}

/// The index `direction` moves to from `index`, wrapping at both ends.
#[must_use]
pub fn adjacent_index(index: usize, len: usize, direction: Direction) -> usize {
    match direction {
        Direction::Previous => previous_index(index, len),
        Direction::Next => next_index(index, len),
    }
}

/// Maps a reaction emoji to its browse direction, if it is one of the arrows.
/// Custom emoji never match; a trailing variant selector (U+FE0F, which emoji
/// keyboards may add) is tolerated.
#[must_use]
pub fn reaction_direction(emoji: &Emoji) -> Option<Direction> {
    let Emoji::Default(name) = emoji else {
        return None;
    };
    match name.trim_end_matches('\u{fe0f}') {
        PREVIOUS_EMOJI => Some(Direction::Previous),
        NEXT_EMOJI => Some(Direction::Next),
        _ => None,
    }
}

/// A bounded, thread-safe map of bot messages to their paging state.
///
/// Entries are evicted oldest-first once the map holds more than
/// [`MAX_TRACKED_MESSAGES`], so a long-running bot cannot accumulate state
/// forever.
#[derive(Debug)]
pub struct MessageStore<T> {
    entries: dashmap::DashMap<Id<MessageMarker>, Arc<T>>,
    /// Insertion order of `entries`, used to evict the oldest entry.
    order: std::sync::Mutex<VecDeque<Id<MessageMarker>>>,
}

impl<T> MessageStore<T> {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: dashmap::DashMap::new(),
            order: std::sync::Mutex::new(VecDeque::new()),
        }
    }

    /// Tracks `entry` under `message_id`, evicting the oldest entry when the
    /// bound would be exceeded.
    pub fn insert(&self, message_id: Id<MessageMarker>, entry: Arc<T>) {
        let replaced = self.entries.insert(message_id, entry);

        let mut order = self
            .order
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if replaced.is_none() {
            order.push_back(message_id);
        }
        while order.len() > MAX_TRACKED_MESSAGES {
            let Some(oldest) = order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }

    /// The tracked entry for `message_id`, if it is still remembered.
    #[must_use]
    pub fn get(&self, message_id: Id<MessageMarker>) -> Option<Arc<T>> {
        self.entries
            .get(&message_id)
            .map(|entry| Arc::clone(entry.value()))
    }

    /// Stops tracking `message_id` (the message was deleted).
    pub fn remove(&self, message_id: Id<MessageMarker>) {
        self.entries.remove(&message_id);
        let mut order = self
            .order
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        order.retain(|id| *id != message_id);
    }
}

impl<T> Default for MessageStore<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// Adds one control reaction to a message. Best effort: logs and ignores a
/// failure so a missing reaction never fails the post.
pub async fn add_control_reaction(
    fluxer: &Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
    emoji: &str,
) {
    let request = AddReaction::builder()
        .channel_id(channel_id)
        .message_id(message_id)
        .reaction(Reaction::Unicode(emoji.to_string()))
        .build();
    if let Err(err) = crate::error::execute(fluxer.get_http_client().execute(request).await) {
        tracing::debug!(?err, %message_id, emoji, "Failed to add a control reaction");
    }
}

/// Edits a message in place with `body`.
pub async fn edit_message(
    fluxer: &Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
    body: EditMessageBody,
) -> Result<()> {
    let request = EditMessage {
        channel_id,
        message_id,
        body,
    };
    crate::error::execute(fluxer.get_http_client().execute(request).await)
        .or_raise(|| AppError::internal("Failed to edit a paged message"))?;
    Ok(())
}

/// Removes the user's tap after it was handled, so the arrow can be pressed
/// again. Best effort: a bot without Manage Messages cannot remove another
/// user's reaction; that tap simply stays and is logged at debug level.
pub async fn clear_user_reaction(
    fluxer: &Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
    emoji: &Emoji,
    user_id: Id<UserMarker>,
) {
    // The gateway gives us the emoji as `Emoji`; `Reaction::from(Emoji)` carries
    // it back into the endpoint shape.
    let request = DeleteReaction::builder()
        .channel_id(channel_id)
        .message_id(message_id)
        .reaction(Reaction::from(emoji.clone()))
        .target(user_id)
        .build();
    if let Err(err) = crate::error::execute(fluxer.get_http_client().execute(request).await) {
        tracing::debug!(?err, %message_id, "Failed to remove a control reaction");
    }
}

#[cfg(test)]
mod tests {
    use fluxer_neptunium::model::{
        guild::Emoji,
        id::{Id, marker::EmojiMarker},
    };

    use super::{
        Direction, MAX_TRACKED_MESSAGES, MessageStore, NEXT_EMOJI, PREVIOUS_EMOJI, adjacent_index,
        next_index, previous_index, reaction_direction,
    };

    #[test]
    fn next_and_previous_wrap_around() {
        assert_eq!(next_index(0, 3), 1);
        assert_eq!(next_index(2, 3), 0);
        assert_eq!(previous_index(0, 3), 2);
        assert_eq!(previous_index(1, 3), 0);
        // Degenerate inputs stay at 0 instead of dividing by zero.
        assert_eq!(next_index(0, 0), 0);
        assert_eq!(previous_index(0, 0), 0);
        assert_eq!(next_index(0, 1), 0);
        assert_eq!(previous_index(0, 1), 0);
    }

    #[test]
    fn adjacent_index_follows_the_direction() {
        assert_eq!(adjacent_index(0, 3, Direction::Next), 1);
        assert_eq!(adjacent_index(0, 3, Direction::Previous), 2);
        assert_eq!(adjacent_index(2, 3, Direction::Next), 0);
    }

    #[test]
    fn maps_arrow_emoji_to_directions() {
        assert_eq!(
            reaction_direction(&Emoji::Default(PREVIOUS_EMOJI.to_string())),
            Some(Direction::Previous)
        );
        assert_eq!(
            reaction_direction(&Emoji::Default(NEXT_EMOJI.to_string())),
            Some(Direction::Next)
        );
        // An emoji keyboard may append the U+FE0F variant selector.
        assert_eq!(
            reaction_direction(&Emoji::Default(format!("{NEXT_EMOJI}\u{fe0f}"))),
            Some(Direction::Next)
        );
        // Other emoji and custom emoji are not arrows.
        assert_eq!(reaction_direction(&Emoji::Default("🎉".to_string())), None);
        assert_eq!(
            reaction_direction(&Emoji::Custom {
                animated: false,
                name: PREVIOUS_EMOJI.to_string(),
                id: Id::<EmojiMarker>::new(1),
            }),
            None
        );
    }

    #[test]
    fn store_evicts_the_oldest_entry_beyond_the_bound() {
        let store: MessageStore<u64> = MessageStore::new();
        for id in 1..=(MAX_TRACKED_MESSAGES as u64 + 5) {
            store.insert(Id::new(id), std::sync::Arc::new(id));
        }

        for id in 1..=5 {
            assert!(
                store.get(Id::new(id)).is_none(),
                "message {id} should have been evicted"
            );
        }
        for id in 6..=(MAX_TRACKED_MESSAGES as u64 + 5) {
            assert!(
                store.get(Id::new(id)).is_some(),
                "message {id} should still be tracked"
            );
        }
    }

    #[test]
    fn removing_an_entry_frees_its_slot() {
        let store: MessageStore<u64> = MessageStore::new();
        store.insert(Id::new(1), std::sync::Arc::new(1));
        store.insert(Id::new(2), std::sync::Arc::new(2));

        store.remove(Id::new(1));
        assert!(store.get(Id::new(1)).is_none());
        assert!(store.get(Id::new(2)).is_some());
    }
}
