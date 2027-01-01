//! Browsing the results of a `!image` search with reaction arrows.
//!
//! The fluxer-neptunium crate has no message components, so the control
//! surface is reactions, the same pattern the music now-playing card uses. An
//! `!image` search keeps the page of results it fetched (up to ten results
//! from the Google Custom Search JSON API) in an in-memory map keyed by the
//! bot's reply message id; the post carries the first result, plus a `⬅` and a
//! `➡` reaction when there is more than one result to flip between.
//!
//! Tapping an arrow edits the message in place with the neighbouring result
//! and removes the tap so the arrow can be pressed again. The ends **wrap
//! around** (previous on the first result shows the last one and vice versa):
//! with a page of at most ten images that is friendlier than disabling an
//! arrow, and it needs no reaction bookkeeping. Anyone who can see the message
//! may flip it — the arrows browse a shared result set and there is no voice
//! presence to gate on here.
//!
//! The map is bounded to [`MAX_TRACKED_MESSAGES`] entries; the oldest search
//! is evicted first, so a long-running bot cannot accumulate state forever.

use std::{collections::VecDeque, sync::Arc};

use fluxer_neptunium::{
    cached_payload::CachedMessageReactionAdd,
    http::endpoints::channel::{
        AddReaction, DeleteReaction, EditMessage, EditMessageBody, Reaction,
    },
    model::{
        channel::message::embed::{EmbedFooterInput, EmbedMediaInput, RichEmbed},
        guild::Emoji,
        id::{
            Id,
            marker::{ChannelMarker, MessageMarker, UserMarker},
        },
    },
    prelude::*,
};

use exn::ResultExt;

use crate::{
    context::BotContext,
    error::{AppError, Result},
};

/// The reaction for the previous image.
pub const PREVIOUS_EMOJI: &str = "⬅";
/// The reaction for the next image.
pub const NEXT_EMOJI: &str = "➡";

/// How many search messages are tracked before the oldest is evicted.
pub const MAX_TRACKED_MESSAGES: usize = 100;

/// Maximum characters of the embed title (the API limit).
const TITLE_MAX_CHARS: usize = 256;
/// Maximum characters of the result title shown in the footer.
const RESULT_TITLE_MAX_CHARS: usize = 120;

/// One image result from a search.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageResult {
    /// The image URL shown in the embed.
    pub image_url: String,
    /// The result's title, when the API returned one.
    pub title: Option<String>,
    /// The page hosting the image, when the API returned one.
    pub context_link: Option<String>,
}

/// Which way an arrow moves through the results.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// Towards the start of the result list.
    Previous,
    /// Towards the end of the result list.
    Next,
}

/// The browsable result list behind one posted image message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageResults {
    /// The search query, shown in the embed title.
    pub query: String,
    /// The results in the order the API returned them (never empty).
    pub results: Vec<ImageResult>,
    /// The index of the result the message currently shows.
    pub index: usize,
    /// Who ran the command.
    pub requester: Id<UserMarker>,
}

impl ImageResults {
    /// Creates a set of results showing the first one.
    #[must_use]
    pub fn new(query: String, results: Vec<ImageResult>, requester: Id<UserMarker>) -> Self {
        Self {
            query,
            results,
            index: 0,
            requester,
        }
    }

    /// Whether the arrows should be offered (there is somewhere to flip to).
    #[must_use]
    pub fn is_browsable(&self) -> bool {
        self.results.len() > 1
    }

    /// The result the message currently shows.
    #[must_use]
    pub fn current(&self) -> Option<&ImageResult> {
        self.results.get(self.index)
    }

    /// The index a tap in `direction` moves to (wrapping at both ends).
    #[must_use]
    pub fn target_index(&self, direction: Direction) -> usize {
        match direction {
            Direction::Previous => previous_index(self.index, self.results.len()),
            Direction::Next => next_index(self.index, self.results.len()),
        }
    }
}

/// The index after `index`, wrapping from the last result back to the first.
#[must_use]
pub fn next_index(index: usize, len: usize) -> usize {
    if len == 0 { 0 } else { (index + 1) % len }
}

/// The index before `index`, wrapping from the first result back to the last.
#[must_use]
pub fn previous_index(index: usize, len: usize) -> usize {
    if len == 0 { 0 } else { (index + len - 1) % len }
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

/// Truncates `text` to at most `max_chars` characters (not bytes), ending with
/// an ellipsis when it had to cut. Char-boundary safe for emoji and accents.
#[must_use]
fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Builds the embed for the result `results` currently points at.
///
/// The title carries the query (and links to the hosting page when the API
/// gave a context link); the footer shows the position in the result list and
/// the result's own title. Returns `None` when there is no result at the
/// index (an empty set, or an index out of range).
#[must_use]
pub fn build_embed(results: &ImageResults) -> Option<RichEmbed> {
    let result = results.current()?;
    let total = results.results.len();

    let title = truncate_chars(&format!("Image search: {}", results.query), TITLE_MAX_CHARS);
    let mut footer = format!("{} / {total}", results.index + 1);
    if let Some(result_title) = result
        .title
        .as_deref()
        .map(str::trim)
        .filter(|title| !title.is_empty())
    {
        footer.push_str(" · ");
        footer.push_str(&truncate_chars(result_title, RESULT_TITLE_MAX_CHARS));
    }

    let image = EmbedMediaInput::builder()
        .url(result.image_url.clone())
        .build();
    let footer = EmbedFooterInput::builder().text(footer).build();

    // NOTE: The setters on bon builders return distinct types per field set,
    // so the link and link-less variants are built separately.
    Some(match result.context_link.as_deref() {
        Some(link) if !link.is_empty() => RichEmbed::builder()
            .title(title)
            .url(link)
            .image(image)
            .footer(footer)
            .build(),
        _ => RichEmbed::builder()
            .title(title)
            .image(image)
            .footer(footer)
            .build(),
    })
}

/// One tracked image message: its result list behind a per-message lock.
#[derive(Debug)]
pub struct ImageResultsEntry {
    state: tokio::sync::Mutex<ImageResults>,
}

impl ImageResultsEntry {
    /// Locks the entry so flips of the same message are applied in order.
    pub async fn lock(&self) -> tokio::sync::MutexGuard<'_, ImageResults> {
        self.state.lock().await
    }
}

/// The in-memory map of browsable image messages, bounded to
/// [`MAX_TRACKED_MESSAGES`] entries (oldest evicted first).
#[derive(Debug, Default)]
pub struct ImageResultsState {
    entries: dashmap::DashMap<Id<MessageMarker>, Arc<ImageResultsEntry>>,
    /// Insertion order of `entries`, used to evict the oldest entry.
    order: std::sync::Mutex<VecDeque<Id<MessageMarker>>>,
}

impl ImageResultsState {
    /// Tracks `results` under the bot message `message_id`, evicting the
    /// oldest entry when the bound would be exceeded.
    pub fn insert(&self, message_id: Id<MessageMarker>, results: ImageResults) {
        let entry = Arc::new(ImageResultsEntry {
            state: tokio::sync::Mutex::new(results),
        });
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

    /// The tracked entry for `message_id`, if the search is still remembered.
    #[must_use]
    pub fn get(&self, message_id: Id<MessageMarker>) -> Option<Arc<ImageResultsEntry>> {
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

/// Adds one control reaction to a message. Best effort: logs and ignores a
/// failure so a missing reaction never fails the image post.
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
        tracing::debug!(?err, %message_id, emoji, "Failed to add an image-browse reaction");
    }
}

/// Edits the image message in place with a fresh embed.
async fn edit_message(
    fluxer: &Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
    embed: RichEmbed,
) -> Result<()> {
    let body = EditMessageBody::builder()
        .embeds(vec![embed])
        .allowed_mentions(crate::mentions::suppressed())
        .build();
    let request = EditMessage {
        channel_id,
        message_id,
        body,
    };
    crate::error::execute(fluxer.get_http_client().execute(request).await)
        .or_raise(|| AppError::internal("Failed to edit the image message"))?;
    Ok(())
}

/// Removes the user's tap after it was handled, so the arrow can be pressed
/// again. Best effort: a bot without Manage Messages cannot remove another
/// user's reaction; that tap simply stays and is logged at debug level.
async fn clear_user_reaction(
    fluxer: &Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
    emoji: &Emoji,
    user_id: Id<UserMarker>,
) {
    let request = DeleteReaction::builder()
        .channel_id(channel_id)
        .message_id(message_id)
        .reaction(Reaction::from(emoji.clone()))
        .target(user_id)
        .build();
    if let Err(err) = crate::error::execute(fluxer.get_http_client().execute(request).await) {
        tracing::debug!(?err, %message_id, "Failed to remove an image-browse reaction");
    }
}

/// Handles a reaction on an `!image` result message: an arrow tap flips the
/// message to the neighbouring result, and the tap is cleared.
///
/// Anything else (another emoji, a message that is not a tracked image post,
/// the bot's own control reactions) is ignored. Anyone may flip the arrows.
pub async fn handle_reaction_add(
    app: &BotContext,
    fluxer: &Context,
    event: &CachedMessageReactionAdd,
) -> Result<()> {
    // Ignore the bot's own reactions: the control arrows are added by the bot,
    // and their reaction-add events must not trigger a flip.
    if event.user_id == app.config.user_id {
        return Ok(());
    }

    let Some(direction) = reaction_direction(&event.emoji) else {
        return Ok(());
    };
    let Some(entry) = app.image_results.get(event.message_id) else {
        return Ok(());
    };

    // The per-message lock is held across the edit so two quick taps are
    // applied (and rendered) in order instead of racing.
    let mut results = entry.lock().await;
    let target = results.target_index(direction);

    // The new index is only committed after the edit succeeds, so a failed
    // edit (for example a deleted message) leaves the stored position where
    // the message still shows it.
    let mut next = results.clone();
    next.index = target;
    let Some(embed) = build_embed(&next) else {
        return Ok(());
    };
    tracing::debug!(
        message_id = %event.message_id,
        requester = %results.requester,
        ?direction,
        index = target,
        "Flipping an image search result"
    );
    edit_message(fluxer, event.channel_id, event.message_id, embed).await?;
    results.index = target;
    drop(results);

    clear_user_reaction(
        fluxer,
        event.channel_id,
        event.message_id,
        &event.emoji,
        event.user_id,
    )
    .await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use fluxer_neptunium::model::{
        guild::Emoji,
        id::{
            Id,
            marker::{EmojiMarker, UserMarker},
        },
    };

    use super::{
        Direction, ImageResult, ImageResults, ImageResultsState, MAX_TRACKED_MESSAGES, NEXT_EMOJI,
        PREVIOUS_EMOJI, build_embed, next_index, previous_index, reaction_direction,
        truncate_chars,
    };

    fn sample(index: usize) -> ImageResult {
        ImageResult {
            image_url: format!("https://img.example/{index}.png"),
            title: Some(format!("Result {index}")),
            context_link: Some(format!("https://page.example/{index}")),
        }
    }

    fn results(count: usize) -> ImageResults {
        ImageResults::new(
            "cute cat".to_string(),
            (0..count).map(sample).collect(),
            Id::<UserMarker>::new(7),
        )
    }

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
    fn targets_wrap_from_both_ends() {
        let mut set = results(3);
        assert_eq!(set.target_index(Direction::Next), 1);
        assert_eq!(set.target_index(Direction::Previous), 2);

        set.index = 2;
        assert_eq!(set.target_index(Direction::Next), 0);
        assert_eq!(set.target_index(Direction::Previous), 1);
    }

    #[test]
    fn browsable_only_with_more_than_one_result() {
        assert!(!results(1).is_browsable());
        assert!(results(2).is_browsable());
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

        // Other emoji and custom emoji are not controls.
        assert_eq!(reaction_direction(&Emoji::Default("⭐".to_string())), None);
        assert_eq!(
            reaction_direction(&Emoji::Custom {
                name: "arrow".to_string(),
                id: Id::<EmojiMarker>::new(1),
                animated: false,
            }),
            None
        );
    }

    #[test]
    fn embed_shows_the_current_result_and_position() {
        let mut set = results(3);
        set.index = 1;

        let embed = build_embed(&set).expect("a result at index 1");
        assert_eq!(embed.title.as_deref(), Some("Image search: cute cat"));
        assert_eq!(embed.url.as_deref(), Some("https://page.example/1"));
        assert_eq!(
            embed.image.as_ref().and_then(|image| image.url.as_deref()),
            Some("https://img.example/1.png")
        );
        assert_eq!(
            embed.footer.as_ref().map(|f| f.text.as_str()),
            Some("2 / 3 · Result 1")
        );
    }

    #[test]
    fn embed_omits_missing_context_link_and_title() {
        let mut set = results(1);
        set.results[0].title = None;
        set.results[0].context_link = None;

        let embed = build_embed(&set).expect("a result at index 0");
        assert_eq!(embed.url, None);
        assert_eq!(
            embed.footer.as_ref().map(|f| f.text.as_str()),
            Some("1 / 1")
        );
    }

    #[test]
    fn embed_is_none_without_a_result_at_the_index() {
        assert!(build_embed(&results(0)).is_none());

        let mut set = results(2);
        set.index = 5;
        assert!(build_embed(&set).is_none());
    }

    #[test]
    fn long_titles_are_truncated_on_char_boundaries() {
        assert_eq!(truncate_chars("abc", 3), "abc");
        assert_eq!(truncate_chars("abcd", 3), "ab…");
        // Multi-byte characters are counted, not split.
        assert_eq!(truncate_chars("🐱🐱🐱", 2), "🐱…");

        let mut set = results(1);
        set.query = "q".repeat(500);
        set.results[0].title = Some("t".repeat(500));
        let embed = build_embed(&set).expect("a result at index 0");
        let title = embed.title.unwrap_or_default();
        assert_eq!(title.chars().count(), 256);
        assert!(title.ends_with('…'));
        let footer = embed.footer.map(|f| f.text).unwrap_or_default();
        assert!(footer.chars().count() <= "1 / 1 · ".chars().count() + 120);
    }

    #[test]
    fn state_evicts_the_oldest_entry_beyond_the_bound() {
        let state = ImageResultsState::default();
        for id in 1..=(MAX_TRACKED_MESSAGES as u64 + 5) {
            state.insert(Id::new(id), results(2));
        }

        // The five oldest messages were evicted; the newest are still there.
        for id in 1..=5 {
            assert!(
                state.get(Id::new(id)).is_none(),
                "message {id} should have been evicted"
            );
        }
        for id in 6..=(MAX_TRACKED_MESSAGES as u64 + 5) {
            assert!(
                state.get(Id::new(id)).is_some(),
                "message {id} should still be tracked"
            );
        }
    }

    #[test]
    fn removing_an_entry_frees_its_slot() {
        let state = ImageResultsState::default();
        state.insert(Id::new(1), results(2));
        state.insert(Id::new(2), results(2));

        state.remove(Id::new(1));
        assert!(state.get(Id::new(1)).is_none());
        assert!(state.get(Id::new(2)).is_some());

        // Re-inserting a removed message tracks it again.
        state.insert(Id::new(1), results(3));
        assert!(state.get(Id::new(1)).is_some());
    }
}
