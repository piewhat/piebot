//! Read-only browse commands: `!wisdoms [page]`, `!quotes [page]` and the
//! `!quote get <name>` clip upload reply.
//!
//! These fill the read-only gap in the saved-content commands: quotes were
//! write-only and a wisdom could only be listed (numbered, for the caller's own
//! entries, by DM) through the destructive `!remove` flow. The listings here
//! are guild-wide and paginated, in the same deterministic order as the
//! `!remove` listings: oldest first (`created_at ASC`, ties broken on
//! phrase/name), so a page stays stable as new entries are appended.
//!
//! `!quote <name>` plays the quote's clip (see [`crate::commands::voice`]);
//! only `!quote get <name>` uploads the clip file as an attachment, which is
//! what lives here.
//!
//! SQL note: the three read-only queries live in this module rather than in
//! `src/db/*` to keep the browse feature self-contained. They follow the same
//! conventions as the db module: `sqlx::query_scalar!` / `sqlx::query_as!`
//! with offline cache entries in `.sqlx/`, `(guild_id, phrase)` /
//! `(guild_id, name)` keys, and [`crate::db::database_error`] for failures.

use std::sync::Arc;

use fluxer_neptunium::{
    cache::CachedMessage,
    cached_payload::CachedMessageReactionAdd,
    events::context::FileUploadParams,
    http::endpoints::channel::{CreateMessageBody, EditMessageBody},
    model::id::{
        Id,
        marker::{GuildMarker, MessageMarker, UserMarker},
    },
    prelude::*,
};
use sqlx::PgPool;

use crate::{
    commands::{
        listing::{MESSAGE_CHAR_LIMIT, truncate_chars},
        paging::{self, MessageStore, NEXT_EMOJI, PREVIOUS_EMOJI},
        parse::PageArgs,
    },
    context::BotContext,
    db::database_error,
    error::Result,
    ids::DbId,
};

/// How many entries each `!wisdoms` / `!quotes` page lists.
pub const PAGE_SIZE: usize = 25;

/// Handles the `!wisdoms [page]` command: lists the guild's wisdom phrases.
pub async fn handle_wisdoms(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: PageArgs,
) -> Result<()> {
    let entries = list_guild_wisdom(&ctx.services.db, DbId::new(guild_id).as_i64()).await?;
    reply_page(
        ctx,
        fluxer,
        message,
        guild_id,
        &ctx.config.prefix,
        "wisdoms",
        "wisdom",
        &entries,
        args,
    )
    .await
}

/// Handles the `!quotes [page]` command: lists the guild's quote names.
pub async fn handle_quotes(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: PageArgs,
) -> Result<()> {
    let entries = list_guild_quotes(&ctx.services.db, DbId::new(guild_id).as_i64()).await?;
    reply_page(
        ctx,
        fluxer,
        message,
        guild_id,
        &ctx.config.prefix,
        "quotes",
        "quote",
        &entries,
        args,
    )
    .await
}

/// Replies with the requested page of a guild listing, and arms the message
/// with `⬅` / `➡` reaction arrows when the listing spans more than one page.
///
/// The entries fetched for this reply are kept as a snapshot keyed by the sent
/// message id, so flipping an arrow re-renders another page of the same
/// listing. `!quotes <page>` / `!wisdoms <page>` keeps working: the reaction
/// path renders with the same renderer.
#[allow(clippy::too_many_arguments)]
async fn reply_page(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    prefix: &str,
    command: &str,
    kind: &str,
    entries: &[String],
    args: PageArgs,
) -> Result<()> {
    // Only a listing shown at a real page of a multi-page listing gets the
    // arrows: an out-of-range page (or a bad token) renders an error message,
    // which has no page to flip away from.
    let armed = armed_page(&args, entries.len());
    let text = match args {
        PageArgs::Page { page } => render_page(command, kind, entries, page, prefix),
        PageArgs::Invalid { token } => {
            format!("`{token}` is not a valid page number. Usage: `{prefix}{command} [page]`.")
        }
    };
    let sent = crate::error::fluxer(message.reply(fluxer, text).await)?;

    let Some(page) = armed else {
        return Ok(());
    };
    ctx.paged_listings.insert(
        sent.id,
        Arc::new(PagedListingEntry {
            state: tokio::sync::Mutex::new(PagedListing {
                guild_id,
                command: command.to_string(),
                kind: kind.to_string(),
                prefix: prefix.to_string(),
                entries: entries.to_vec(),
                page,
                invoker: message.author.load().id,
            }),
        }),
    );
    paging::add_control_reaction(fluxer, sent.channel_id, sent.id, PREVIOUS_EMOJI).await;
    paging::add_control_reaction(fluxer, sent.channel_id, sent.id, NEXT_EMOJI).await;
    Ok(())
}

/// The page a listing reply was actually rendered at, if that reply should
/// carry the arrow controls: a parsed page within range of a listing that
/// spans more than one page. `None` for an invalid/out-of-range page request
/// and for a single-page listing.
#[must_use]
pub fn armed_page(args: &PageArgs, len: usize) -> Option<u32> {
    let PageArgs::Page { page } = args else {
        return None;
    };
    let total_pages = page_count(len);
    if total_pages <= 1 || *page == 0 || usize::try_from(*page).ok()? > total_pages {
        return None;
    }
    Some(*page)
}

/// One tracked guild listing behind a per-message lock.
#[derive(Debug)]
pub struct PagedListingEntry {
    state: tokio::sync::Mutex<PagedListing>,
}

impl PagedListingEntry {
    /// Locks the entry so flips of the same message are applied in order.
    pub async fn lock(&self) -> tokio::sync::MutexGuard<'_, PagedListing> {
        self.state.lock().await
    }
}

/// What a listing message needs to re-render a page: the guild's entries as
/// they were when the command ran, plus which listing command and page the
/// message currently shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PagedListing {
    /// The guild the entries belong to.
    pub guild_id: Id<GuildMarker>,
    /// The listing command's name (`quotes` / `wisdoms`), for the header.
    pub command: String,
    /// The singular noun (`quote` / `wisdom`), for the empty-list message.
    pub kind: String,
    /// The bot's command prefix, for the footer hint.
    pub prefix: String,
    /// The guild's entries, oldest first (the snapshot the command fetched).
    pub entries: Vec<String>,
    /// The 1-based page the message currently shows.
    pub page: u32,
    /// Who ran the command (logged only; anyone may flip the arrows).
    pub invoker: Id<UserMarker>,
}

impl PagedListing {
    /// What a tap in `direction` should do: render the neighbouring page, or
    /// nothing when the listing has no entries left to show.
    #[must_use]
    pub fn tap(&self, direction: paging::Direction) -> TapOutcome {
        tap_outcome(self.page, self.entries.len(), direction)
    }
}

/// The 1-based page a tap moves to from `page` across `total_pages`, wrapping
/// at both ends: previous on page 1 shows the last page and vice versa (the
/// same wrap semantics as the `!image` arrows). A degenerate range stays on
/// page 1 instead of dividing by zero.
#[must_use]
pub fn target_page(page: u32, total_pages: usize, direction: paging::Direction) -> u32 {
    if total_pages <= 1 {
        return 1;
    }
    let index = usize::try_from(page.saturating_sub(1)).unwrap_or(0) % total_pages;
    let target = paging::adjacent_index(index, total_pages, direction);
    u32::try_from(target + 1).unwrap_or(1)
}

/// The in-memory map of arrow-paged `!quotes` / `!wisdoms` messages, bounded
/// to [`paging::MAX_TRACKED_MESSAGES`] entries (oldest evicted first).
#[derive(Debug, Default)]
pub struct PagedListingState {
    store: MessageStore<PagedListingEntry>,
}

impl PagedListingState {
    /// Tracks `entry` under the bot message `message_id`, evicting the oldest
    /// entry when the bound would be exceeded.
    pub fn insert(&self, message_id: Id<MessageMarker>, entry: Arc<PagedListingEntry>) {
        self.store.insert(message_id, entry);
    }

    /// The tracked entry for `message_id`, if the listing is still remembered.
    #[must_use]
    pub fn get(&self, message_id: Id<MessageMarker>) -> Option<Arc<PagedListingEntry>> {
        self.store.get(message_id)
    }

    /// Stops tracking `message_id` (the message was deleted).
    pub fn remove(&self, message_id: Id<MessageMarker>) {
        self.store.remove(message_id);
    }
}

/// The decision a `⬅` / `➡` tap makes on a listing message: which page to
/// render next, or why nothing should change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TapOutcome {
    /// Re-render this 1-based page.
    Render(u32),
    /// Nothing to do (a single page or an empty listing with no arrows left).
    Ignore,
}

/// Decides what an arrow tap does given the current page, the entry count and
/// the direction. A listing that shrank to a single page (or emptied) is
/// re-rendered as page 1 rather than panicking; an empty listing has nothing
/// to re-render, so the tap is ignored.
#[must_use]
pub fn tap_outcome(page: u32, len: usize, direction: paging::Direction) -> TapOutcome {
    if len == 0 {
        return TapOutcome::Ignore;
    }
    let total_pages = page_count(len);
    if total_pages <= 1 {
        // Single page: the arrows should not exist, but re-render page 1
        // rather than leaving a stale page on screen.
        return TapOutcome::Render(1);
    }
    TapOutcome::Render(target_page(page, total_pages, direction))
}

/// Handles a reaction on a tracked `!quotes` / `!wisdoms` listing message: an
/// arrow tap re-renders the neighbouring page in place and clears the tap.
///
/// Anything else (another emoji, an untracked message, the bot's own control
/// reactions) is ignored. Anyone may flip the arrows.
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

    let Some(direction) = paging::reaction_direction(&event.emoji) else {
        return Ok(());
    };
    let Some(entry) = app.paged_listings.get(event.message_id) else {
        return Ok(());
    };

    // The per-message lock is held across the edit so two quick taps are
    // applied (and rendered) in order instead of racing.
    let mut listing = entry.lock().await;
    let TapOutcome::Render(target) = listing.tap(direction) else {
        return Ok(());
    };

    let text = render_page(
        &listing.command,
        &listing.kind,
        &listing.entries,
        target,
        &listing.prefix,
    );
    tracing::debug!(
        message_id = %event.message_id,
        guild = %listing.guild_id,
        invoker = %listing.invoker,
        command = %listing.command,
        ?direction,
        page = target,
        "Flipping a listing page"
    );

    // The new page is only committed after the edit succeeds, so a failed edit
    // (for example a deleted message) leaves the stored page where the message
    // still shows it.
    let body = EditMessageBody::builder()
        .content(text)
        .allowed_mentions(crate::mentions::suppressed())
        .build();
    paging::edit_message(fluxer, event.channel_id, event.message_id, body).await?;
    listing.page = target;
    drop(listing);

    paging::clear_user_reaction(
        fluxer,
        event.channel_id,
        event.message_id,
        &event.emoji,
        event.user_id,
    )
    .await;
    Ok(())
}

/// Handles `!quote get <name>`: uploads the quote's clip file and replies with
/// the message carrying it as an attachment. No playback and no voice-presence
/// gate: it is a plain text reply with a file, so it works from anywhere.
pub async fn handle_quote_get(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    name: &str,
) -> Result<()> {
    let prefix = &ctx.config.prefix;
    let name = name.trim();
    if name.is_empty() {
        let msg = format!(
            "Usage: `{prefix}quote get <name>` — e.g. `{prefix}quote get pie`. \
             Use `{prefix}quotes` to list this server's quotes."
        );
        crate::error::fluxer(message.reply(fluxer, msg).await)?;
        return Ok(());
    }

    let row = find_quote(&ctx.services.db, DbId::new(guild_id).as_i64(), name).await?;
    let Some(row) = row else {
        crate::error::fluxer(message.reply(fluxer, "Quote not found.").await)?;
        return Ok(());
    };

    // The same resolution (and validation) `!quote <name>` uses: the row's
    // `url` is a bare filename in QUOTES_DIR, never a URL.
    let quotes = crate::voice::quote::QuotesDir::from_env();
    let path = match crate::voice::quote::resolve(&quotes, &row.name, &row.url) {
        Ok(path) => path,
        Err(err) => {
            crate::error::fluxer(message.reply(fluxer, err.to_string()).await)?;
            return Ok(());
        }
    };

    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(&row.url)
        .to_string();
    let bytes = match tokio::fs::read(&path).await {
        Ok(bytes) => bytes,
        Err(err) => {
            tracing::warn!(path = %path.display(), error = %err, "Failed to read the quote clip");
            let err = crate::voice::quote::ClipError::Unreadable {
                name: row.name.clone(),
            };
            crate::error::fluxer(message.reply(fluxer, err.to_string()).await)?;
            return Ok(());
        }
    };

    // Upload the clip: the API hands back a presigned upload URL (and the
    // upload filename) which the client PUTs the bytes to, yielding the
    // `AttachmentRequest` that the message body carries.
    let upload = FileUploadParams::builder()
        .filename(file_name.clone())
        .content_type(clip_content_type(&file_name))
        .file_data(bytes)
        .build();
    let attachment = crate::error::fluxer(fluxer.upload_file(message.channel_id, upload).await)?;

    let body = CreateMessageBody::builder()
        .content(row.name.clone())
        .allowed_mentions(crate::mentions::suppressed())
        .attachments(vec![attachment])
        .build();
    crate::error::fluxer(message.reply(fluxer, body).await)?;
    Ok(())
}

/// The content type announced for an uploaded quote clip, from its filename's
/// extension. Anything unrecognised is a generic binary.
///
/// Pure so the mapping is unit-testable.
#[must_use]
fn clip_content_type(file_name: &str) -> &'static str {
    let ext = std::path::Path::new(file_name)
        .extension()
        .and_then(|ext| ext.to_str())
        .map(str::to_ascii_lowercase);
    match ext.as_deref() {
        Some("mp3") => "audio/mpeg",
        Some("ogg" | "opus") => "audio/ogg",
        Some("wav") => "audio/wav",
        Some("m4a") => "audio/mp4",
        Some("flac") => "audio/flac",
        _ => "application/octet-stream",
    }
}

/// A quote row as read for `!quote get <name>` and `!quote <name>`.
#[derive(Debug, Clone)]
pub struct QuoteRow {
    /// The user who added the quote. Kept in the row mapping (and shown by the
    /// listing paths); `!quote` itself only needs the name and the url.
    #[expect(
        dead_code,
        reason = "selected by the quote query; the clip reply does not show it"
    )]
    pub user_id: i64,
    /// The quote's name.
    pub name: String,
    /// The quote's clip filename inside `QUOTES_DIR`.
    pub url: String,
    /// When the quote was added.
    #[expect(
        dead_code,
        reason = "selected by the quote query; the clip reply does not show it"
    )]
    pub created_at: sqlx::types::time::OffsetDateTime,
}

/// Lists every wisdom phrase in `guild_id`, oldest first.
async fn list_guild_wisdom(db: &PgPool, guild_id: i64) -> Result<Vec<String>> {
    let rows = sqlx::query_scalar!(
        r#"SELECT phrase FROM wisdom WHERE guild_id = $1 ORDER BY created_at ASC, phrase ASC"#,
        guild_id
    )
    .fetch_all(db)
    .await
    .map_err(database_error)?;

    Ok(rows)
}

/// Lists every quote name in `guild_id`, oldest first.
pub async fn list_guild_quotes(db: &PgPool, guild_id: i64) -> Result<Vec<String>> {
    let rows = sqlx::query_scalar!(
        r#"SELECT name FROM quote WHERE guild_id = $1 ORDER BY created_at ASC, name ASC"#,
        guild_id
    )
    .fetch_all(db)
    .await
    .map_err(database_error)?;

    Ok(rows)
}

/// Looks up the quote named `name` (case-sensitively) in `guild_id`.
pub async fn find_quote(db: &PgPool, guild_id: i64, name: &str) -> Result<Option<QuoteRow>> {
    sqlx::query_as!(
        QuoteRow,
        r#"SELECT user_id, name, url, created_at FROM quote WHERE guild_id = $1 AND name = $2"#,
        guild_id,
        name
    )
    .fetch_optional(db)
    .await
    .map_err(database_error)
}

/// The number of pages a listing of `len` entries spans (at least 1).
#[must_use]
pub fn page_count(len: usize) -> usize {
    len.div_ceil(PAGE_SIZE).max(1)
}

/// Whether `kind` is a mass noun that takes no plural suffix.
///
/// Matches the `listing` module's convention: "wisdom" is a mass noun
/// ("no wisdom saved"), every other kind ("quote") takes a regular plural.
fn is_mass_noun(kind: &str) -> bool {
    kind == "wisdom"
}

/// The plural of `kind` for use in messages ("wisdom" / "quotes").
fn plural(kind: &str) -> String {
    if is_mass_noun(kind) {
        kind.to_string()
    } else {
        format!("{kind}s")
    }
}

/// Renders one page of a guild listing.
///
/// `command` is the listing command's name (`wisdoms` / `quotes`) and `kind`
/// the singular noun (`wisdom` / `quote`) for the empty-list message. The
/// message never exceeds [`MESSAGE_CHAR_LIMIT`] characters and never drops an
/// entry from the page: the page's body budget is shared out across its lines,
/// and an entry too long for its share is truncated with an ellipsis (its
/// number is still shown).
#[must_use]
pub fn render_page(
    command: &str,
    kind: &str,
    entries: &[String],
    page: u32,
    prefix: &str,
) -> String {
    if entries.is_empty() {
        return if is_mass_noun(kind) {
            format!("No {kind} is saved in this server yet.")
        } else {
            format!("No {kind}s are saved in this server yet.")
        };
    }

    let total_pages = page_count(entries.len());
    let page_index = usize::try_from(page).unwrap_or(usize::MAX);
    if page_index == 0 || page_index > total_pages {
        let page_suffix = if total_pages == 1 { "" } else { "s" };
        return format!(
            "There is no page {page}: this server has {} {} across {total_pages} page{page_suffix}.",
            entries.len(),
            plural(kind),
        );
    }

    let start = (page_index - 1) * PAGE_SIZE;
    let end = (start + PAGE_SIZE).min(entries.len());
    let page_entries = &entries[start..end];

    let header = format!("**{command} in this server** (page {page}/{total_pages})\n");
    let hint = page_hint(command, prefix, page_index, total_pages).unwrap_or_default();

    // The page's body budget: everything left after the header and the footer
    // hint. Shared out fairly across the page's lines so every entry is shown
    // (short ones in full; long ones truncated to their fair share).
    let body_budget =
        MESSAGE_CHAR_LIMIT.saturating_sub(header.chars().count() + hint.chars().count());
    let lines = fit_entries(page_entries, start, body_budget);

    let mut message = header;
    for (offset, line) in lines.iter().enumerate() {
        message.push_str(&format!("{}. {line}\n", start + offset + 1));
    }
    message.push_str(&hint);
    message
}

/// Fits the page's `entries` (whose first 1-based number is `start + 1`) into
/// `budget` characters of body lines, returning the text of each line.
///
/// Fair share (water-filling): entries short enough for an even split keep
/// their full text and their unused budget rolls down to the entries that need
/// more; longer entries are truncated to the resulting share with an ellipsis.
/// Every entry gets exactly one line, so nothing on the page is dropped.
fn fit_entries(entries: &[String], start: usize, budget: usize) -> Vec<String> {
    let count = entries.len();
    if count == 0 {
        return Vec::new();
    }

    // The cost of a line's number prefix (`"N. "`, 1-based) and its newline.
    let number_cost: Vec<usize> = (0..count)
        .map(|i| format!("{}. ", start + i + 1).chars().count() + 1)
        .collect();

    let mut lines: Vec<Option<String>> = vec![None; count];
    let mut pending: Vec<usize> = (0..count).collect();
    let mut remaining = budget;

    // Lock in every entry that fits in an even split of what is left; repeat
    // with the new, larger share for the entries that do not.
    loop {
        let share = remaining / pending.len().max(1);
        let mut next: Vec<usize> = Vec::new();
        let mut settled = false;
        for &index in &pending {
            let available = share.saturating_sub(number_cost[index]);
            if entries[index].chars().count() <= available {
                remaining =
                    remaining.saturating_sub(entries[index].chars().count() + number_cost[index]);
                lines[index] = Some(entries[index].clone());
                settled = true;
            } else {
                next.push(index);
            }
        }
        if next.is_empty() {
            break;
        }
        if !settled {
            // None of the rest fits the share: truncate each to it.
            let share = remaining / next.len();
            for &index in &next {
                let available = share.saturating_sub(number_cost[index]).max(1);
                lines[index] = Some(truncate_chars(&entries[index], available));
            }
            break;
        }
        pending = next;
    }

    lines
        .into_iter()
        .enumerate()
        .map(|(i, line)| {
            line.unwrap_or_else(|| {
                // Defensive: every index is visited by the loop above.
                truncate_chars(&entries[i], 1)
            })
        })
        .collect()
}

/// The footer hint linking the adjacent pages, or `None` when there is only
/// one page. Both the command form and the reaction arrows are offered: the
/// commands always work, the arrows when the message was armed with them (the
/// length of this hint is part of the budget `render_page` reserves, so a
/// longer hint never pushes the message past the limit).
fn page_hint(command: &str, prefix: &str, page: usize, total_pages: usize) -> Option<String> {
    if total_pages <= 1 {
        return None;
    }
    let mut hints: Vec<String> = Vec::new();
    if page < total_pages {
        hints.push(format!("Next: `{prefix}{command} {}`", page + 1));
    }
    if page > 1 {
        hints.push(format!("Previous: `{prefix}{command} {}`", page - 1));
    }
    (!hints.is_empty()).then(|| {
        format!(
            "\n{} · react {} / {}",
            hints.join(" · "),
            PREVIOUS_EMOJI,
            NEXT_EMOJI
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("entry number {i}")).collect()
    }

    #[test]
    fn page_count_is_at_least_one() {
        assert_eq!(page_count(0), 1);
        assert_eq!(page_count(1), 1);
        assert_eq!(page_count(PAGE_SIZE), 1);
        assert_eq!(page_count(PAGE_SIZE + 1), 2);
        assert_eq!(page_count(PAGE_SIZE * 3), 3);
    }

    #[test]
    fn empty_listing_says_so() {
        let text = render_page("wisdoms", "wisdom", &[], 1, "!");
        assert_eq!(text, "No wisdom is saved in this server yet.");
        let text = render_page("quotes", "quote", &[], 1, "!");
        assert_eq!(text, "No quotes are saved in this server yet.");
    }

    #[test]
    fn first_page_lists_numbered_entries() {
        let list = entries(3);
        let text = render_page("wisdoms", "wisdom", &list, 1, "!");
        assert!(text.starts_with("**wisdoms in this server** (page 1/1)\n"));
        assert!(text.contains("1. entry number 0\n"));
        assert!(text.contains("2. entry number 1\n"));
        assert!(text.contains("3. entry number 2\n"));
        // Single page: no page-nav hints.
        assert!(!text.contains("Next:"));
        assert!(!text.contains("Previous:"));
    }

    #[test]
    fn later_pages_keep_global_numbering_and_nav_hints() {
        let list = entries(PAGE_SIZE * 2 + 1);
        let total = page_count(list.len());
        let text = render_page("quotes", "quote", &list, 2, "?");
        assert!(text.contains(&format!("(page 2/{total})")));
        // Second page starts at PAGE_SIZE + 1 and does not repeat page 1.
        assert!(text.contains(&format!("{}. entry number {PAGE_SIZE}", PAGE_SIZE + 1)));
        assert!(!text.contains("1. entry number 0"));
        // Prefix-aware navigation.
        assert!(text.contains("Next: `?quotes 3`"));
        assert!(text.contains("Previous: `?quotes 1`"));
    }

    #[test]
    fn out_of_range_page_is_reported() {
        let list = entries(3);
        let text = render_page("wisdoms", "wisdom", &list, 5, "!");
        assert!(text.contains("no page 5"));
        assert!(text.contains("3 wisdom"));
        assert!(text.contains("1 page"));
        // "wisdom" is a mass noun: no "wisdoms" in the message.
        assert!(!text.contains("3 wisdoms"));
    }

    #[test]
    fn quote_plural_uses_regular_plural() {
        let list = entries(3);
        let text = render_page("quotes", "quote", &list, 5, "!");
        assert!(text.contains("3 quotes"));
    }

    #[test]
    fn page_never_exceeds_message_limit() {
        let huge: Vec<String> = (0..PAGE_SIZE)
            .map(|i| format!("{i}-{}", "x".repeat(5000)))
            .collect();
        let text = render_page("wisdoms", "wisdom", &huge, 1, "!");
        assert!(text.chars().count() <= MESSAGE_CHAR_LIMIT);
        assert!(text.contains("1. "));
        assert!(text.contains('…'));
        // Every entry on the page is still shown, not dropped.
        for i in 0..PAGE_SIZE {
            assert!(
                text.contains(&format!("{}. {i}-", i + 1)),
                "entry {i} missing from the page"
            );
        }
    }

    #[test]
    fn short_entries_keep_their_full_text_next_to_long_ones() {
        // One enormous entry must not cost the others their text.
        let mut list = vec![
            "short one".to_string(),
            "y".repeat(5000),
            "short two".to_string(),
        ];
        list.extend(entries(5));
        let text = render_page("quotes", "quote", &list, 1, "!");
        assert!(text.chars().count() <= MESSAGE_CHAR_LIMIT);
        assert!(text.contains("1. short one\n"));
        assert!(text.contains("3. short two\n"));
        // The long entry is truncated, not dropped.
        assert!(text.contains("2. yyy"));
        assert!(text.contains('…'));
        // And the entries after it are intact.
        assert!(text.contains("4. entry number 0\n"));
    }

    #[test]
    fn fit_entries_never_drops_or_overflows() {
        let entries: Vec<String> = (0..10).map(|i| format!("entry {i}")).collect();
        // 10 lines of "N. entry N\n" (11 chars each) fit in 110 exactly.
        let lines = fit_entries(&entries, 0, 110);
        assert_eq!(lines.len(), 10);
        assert_eq!(lines[0], "entry 0");
        let total: usize = lines
            .iter()
            .enumerate()
            .map(|(i, line)| format!("{}. {line}\n", i + 1).chars().count())
            .sum();
        assert!(total <= 110, "total {total} exceeds budget");

        // With less budget the entries are truncated, never dropped, and the
        // budget is still respected.
        let lines = fit_entries(&entries, 0, 100);
        assert_eq!(lines.len(), 10);
        let total: usize = lines
            .iter()
            .enumerate()
            .map(|(i, line)| format!("{}. {line}\n", i + 1).chars().count())
            .sum();
        assert!(total <= 100, "total {total} exceeds budget");
        assert!(lines[0].ends_with('…'));

        // A budget too small even for the prefixes still yields one line each.
        let lines = fit_entries(&entries, 0, 5);
        assert_eq!(lines.len(), 10);
    }

    #[test]
    fn an_uploaded_clip_announces_its_audio_type() {
        for (file_name, expected) in [
            ("pie.mp3", "audio/mpeg"),
            ("pie.MP3", "audio/mpeg"),
            ("pie.ogg", "audio/ogg"),
            ("pie.opus", "audio/ogg"),
            ("pie.wav", "audio/wav"),
            ("pie.m4a", "audio/mp4"),
            ("pie.flac", "audio/flac"),
        ] {
            assert_eq!(clip_content_type(file_name), expected, "{file_name}");
        }
        // No extension (or an unknown one) is a generic binary.
        for file_name in ["pie", "pie.txt"] {
            assert_eq!(clip_content_type(file_name), "application/octet-stream");
        }
    }

    #[test]
    fn arrow_taps_wrap_between_the_first_and_last_page() {
        // Three pages: next from 1 is 2, previous from 1 wraps to 3, and next
        // from the last page wraps back to 1.
        assert_eq!(target_page(1, 3, paging::Direction::Next), 2);
        assert_eq!(target_page(1, 3, paging::Direction::Previous), 3);
        assert_eq!(target_page(3, 3, paging::Direction::Next), 1);
        assert_eq!(target_page(2, 3, paging::Direction::Previous), 1);
        // A single page (or none) stays on page 1.
        assert_eq!(target_page(1, 1, paging::Direction::Next), 1);
        assert_eq!(target_page(1, 0, paging::Direction::Previous), 1);
    }

    #[test]
    fn tap_outcome_renders_the_neighbouring_page() {
        let len = PAGE_SIZE * 3;
        assert_eq!(
            tap_outcome(1, len, paging::Direction::Next),
            TapOutcome::Render(2)
        );
        assert_eq!(
            tap_outcome(1, len, paging::Direction::Previous),
            TapOutcome::Render(3)
        );
        // A listing that shrank to one page re-renders page 1, and an empty
        // one has nothing to render.
        assert_eq!(
            tap_outcome(2, 1, paging::Direction::Next),
            TapOutcome::Render(1)
        );
        assert_eq!(
            tap_outcome(1, 0, paging::Direction::Next),
            TapOutcome::Ignore
        );
    }

    #[test]
    fn arrows_are_armed_only_for_a_real_page_of_a_multi_page_listing() {
        let multi = PAGE_SIZE * 2;
        assert_eq!(armed_page(&PageArgs::Page { page: 1 }, multi), Some(1));
        assert_eq!(armed_page(&PageArgs::Page { page: 2 }, multi), Some(2));
        // Out of range, zero, an invalid token, or a single page: no arrows.
        assert_eq!(armed_page(&PageArgs::Page { page: 3 }, multi), None);
        assert_eq!(armed_page(&PageArgs::Page { page: 0 }, multi), None);
        assert_eq!(
            armed_page(
                &PageArgs::Invalid {
                    token: "abc".to_string()
                },
                multi
            ),
            None
        );
        assert_eq!(armed_page(&PageArgs::Page { page: 1 }, PAGE_SIZE), None);
    }

    #[test]
    fn footer_hint_keeps_the_command_form_and_mentions_the_arrows() {
        let list = entries(PAGE_SIZE * 2 + 1);
        let text = render_page("quotes", "quote", &list, 2, "!");
        // The command form still works and is still advertised.
        assert!(text.contains("Next: `!quotes 3`"));
        assert!(text.contains("Previous: `!quotes 1`"));
        // Both arrows are named, and the message still fits the budget.
        assert!(text.contains(PREVIOUS_EMOJI));
        assert!(text.contains(NEXT_EMOJI));
        assert!(text.chars().count() <= MESSAGE_CHAR_LIMIT);
    }

    #[test]
    fn a_single_page_listing_carries_no_hint_at_all() {
        let text = render_page("quotes", "quote", &entries(PAGE_SIZE), 1, "!");
        assert!(!text.contains("Next:"));
        assert!(!text.contains(PREVIOUS_EMOJI));
    }

    fn listing(n: usize) -> Arc<PagedListingEntry> {
        Arc::new(PagedListingEntry {
            state: tokio::sync::Mutex::new(PagedListing {
                guild_id: Id::new(9),
                command: "quotes".to_string(),
                kind: "quote".to_string(),
                prefix: "!".to_string(),
                entries: entries(n),
                page: 1,
                invoker: Id::new(7),
            }),
        })
    }

    #[test]
    fn listing_state_tracks_bound_and_removes_entries() {
        let state = PagedListingState::default();
        state.insert(Id::new(1), listing(PAGE_SIZE * 2));
        state.insert(Id::new(2), listing(PAGE_SIZE * 2));
        assert!(state.get(Id::new(1)).is_some());

        state.remove(Id::new(1));
        assert!(state.get(Id::new(1)).is_none());
        assert!(state.get(Id::new(2)).is_some());

        // Beyond the bound the oldest listing is evicted.
        let last = 10 + paging::MAX_TRACKED_MESSAGES as u64;
        for id in 10..=last {
            state.insert(Id::new(id), listing(PAGE_SIZE * 2));
        }
        assert!(state.get(Id::new(2)).is_none());
        // The newest listing is still tracked.
        assert!(state.get(Id::new(last)).is_some());
    }

    #[tokio::test]
    async fn a_tracked_listing_renders_the_neighbouring_page() {
        let state = PagedListingState::default();
        state.insert(Id::new(1), listing(PAGE_SIZE * 2));
        let entry = state.get(Id::new(1)).expect("tracked");
        let listing = entry.lock().await;
        let TapOutcome::Render(target) = listing.tap(paging::Direction::Next) else {
            panic!("expected a page to render");
        };
        let text = render_page(
            &listing.command,
            &listing.kind,
            &listing.entries,
            target,
            &listing.prefix,
        );
        assert!(text.contains("(page 2/2)"));
        assert!(text.contains(&format!("{}. entry number {PAGE_SIZE}", PAGE_SIZE + 1)));
    }
}
