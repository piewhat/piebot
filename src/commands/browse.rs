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

use fluxer_neptunium::{
    cache::CachedMessage,
    events::context::FileUploadParams,
    http::endpoints::channel::CreateMessageBody,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};
use sqlx::PgPool;

use crate::{
    commands::{
        listing::{MESSAGE_CHAR_LIMIT, truncate_chars},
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
        fluxer,
        message,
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
        fluxer,
        message,
        &ctx.config.prefix,
        "quotes",
        "quote",
        &entries,
        args,
    )
    .await
}

async fn reply_page(
    fluxer: &Context,
    message: &CachedMessage,
    prefix: &str,
    command: &str,
    kind: &str,
    entries: &[String],
    args: PageArgs,
) -> Result<()> {
    let text = match args {
        PageArgs::Page { page } => render_page(command, kind, entries, page, prefix),
        PageArgs::Invalid { token } => {
            format!("`{token}` is not a valid page number. Usage: `{prefix}{command} [page]`.")
        }
    };
    crate::error::fluxer(message.reply(fluxer, text).await)?;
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
/// one page.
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
    (!hints.is_empty()).then(|| format!("\n{}", hints.join(" · ")))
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
}
