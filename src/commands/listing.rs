//! Pure logic for the numbered-list remove flow: stable numbering over a
//! caller's own entries, and chunking the numbered list into messages that
//! fit the platform's message-length limit.
//!
//! Stability strategy (documented): there is **no cache**. Every listing —
//! and every `!remove <kind> <number>` — refetches the caller's entries
//! under the same deterministic ordering (`ORDER BY created_at ASC, phrase
//! ASC` / `ORDER BY created_at ASC, name ASC`). The number N always means
//! "the Nth entry of that ordering", so a number stays correct as long as the
//! ordering does not change. Ordering by creation time keeps existing numbers
//! stable when new entries are appended; the phrase/name tie-breaker makes
//! the order total even for rows created in the same instant. Entries removed
//! between listing and removal can still shift numbers; a number that is
//! simply out of range is answered with a "list again" message. This
//! stateless mapping can never delete the wrong — or someone else's — entry,
//! and never goes stale across bot restarts.

/// The maximum length of a single message on Fluxer (matching Discord's).
pub const MESSAGE_CHAR_LIMIT: usize = 2000;

/// Whether `kind` is a mass noun that takes no plural suffix.
///
/// "wisdom" is the odd one out: "your wisdoms" reads poorly, so prose says
/// "your wisdom" / "no wisdom saved" instead. Every other kind ("quote")
/// takes a regular plural.
fn is_mass_noun(kind: &str) -> bool {
    kind == "wisdom"
}

/// The subject of a listing heading: `"Your wisdom"` / `"Your quotes"`.
#[must_use]
fn listing_subject(kind: &str) -> String {
    if is_mass_noun(kind) {
        format!("Your {kind}")
    } else {
        format!("Your {kind}s")
    }
}

/// The message a caller gets when they have no entries of `kind` in this
/// server.
#[must_use]
pub fn empty_listing_message(kind: &str) -> String {
    if is_mass_noun(kind) {
        format!("You have no {kind} saved in this server.")
    } else {
        format!("You have no {kind}s in this server.")
    }
}

/// The header line of a listing message: index 0 is the first message of a
/// listing, later indices are continuations.
#[must_use]
pub fn listing_header(kind: &str, chunk_index: usize) -> String {
    let subject = listing_subject(kind);
    if chunk_index == 0 {
        format!("{subject} in this server:\n")
    } else {
        format!("{subject} in this server (continued):\n")
    }
}

/// The footer of a listing message.
#[must_use]
pub fn listing_footer(prefix: &str) -> String {
    format!(
        "\n\nRemove one with its number: `{prefix}remove <kind> <number>` (here or in the server)."
    )
}

/// Renders one listing line: `"{number}. {entry}\n"`.
#[must_use]
pub fn render_entry(number: usize, entry: &str) -> String {
    format!("{number}. {entry}\n")
}

/// Truncates a string to at most `max_chars` characters (never splitting a
/// UTF-8 boundary), appending an ellipsis when it cut something off.
#[must_use]
pub fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    // One character is left for the ellipsis.
    let keep = max_chars.saturating_sub(1);
    let truncated: String = text.chars().take(keep).collect();
    format!("{truncated}…")
}

/// The fixed (header + footer) cost of a listing message.
fn message_overhead(prefix: &str, kind: &str, chunk_index: usize) -> usize {
    listing_header(kind, chunk_index).chars().count() + listing_footer(prefix).chars().count()
}

/// Splits entries into listing messages such that no message exceeds
/// [`MESSAGE_CHAR_LIMIT`] characters, keeping each entry's true 1-based
/// number wherever it lands.
///
/// Greedy: entries are appended to the current message until the next line
/// would overflow, then a new (continued) message starts. An entry whose
/// line alone cannot fit even in a fresh message is truncated — its number
/// is still shown.
#[must_use]
pub fn chunk_listings(prefix: &str, kind: &str, entries: &[String]) -> Vec<String> {
    if entries.is_empty() {
        return vec![empty_listing_message(kind)];
    }

    let mut messages: Vec<String> = Vec::new();
    // The body lines of the message currently being built, already
    // correctly numbered.
    let mut body = String::new();

    for (index, entry) in entries.iter().enumerate() {
        let number = index + 1;
        let chunk_index = messages.len();
        let overhead = message_overhead(prefix, kind, chunk_index);

        // Would this line overflow the current (or a fresh) message?
        let line_chars = render_entry(number, entry).chars().count();
        if !body.is_empty() && overhead + body.chars().count() + line_chars > MESSAGE_CHAR_LIMIT {
            messages.push(finish_message(prefix, kind, chunk_index, &body));
            body.clear();
        }

        // In a fresh message, an enormous entry may still not fit: truncate
        // it so the line — and its number — are shown.
        let overhead = message_overhead(prefix, kind, messages.len());
        let line = render_entry(number, entry);
        let room = MESSAGE_CHAR_LIMIT.saturating_sub(overhead + body.chars().count());
        let line = if line.chars().count() > room {
            // Budget for the entry: everything left minus "N. " and "\n".
            let entry_budget = room.saturating_sub(number.to_string().len() + 3);
            render_entry(number, &truncate_chars(entry, entry_budget))
        } else {
            line
        };

        body.push_str(&line);
    }
    if !body.is_empty() {
        messages.push(finish_message(prefix, kind, messages.len(), &body));
    }
    messages
}

/// Wraps finished body lines in header and footer.
fn finish_message(prefix: &str, kind: &str, chunk_index: usize, body: &str) -> String {
    let mut message = listing_header(kind, chunk_index);
    message.push_str(body);
    message.push_str(&listing_footer(prefix));
    message
}

/// Maps a 1-based listing number (as rendered by [`render_entry`]) to its
/// 0-based index into the ordered entries. `None` when `number` is not a
/// valid listing number (0).
#[must_use]
pub fn number_to_index(number: u32) -> Option<usize> {
    let number = usize::try_from(number).ok()?;
    number.checked_sub(1)
}

/// The message a caller gets when their `!remove <kind> <number>` number is
/// out of range for their current list.
#[must_use]
pub fn stale_number_message(prefix: &str, kind: &str, number: u32, count: usize) -> String {
    if count == 0 {
        return format!(
            "{} Nothing to remove by number.",
            empty_listing_message(kind)
        );
    }
    let entry = if count == 1 { "entry" } else { "entries" };
    format!(
        "There is no entry #{number} in your list (you have {count} {entry}). \
         List again with `{prefix}remove {kind}` to see the current numbers."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_listing_says_so_without_a_wisdoms_plural() {
        let chunks = chunk_listings("!", "wisdom", &[]);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0], "You have no wisdom saved in this server.");
        assert!(!chunks[0].contains("wisdoms"));
    }

    #[test]
    fn empty_quote_listing_says_so() {
        let chunks = chunk_listings("!", "quote", &[]);
        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].contains("no quotes"));
    }

    #[test]
    fn listing_numbers_are_one_based() {
        let entries = vec!["alpha".to_string(), "beta".to_string()];
        let chunks = chunk_listings("!", "quote", &entries);
        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].starts_with("Your quotes in this server:"));
        assert!(chunks[0].contains("1. alpha"));
        assert!(chunks[0].contains("2. beta"));
        assert!(chunks[0].ends_with(&listing_footer("!")));
    }

    #[test]
    fn wisdom_heading_uses_the_mass_noun() {
        let entries = vec!["be excellent".to_string()];
        let chunks = chunk_listings("!", "wisdom", &entries);
        assert!(chunks[0].starts_with("Your wisdom in this server:"));
        assert!(!chunks[0].contains("wisdoms"));
    }

    #[test]
    fn footer_uses_the_configured_prefix() {
        let footer = listing_footer("?");
        assert!(footer.contains("`?remove <kind> <number>`"));
        assert!(!footer.contains("!remove"));
    }

    #[test]
    fn chunkings_keep_every_entry_and_true_numbers() {
        let entries: Vec<String> = (0..500)
            .map(|i| format!("wisdom phrase number {i}"))
            .collect();
        let chunks = chunk_listings("!", "wisdom", &entries);
        assert!(chunks.len() > 1);
        for chunk in &chunks {
            assert!(
                chunk.chars().count() <= MESSAGE_CHAR_LIMIT,
                "chunk too big: {}",
                chunk.chars().count()
            );
        }
        let joined = chunks.join("\n");
        for (i, entry) in entries.iter().enumerate() {
            assert!(
                joined.contains(&format!("{}. {entry}", i + 1)),
                "missing entry {i}: {entry}"
            );
        }
        // Continuation messages are labelled.
        assert!(chunks[1].contains("(continued)"));
    }

    #[test]
    fn huge_single_entry_is_truncated_not_dropped() {
        let huge = "x".repeat(5000);
        let chunks = chunk_listings("!", "quote", &[huge]);
        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].chars().count() <= MESSAGE_CHAR_LIMIT);
        assert!(chunks[0].contains("1. "));
        assert!(chunks[0].contains('…'));
    }

    #[test]
    fn huge_entry_after_short_ones_is_truncated_in_place() {
        let entries = vec!["short".to_string(), "y".repeat(5000), "tail".to_string()];
        let chunks = chunk_listings("!", "quote", &entries);
        let joined = chunks.join("\n");
        assert!(joined.contains("1. short"));
        assert!(joined.contains("2. "));
        assert!(joined.contains('…'));
        assert!(joined.contains("3. tail"));
        for chunk in &chunks {
            assert!(chunk.chars().count() <= MESSAGE_CHAR_LIMIT);
        }
    }

    #[test]
    fn truncate_chars_never_splits_utf8() {
        assert_eq!(truncate_chars("äöü😀🎉 pie", 4), "äöü…");
        assert_eq!(truncate_chars("pie", 10), "pie");
        assert_eq!(truncate_chars("pie", 0), "…");
    }

    #[test]
    fn listing_numbers_are_one_based_indices() {
        assert_eq!(number_to_index(1), Some(0));
        assert_eq!(number_to_index(2), Some(1));
        assert_eq!(number_to_index(999), Some(998));
        // 0 is not a listing number; the parser rejects it before it gets here.
        assert_eq!(number_to_index(0), None);
    }

    #[test]
    fn stale_number_message_mentions_relisting() {
        let msg = stale_number_message("!", "wisdom", 7, 3);
        assert!(msg.contains("#7"));
        assert!(msg.contains("3 entries"));
        assert!(msg.contains("`!remove wisdom`"));

        // One entry reads as a singular "entry", not "entries".
        let msg = stale_number_message("!", "quote", 2, 1);
        assert!(msg.contains("1 entry)"));
        assert!(!msg.contains("wisdoms"));
    }

    #[test]
    fn stale_number_message_for_an_empty_list_uses_the_configured_prefix() {
        let msg = stale_number_message("?", "quote", 2, 0);
        assert!(msg.contains("You have no quotes in this server."));
        assert!(msg.contains("Nothing to remove by number."));
        assert!(!msg.contains("!remove"));
    }
}
