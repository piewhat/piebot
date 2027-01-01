//! Reply-text builders for the voice commands.
//!
//! Every user-facing line a voice command posts is assembled here from the
//! track's title and artist (escaped as untrusted markdown), the counts of
//! tracks that were skipped or dropped, and the configured command prefix.
//! Keeping these pure makes the wording unit-testable without a live actor.

use crate::voice::queue::{display_author, format_duration};

/// Formats a track's `**Title** by Author` byline for a text reply, escaping
/// both as untrusted markdown. When the source reported no artist (empty or a
/// placeholder like `unknown`), the `by …` part is omitted: `**Title**`.
pub(super) fn track_byline(title: &str, author: &str) -> String {
    let title = escape_markdown(title);
    match display_author(author) {
        Some(author) => format!("**{title}** by {}", escape_markdown(author)),
        None => format!("**{title}**"),
    }
}

/// Formats the note appended to a reply when tracks longer than
/// [`crate::voice::queue::MAX_TRACK_DURATION_MS`] were dropped from the result.
pub(super) fn skipped_too_long_note(skipped: usize) -> String {
    if skipped == 0 {
        String::new()
    } else {
        format!(
            " ({skipped} track{} longer than {} skipped)",
            plural_s(skipped),
            format_duration(crate::voice::queue::MAX_TRACK_DURATION_MS)
        )
    }
}

/// Formats the note appended to a reply when live streams were dropped from
/// the result.
pub(super) fn skipped_live_note(skipped: usize) -> String {
    if skipped == 0 {
        String::new()
    } else {
        format!(
            " ({skipped} live stream{} skipped: live cannot be played)",
            plural_s(skipped)
        )
    }
}

/// Formats the note appended to a reply when some queued tracks were dropped
/// because the queue reached its cap.
pub(super) fn full_queue_note(dropped: usize) -> String {
    if dropped == 0 {
        String::new()
    } else {
        format!(
            " ({dropped} track{} dropped: queue is full)",
            plural_s(dropped)
        )
    }
}

/// The reply prefix for a playlist result: the queued count and the playlist's
/// name (escaped: it comes from the music server). `count` is how many tracks
/// of the playlist were actually queued (the queue cap's drops are noted
/// separately by [`full_queue_note`]).
#[must_use]
pub(super) fn playlist_reply_prefix(count: usize, name: &str) -> String {
    format!(
        "Queued {count} track{} from {}.\n",
        plural_s(count),
        escape_markdown(name)
    )
}

pub(super) fn plural_s(count: usize) -> &'static str {
    if count == 1 { "" } else { "s" }
}

/// The maximum length of a single message on Fluxer, matching the platform
/// limit. Mirrors `commands::listing::MESSAGE_CHAR_LIMIT`; kept local so the
/// voice module does not depend on a command module.
pub(super) const QUEUE_MESSAGE_CHAR_LIMIT: usize = 2000;

/// Escapes markdown syntax characters in untrusted text (track titles and
/// authors come from YouTube or Spotify): bold/italic/strikethrough markers, code and
/// spoiler fences, table pipes, quote markers, and link brackets. A stray
/// `**` would otherwise swallow the rest of the reply's formatting.
pub(super) fn escape_markdown(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if matches!(ch, '*' | '_' | '~' | '`' | '|' | '>' | '\\' | '[' | ']') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Joins the `!queue` lines under [`QUEUE_MESSAGE_CHAR_LIMIT`], replacing the
/// tail with a "…and N more" summary when the listing would overflow the
/// platform's message limit.
pub(super) fn truncate_queue_lines(lines: &[String]) -> String {
    let full = lines.join("\n");
    if full.chars().count() <= QUEUE_MESSAGE_CHAR_LIMIT {
        return full;
    }
    // Leave room for the summary line, which is at most a few dozen chars.
    let summary_reserve = 40;
    let budget = QUEUE_MESSAGE_CHAR_LIMIT.saturating_sub(summary_reserve);
    let mut kept = Vec::new();
    let mut used = 0usize;
    for (index, line) in lines.iter().enumerate() {
        // +1 for the newline joining this line to the previous ones.
        let line_chars = line.chars().count();
        let cost = line_chars + usize::from(!kept.is_empty());
        if used + cost > budget {
            let remaining = lines.len() - index;
            kept.push(format!(
                "…and {remaining} more track{}",
                plural_s(remaining)
            ));
            return kept.join("\n");
        }
        used += cost;
        kept.push(line.clone());
    }
    kept.join("\n")
}

/// The chat note posted when playback stopped because a `SourceClosed`
/// recovery did not bring it back: what happened and how to resume.
///
/// After a failed rejoin there is no session, so `!skip` would only answer
/// "Not connected": the command that works is a no-arg `!join`, whose fresh
/// grant starts the queued track again. Pure so the wording and the prefix
/// interpolation are unit-testable.
#[must_use]
pub(super) fn source_recovery_failed_note(prefix: &str) -> String {
    format!(
        "Playback stopped: the audio connection dropped. Run `{prefix}join` to reconnect and \
         resume."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markdown_in_titles_is_escaped() {
        assert_eq!(escape_markdown("plain title"), "plain title");
        assert_eq!(
            escape_markdown("**bold** and _italic_"),
            "\\*\\*bold\\*\\* and \\_italic\\_"
        );
        assert_eq!(
            escape_markdown("a `code` | quote > ~s~"),
            "a \\`code\\` \\| quote \\> \\~s\\~"
        );
        assert_eq!(escape_markdown("[link](x) 1\\"), "\\[link\\](x) 1\\\\");
    }

    #[test]
    fn queue_lines_are_capped_with_a_more_summary() {
        let short = vec!["a".to_string(), "b".to_string()];
        assert_eq!(truncate_queue_lines(&short), "a\nb");

        // Many long lines must not exceed the message limit and must end
        // with an "…and N more" line.
        let many: Vec<String> = (0..200)
            .map(|i| format!("{i}. {}", "x".repeat(40)))
            .collect();
        let out = truncate_queue_lines(&many);
        assert!(
            out.chars().count() <= QUEUE_MESSAGE_CHAR_LIMIT,
            "output is {} chars",
            out.chars().count()
        );
        let last = out.lines().last().unwrap_or_default();
        assert!(last.starts_with("…and "), "last line was {last:?}");
        assert!(last.ends_with(" more track") || last.ends_with(" more tracks"));
        // The first line is kept intact.
        assert!(out.starts_with(&many[0]));
    }

    #[test]
    fn full_queue_note_is_silent_without_drops_and_pluralized_with_them() {
        assert_eq!(full_queue_note(0), "");
        assert_eq!(full_queue_note(1), " (1 track dropped: queue is full)");
        assert_eq!(full_queue_note(3), " (3 tracks dropped: queue is full)");
    }

    #[test]
    fn the_playlist_reply_prefix_names_the_count_and_the_playlist() {
        assert_eq!(
            playlist_reply_prefix(3, "Big Spotify"),
            "Queued 3 tracks from Big Spotify.\n"
        );
        assert_eq!(
            playlist_reply_prefix(1, "Solo"),
            "Queued 1 track from Solo.\n"
        );
        // The name comes from the music server: markdown in it is escaped.
        assert_eq!(
            playlist_reply_prefix(2, "**mix**"),
            "Queued 2 tracks from \\*\\*mix\\*\\*.\n"
        );
    }

    #[test]
    fn track_byline_omits_an_unknown_artist() {
        // A real artist is shown (both parts escaped).
        assert_eq!(
            track_byline("Song *one*", "Rick Astley"),
            "**Song \\*one\\*** by Rick Astley"
        );
        // A placeholder/empty artist omits the `by …` part.
        for author in ["", "unknown", "Unknown Artist"] {
            assert_eq!(track_byline("Song", author), "**Song**");
        }
    }

    #[test]
    fn skipped_notes_are_silent_at_zero() {
        assert_eq!(skipped_live_note(0), "");
        assert!(skipped_live_note(1).contains("1 live stream skipped"));
        assert!(skipped_live_note(2).contains("2 live streams skipped"));
        assert_eq!(skipped_too_long_note(0), "");
        assert!(skipped_too_long_note(1).contains("1 track longer than 24:00:00 skipped"));
        assert!(skipped_too_long_note(2).contains("2 tracks longer than 24:00:00 skipped"));
    }

    #[test]
    fn the_source_recovery_failed_note_names_the_join_command() {
        // After a failed rejoin there is no session, so `!skip` would only say
        // "Not connected": the note names the command that actually works.
        let note = source_recovery_failed_note("!");
        assert!(note.contains("Playback stopped"), "{note}");
        assert!(note.contains("`!join`"), "{note}");
        assert!(!note.contains("skip"), "{note}");
        // The prefix is interpolated, not hard-coded.
        let custom = source_recovery_failed_note(">>");
        assert!(custom.contains("`>>join`"), "{custom}");
        assert!(!custom.contains("skip"), "{custom}");
    }
}
