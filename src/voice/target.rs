//! Pure parsing of the `!join` target argument.
//!
//! The target may be a channel mention (`<#123456789>` or `<#@here>`-style
//! is not supported), a plain channel ID, a voice-channel name, or absent
//! (the handler then falls back to the user's current voice channel).

/// How a `!join <name>` lookup resolved against the guild's voice channels.
#[derive(Debug, PartialEq, Eq)]
pub enum ChannelNameResolution {
    /// Exactly one voice channel matched: an exact case-insensitive name, or
    /// a unique case-insensitive prefix.
    Found(u64),
    /// Nothing matched. Carries up to `hint_limit` of the available voice
    /// channel names for a "did you mean" hint.
    NotFound(Vec<String>),
    /// Several voice channels share the prefix; carries their names so the
    /// caller can ask which one.
    Ambiguous(Vec<String>),
}

/// Resolves a `!join <name>` target against the guild's voice channels.
///
/// `voice_channels` is the guild's voice-channel `(id, name)` list. Matching
/// is case-insensitive: an exact name wins, otherwise a unique prefix
/// resolves; a prefix shared by several channels is reported as
/// [`ChannelNameResolution::Ambiguous`] rather than picking arbitrarily.
#[must_use]
pub fn resolve_channel_name(
    target: &str,
    voice_channels: &[(u64, String)],
    hint_limit: usize,
) -> ChannelNameResolution {
    let query = target.trim().to_lowercase();
    let hints = |take: usize| -> Vec<String> {
        voice_channels
            .iter()
            .take(take)
            .map(|(_, name)| name.clone())
            .collect()
    };
    if query.is_empty() {
        return ChannelNameResolution::NotFound(hints(hint_limit));
    }

    // Exact (case-insensitive) match wins outright.
    if let Some((id, _)) = voice_channels
        .iter()
        .find(|(_, name)| name.to_lowercase() == query)
    {
        return ChannelNameResolution::Found(*id);
    }

    // Otherwise a unique prefix of a channel name resolves the target.
    let prefixed: Vec<&(u64, String)> = voice_channels
        .iter()
        .filter(|(_, name)| name.to_lowercase().starts_with(&query))
        .collect();
    match prefixed.as_slice() {
        [] => ChannelNameResolution::NotFound(hints(hint_limit)),
        [(id, _)] => ChannelNameResolution::Found(*id),
        many => ChannelNameResolution::Ambiguous(
            many.iter()
                .take(hint_limit)
                .map(|(_, name)| name.clone())
                .collect(),
        ),
    }
}

/// Parses a `!join` target into a channel ID.
///
/// Returns `None` when the target is not a channel reference (bad mention,
/// non-numeric ID). Accepts `<#123>`, `#123`, or `123`.
#[must_use]
pub fn parse_channel_target(target: &str) -> Option<u64> {
    let digits = target.trim();
    let digits = digits.strip_prefix('<').unwrap_or(digits);
    let digits = digits.strip_prefix('#').unwrap_or(digits);
    let digits = digits.strip_suffix('>').unwrap_or(digits);

    // Snowflakes are positive u64s; reject anything else (names, empty, etc).
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok().filter(|id| *id != 0)
}

#[cfg(test)]
mod tests {
    use super::{ChannelNameResolution, parse_channel_target, resolve_channel_name};

    fn voice_channels() -> Vec<(u64, String)> {
        vec![
            (10, "Music".to_string()),
            (11, "Music Lounge".to_string()),
            (12, "Gaming".to_string()),
            (13, "General".to_string()),
        ]
    }

    #[test]
    fn resolves_exact_name_case_insensitively() {
        assert_eq!(
            resolve_channel_name("music", &voice_channels(), 5),
            ChannelNameResolution::Found(10)
        );
        assert_eq!(
            resolve_channel_name("MUSIC", &voice_channels(), 5),
            ChannelNameResolution::Found(10)
        );
        // Exact match beats a longer prefix candidate.
        assert_eq!(
            resolve_channel_name("Music", &voice_channels(), 5),
            ChannelNameResolution::Found(10)
        );
    }

    #[test]
    fn resolves_unique_prefix() {
        assert_eq!(
            resolve_channel_name("gam", &voice_channels(), 5),
            ChannelNameResolution::Found(12)
        );
        assert_eq!(
            resolve_channel_name("  muSiC l", &voice_channels(), 5),
            ChannelNameResolution::Found(11)
        );
    }

    #[test]
    fn reports_ambiguous_prefixes_with_candidates() {
        assert_eq!(
            resolve_channel_name("musi", &voice_channels(), 5),
            ChannelNameResolution::Ambiguous(vec!["Music".to_string(), "Music Lounge".to_string()])
        );
    }

    #[test]
    fn miss_lists_candidate_names() {
        assert_eq!(
            resolve_channel_name("lounge", &voice_channels(), 2),
            ChannelNameResolution::NotFound(vec!["Music".to_string(), "Music Lounge".to_string()])
        );
        assert_eq!(
            resolve_channel_name("", &voice_channels(), 2),
            ChannelNameResolution::NotFound(vec!["Music".to_string(), "Music Lounge".to_string()])
        );
    }

    #[test]
    fn empty_channel_list_is_a_miss() {
        assert_eq!(
            resolve_channel_name("music", &[], 5),
            ChannelNameResolution::NotFound(vec![])
        );
    }

    #[test]
    fn parses_mention() {
        assert_eq!(
            parse_channel_target("<#123456789012345678>"),
            Some(123456789012345678)
        );
    }

    #[test]
    fn parses_bare_id() {
        assert_eq!(
            parse_channel_target("123456789012345678"),
            Some(123456789012345678)
        );
    }

    #[test]
    fn parses_hash_id() {
        assert_eq!(parse_channel_target("#123456789"), Some(123456789));
    }

    #[test]
    fn rejects_names() {
        assert_eq!(parse_channel_target("#music"), None);
        assert_eq!(parse_channel_target("music"), None);
    }

    #[test]
    fn rejects_empty_and_zero() {
        assert_eq!(parse_channel_target(""), None);
        assert_eq!(parse_channel_target("<#>"), None);
        assert_eq!(parse_channel_target("0"), None);
    }

    #[test]
    fn rejects_overflow_and_junk() {
        assert_eq!(parse_channel_target("99999999999999999999999"), None);
        assert_eq!(parse_channel_target("<#abc>"), None);
    }
}
