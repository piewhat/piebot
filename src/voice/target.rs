//! Pure parsing of the `!join` target argument.
//!
//! The target may be a channel mention (`<#123456789>` or `<#@here>`-style
//! is not supported), a plain channel ID, or absent (the handler then falls
//! back to the user's current voice channel).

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
    use super::parse_channel_target;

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
