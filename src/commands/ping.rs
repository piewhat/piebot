use fluxer_neptunium::{cache::CachedMessage, model::jiff::Timestamp, prelude::*};

use crate::error::Result;

/// The largest elapsed time (in milliseconds) reported as a measured latency.
///
/// The message timestamp is stamped by the server when the command was sent,
/// so the difference to now is how long the command took to reach the reply
/// (gateway delivery plus a database-free handler). Anything larger is clock
/// skew (a negative difference) or a replayed/backfilled message rather than
/// a real round trip — the reply then falls back to a plain pong instead of
/// printing a misleading number.
const MAX_TRUSTED_LATENCY_MS: i128 = 60_000;

/// Handles the `!ping` command.
pub async fn handle(fluxer: &Context, message: &CachedMessage) -> Result<()> {
    let reply = pong_reply(latency_ms(message.timestamp, Timestamp::now()));
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

/// The elapsed time between `sent_at` and `now` in whole milliseconds, or
/// `None` when that difference is not a plausible round trip (see
/// [`MAX_TRUSTED_LATENCY_MS`]).
#[must_use]
fn latency_ms(sent_at: Timestamp, now: Timestamp) -> Option<i128> {
    let elapsed = now.duration_since(sent_at).as_millis();
    (0..=MAX_TRUSTED_LATENCY_MS)
        .contains(&elapsed)
        .then_some(elapsed)
}

/// Renders the `!ping` reply: `Pong! 12ms` for a measured latency, a plain
/// `Pong!` when there is no trustworthy measurement.
#[must_use]
fn pong_reply(elapsed_ms: Option<i128>) -> String {
    match elapsed_ms {
        Some(ms) => format!("Pong! {ms}ms"),
        None => "Pong!".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pong_reply_reports_the_measured_latency() {
        assert_eq!(pong_reply(Some(12)), "Pong! 12ms");
        assert_eq!(pong_reply(Some(0)), "Pong! 0ms");
    }

    #[test]
    fn pong_reply_falls_back_without_a_measurement() {
        assert_eq!(pong_reply(None), "Pong!");
    }

    #[test]
    fn latency_measures_the_elapsed_milliseconds() {
        let sent_at = Timestamp::from_millisecond(1_000_000).expect("valid timestamp");
        let now = Timestamp::from_millisecond(1_000_012).expect("valid timestamp");
        assert_eq!(latency_ms(sent_at, now), Some(12));
    }

    #[test]
    fn latency_rejects_clock_skew_and_backlog() {
        let sent_at = Timestamp::from_millisecond(1_000_000).expect("valid timestamp");
        // The command appears to be sent in the future: clock skew.
        let earlier_now = Timestamp::from_millisecond(999_999).expect("valid timestamp");
        assert_eq!(latency_ms(sent_at, earlier_now), None);
        // A message older than the trusted window is a replay, not a ping.
        let much_later_now =
            Timestamp::from_millisecond(1_000_000 + 60_001).expect("valid timestamp");
        assert_eq!(latency_ms(sent_at, much_later_now), None);
        // The edge of the window is still reported.
        let edge_now = Timestamp::from_millisecond(1_000_000 + 60_000).expect("valid timestamp");
        assert_eq!(latency_ms(sent_at, edge_now), Some(60_000));
    }
}
