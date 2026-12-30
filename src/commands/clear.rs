//! The `!clear [n|all]` command: delete the last `n` messages in the channel.
//!
//! Flow: parse `n` (`1..=100`, see [`MAX_CLEAR_COUNT`]; no argument means
//! [`DEFAULT_CLEAR_COUNT`] and `all` means `MAX_CLEAR_COUNT`), check the caller
//! is an administrator, fetch up to `n` messages *older than the command
//! message* (`before = <command message id>`), filter out message types the
//! API refuses to delete (`MessageType::can_be_deleted`), then delete the
//! rest.
//!
//! The fetch uses [`ListMessagesManual`], a local endpoint that builds the
//! query string by hand, instead of `ListChannelMessages`: the latter's
//! `ListChannelMessagesParams` has no `skip_serializing_if` on its `Option`
//! fields, so `serde_qs` emits bare keys (`...&after&around`) and the Fluxer
//! API rejects the resulting empty values with HTTP 400.
//!
//! Deletion uses the bulk endpoint (`ChannelExt::bulk_delete_messages`) first
//! — the API caps a bulk delete at 100 ids (`CannotDeleteMoreThan100Messages`),
//! which is exactly the `!clear` bound. Bulk delete is all-or-nothing, so if it
//! fails (e.g. one message in the batch is already gone, or the API rejects a
//! batch containing a message it will not delete) the handler falls back to
//! deleting each message individually (`MessageExt::delete`) and counts
//! per-message failures instead of aborting the whole operation.
//!
//! The invoking `!clear` message is never deleted: fetching `before` it keeps
//! it out of the candidate set and leaves it in place for the summary reply.

use exn::Exn;
use fluxer_neptunium::{
    cache::{CacheValue, CachedMessage},
    client::ClientError,
    http::{endpoints::Endpoint, request::Request},
    model::{
        channel::message::Message,
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker, MessageMarker},
        },
    },
    prelude::*,
};
use reqwest::Method;

use crate::{
    commands::parse::{ClearArgs, MAX_CLEAR_COUNT},
    context::BotContext,
    error::{AppError, Result},
};

/// Handles the `!clear` command with typed arguments.
pub async fn handle(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: ClearArgs,
) -> Result<()> {
    let count = match args {
        ClearArgs::Count { count } => count,
        ClearArgs::NotANumber { token } => {
            let msg = arg_error(&token, ctx.config.prefix.as_str());
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            return Ok(());
        }
        ClearArgs::OutOfRange { token } => {
            let msg = range_error(&token, ctx.config.prefix.as_str());
            crate::error::fluxer(message.reply(fluxer, msg).await)?;
            return Ok(());
        }
    };

    // Only administrators (the guild owner, or a member with ADMINISTRATOR)
    // may use `!clear`.
    if !ctx
        .is_administrator(fluxer, guild_id, message.author.load().id)
        .await
    {
        crate::error::fluxer(
            message
                .reply(fluxer, admin_required_error(ctx.config.prefix.as_str()))
                .await,
        )?;
        return Ok(());
    }

    let channel_id = message.channel_id;

    // Messages *before* the command message, newest first by API convention
    // (re-sorted below so the deletion order does not depend on that).
    let endpoint = ListMessagesManual {
        channel_id,
        limit: count,
        before: message.id,
    };
    let raw_messages = match fluxer.get_http_client().execute(endpoint).await {
        Ok(messages) => messages,
        Err(err) => {
            let err = ClientError::from(err);
            // A 403 means the bot itself cannot read the channel; the caller
            // cannot fix that, so say whose permission is missing.
            if matches!(err, ClientError::HttpForbidden(_)) {
                crate::error::fluxer(message.reply(fluxer, permission_error()).await)?;
                return Ok(());
            }
            // Keep the `ClientError` in the chain (as an `AppError::Fluxer`
            // frame) instead of flattening the API detail into a string.
            return Err(
                Exn::new(AppError::Fluxer(err)).raise(AppError::internal(format!(
                    "Failed to fetch messages in channel {channel_id}"
                ))),
            );
        }
    };
    // Mirror what `ListChannelMessages`' cached execution does: insert every
    // fetched message into the cache and hand back the cached handles.
    let cache = &fluxer.cache;
    let mut messages: Vec<Cached<CachedMessage>> = raw_messages
        .into_iter()
        .map(|msg| CachedMessage::from_message(msg, cache).insert_and_return(cache))
        .collect();
    messages.sort_by_key(|msg| std::cmp::Reverse(msg.id.into_inner()));

    // Skip message types the API will not delete (system messages such as
    // call or channel-rename notices).
    let total = messages.len();
    let deletable: Vec<Cached<CachedMessage>> = messages
        .into_iter()
        .filter(|msg| msg.r#type.can_be_deleted())
        .collect();
    let skipped = total - deletable.len();

    let (deleted, failed) = delete_messages(fluxer, channel_id, &deletable).await;

    let report = ClearReport {
        requested: usize::from(count),
        skipped,
        deleted,
        failed,
    };
    crate::error::fluxer(message.reply(fluxer, report.render()).await)?;
    Ok(())
}

/// `GET /channels/{id}/messages?limit=..&before=..`, serializing only the
/// parameters that are actually set.
///
/// This exists because `fluxer_neptunium::http::endpoints::channel::ListChannelMessages`
/// serializes its `Option` params without `skip_serializing_if`, producing
/// empty keys (`&after&around`) that the Fluxer API rejects with HTTP 400.
#[derive(Debug, Clone, Copy)]
struct ListMessagesManual {
    channel_id: Id<ChannelMarker>,
    limit: u8,
    before: Id<MessageMarker>,
}

impl Endpoint for ListMessagesManual {
    type Response = Vec<Message>;

    fn into_request(self) -> Request {
        Request::builder()
            .params(list_messages_query(self.limit, self.before))
            .method(Method::GET)
            .path(format!("/channels/{}/messages", self.channel_id))
            .build()
    }
}

/// Builds the query string for [`ListMessagesManual`]: only `limit` and
/// `before`, never empty-valued keys.
fn list_messages_query(limit: u8, before: Id<MessageMarker>) -> String {
    format!("limit={limit}&before={before}")
}

/// The reply to a caller who lacks the administrator permission.
fn admin_required_error(prefix: &str) -> String {
    format!("You need the administrator permission to use `{prefix}clear`.")
}

/// The reply when the bot cannot read the channel's history.
fn permission_error() -> String {
    "I do not have permission to read this channel's message history. I need the \
     View Channel and Read Message History permissions here."
        .to_string()
}

/// The reply to `!clear <non-number>`: names the offending token and shows the
/// usage with the configured prefix.
fn arg_error(token: &str, prefix: &str) -> String {
    format!("`{token}` is not a number. Usage: `{prefix}clear [n|all]` (1-{MAX_CLEAR_COUNT}).")
}

/// The reply to `!clear <out-of-range number>`: shows the accepted range with
/// the configured prefix.
fn range_error(token: &str, prefix: &str) -> String {
    format!("`{token}` is out of range: `{prefix}clear` accepts 1 to {MAX_CLEAR_COUNT} (or `all`).")
}

/// Deletes `messages` in `channel_id`, most recent first, returning
/// `(deleted, failed)`.
///
/// Tries a single bulk delete first; when that fails (it is all-or-nothing),
/// falls back to individual deletes so one bad message does not abort the
/// rest. Individual failures are logged and counted, never propagated.
async fn delete_messages(
    fluxer: &Context,
    channel_id: Id<ChannelMarker>,
    messages: &[Cached<CachedMessage>],
) -> (usize, usize) {
    if messages.is_empty() {
        return (0, 0);
    }

    let ids: Vec<Id<MessageMarker>> = messages.iter().map(|msg| msg.id).collect();
    if let Err(err) = channel_id.bulk_delete_messages(fluxer, ids).await {
        tracing::warn!(
            %err,
            count = messages.len(),
            "Bulk delete failed; falling back to per-message deletes"
        );
    } else {
        return (messages.len(), 0);
    }

    let mut deleted = 0usize;
    let mut failed = 0usize;
    for msg in messages {
        match msg.delete(fluxer).await {
            Ok(()) => deleted += 1,
            Err(err) => {
                tracing::warn!(%err, message_id = %msg.id, "Failed to delete message");
                failed += 1;
            }
        }
    }
    (deleted, failed)
}

/// A summary of a `!clear` run, rendered into the reply message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClearReport {
    /// How many messages the caller asked to delete.
    requested: usize,
    /// How many fetched messages were skipped because they cannot be deleted.
    skipped: usize,
    /// How many messages were deleted.
    deleted: usize,
    /// How many messages could not be deleted.
    failed: usize,
}

impl ClearReport {
    /// Renders the summary reply.
    fn render(&self) -> String {
        if self.deleted == 0 && self.failed == 0 && self.skipped == 0 {
            return "No messages to delete.".to_string();
        }

        let mut msg = if self.deleted == 0 {
            "No messages were deleted.".to_string()
        } else {
            format!("Deleted {}.", message_count(self.deleted))
        };

        let available = self.deleted + self.failed + self.skipped;
        if available < self.requested {
            msg.push_str(&format!(" Only {} available.", message_count(available)));
        }
        if self.skipped > 0 {
            msg.push_str(&format!(
                " Skipped {} that cannot be deleted.",
                message_count(self.skipped)
            ));
        }
        if self.failed > 0 {
            msg.push_str(&format!(
                " {} could not be deleted.",
                message_count(self.failed)
            ));
        }
        msg
    }
}

/// `"1 message"` / `"N messages"`.
fn message_count(n: usize) -> String {
    if n == 1 {
        "1 message".to_string()
    } else {
        format!("{n} messages")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_deleted_summary() {
        let report = ClearReport {
            requested: 5,
            skipped: 0,
            deleted: 5,
            failed: 0,
        };
        assert_eq!(report.render(), "Deleted 5 messages.");
    }

    #[test]
    fn renders_singular() {
        let report = ClearReport {
            requested: 1,
            skipped: 0,
            deleted: 1,
            failed: 0,
        };
        assert_eq!(report.render(), "Deleted 1 message.");
    }

    #[test]
    fn renders_nothing_to_delete() {
        let report = ClearReport {
            requested: 5,
            skipped: 0,
            deleted: 0,
            failed: 0,
        };
        assert_eq!(report.render(), "No messages to delete.");
    }

    #[test]
    fn renders_skipped_failed_and_shortfall() {
        // Asked for 10, got 4 back: 1 undeletable, 3 deleted, none failed.
        let report = ClearReport {
            requested: 10,
            skipped: 1,
            deleted: 3,
            failed: 0,
        };
        assert_eq!(
            report.render(),
            "Deleted 3 messages. Only 4 messages available. \
             Skipped 1 message that cannot be deleted."
        );

        // Per-message failures are counted, not fatal.
        let report = ClearReport {
            requested: 3,
            skipped: 0,
            deleted: 2,
            failed: 1,
        };
        assert_eq!(
            report.render(),
            "Deleted 2 messages. 1 message could not be deleted."
        );

        // Everything failed: say so plainly.
        let report = ClearReport {
            requested: 2,
            skipped: 0,
            deleted: 0,
            failed: 2,
        };
        assert_eq!(
            report.render(),
            "No messages were deleted. 2 messages could not be deleted."
        );
    }

    #[test]
    fn manual_list_request_has_no_empty_query_keys() {
        let endpoint = ListMessagesManual {
            channel_id: Id::new(111),
            limit: 10,
            before: Id::new(222),
        };
        let request = endpoint.into_request();
        assert_eq!(request.method, Method::GET);
        assert_eq!(request.path, "/channels/111/messages");
        let params = request.params.expect("query string present");
        assert_eq!(params, "limit=10&before=222");
        // Regression guard for the bug this endpoint works around:
        // `serde_qs` of `ListChannelMessagesParams` emitted bare keys.
        assert!(!params.contains("after"));
        assert!(!params.contains("around"));
        assert!(!params.contains("&&"));
    }

    #[test]
    fn permission_error_names_the_required_permissions() {
        let msg = permission_error();
        assert!(msg.contains("View Channel"));
        assert!(msg.contains("Read Message History"));
    }

    #[test]
    fn admin_required_error_uses_the_configured_prefix() {
        let msg = admin_required_error("?");
        assert!(msg.contains("administrator permission"));
        assert!(msg.contains("`?clear`"));
        assert!(!msg.contains("Manage Messages"));
    }

    #[test]
    fn arg_errors_use_the_configured_prefix_and_mention_all() {
        let msg = arg_error("abc", "?");
        assert!(msg.contains("`abc` is not a number"));
        assert!(msg.contains("`?clear [n|all]`"));
        assert!(!msg.contains("!clear"));

        let msg = range_error("0", "?");
        assert!(msg.contains("`0` is out of range"));
        assert!(msg.contains("`?clear`"));
        assert!(msg.contains("`all`"));
        assert!(!msg.contains("!clear"));
    }
}
