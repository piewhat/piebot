//! Shared mention-suppression policy.
//!
//! Bot output echoes untrusted text (YouTube track titles, wisdom phrases,
//! quote names, unknown-command names), so the default must be that no
//! mention is parsed. `ClientConfig::default_allowed_mentions` covers every
//! message sent through `neptunium`'s `MessageExt`/`ChannelExt` helpers
//! (`reply`, `create_message`, …), but requests built and executed directly
//! through the raw HTTP client bypass that hook and must set
//! [`AllowedMentions`] explicitly with [`suppressed`].

use fluxer_neptunium::http::endpoints::channel::AllowedMentions;

/// An [`AllowedMentions`] with every field left unset, which resolves to an
/// empty parse set: no user mention, role mention, `@everyone` or `@here`
/// becomes active.
pub fn suppressed() -> AllowedMentions {
    AllowedMentions {
        parse: None,
        users: None,
        roles: None,
        replied_user: None,
    }
}
