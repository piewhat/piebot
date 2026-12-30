//! The base URL of a Fluxer instance, validated at startup.
//!
//! Used to build message links and avatar URLs. Keeping it a newtype means
//! the `trim_end_matches('/')` normalization happens exactly once, and URL
//! building has a single, testable entry point.

use std::fmt;

use fluxer_neptunium::model::{
    channel::message::Message,
    id::{Id, marker::MessageMarker},
    user::PartialUser,
};

/// A validated Fluxer instance root URL (no trailing slash).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BaseUrl(String);

impl BaseUrl {
    /// Parses and normalizes an instance root URL.
    ///
    /// A URL with a path prefix (e.g. `https://host/fluxer`) is accepted: the
    /// link builders append `/channels/...` and `/media/...` to it. Query
    /// strings and fragments are rejected, because appending a path to
    /// `https://host?x=1` produces `https://host?x=1/channels/...`, which is
    /// not the intended link. Credentials are rejected so they are never
    /// carried into generated links.
    ///
    /// # Errors
    ///
    /// Returns [`BaseUrlError`] when the input is not a valid `http(s)` URL
    /// with a host, or when it carries credentials, a query, or a fragment.
    pub fn parse(input: &str) -> Result<Self, BaseUrlError> {
        let trimmed = input.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            return Err(BaseUrlError::Invalid);
        }

        // `Url` rejects non-hierarchical URLs and anything without a host;
        // the scheme check narrows to http(s).
        let url = reqwest::Url::parse(trimmed).map_err(|_| BaseUrlError::Invalid)?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(BaseUrlError::Invalid);
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(BaseUrlError::Credentials);
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err(BaseUrlError::QueryOrFragment);
        }

        Ok(Self(url.as_str().trim_end_matches('/').to_string()))
    }

    /// The URL as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Builds a link to a message in the Fluxer web app.
    ///
    /// NOTE: the exact message URL layout is an assumption — verify against a
    /// real Fluxer instance (see port notes).
    #[must_use]
    pub fn message_link(&self, message: &Message) -> String {
        self.message_link_ids(message.channel_id, message.id)
    }

    /// Builds a link to a message by ID (for tests and non-`Message` callers).
    #[must_use]
    pub fn message_link_ids(
        &self,
        channel_id: Id<fluxer_neptunium::model::id::marker::ChannelMarker>,
        message_id: Id<MessageMarker>,
    ) -> String {
        format!("{}/channels/{channel_id}/{channel_id}/{message_id}", self.0)
    }

    /// Builds the URL of a user's avatar, if they have one.
    ///
    /// NOTE: the exact media URL layout is an assumption — verify against the
    /// target Fluxer instance (see port notes).
    #[must_use]
    pub fn avatar_url(&self, user: &PartialUser) -> Option<String> {
        let hash = user.avatar.as_deref()?;
        Some(format!("{}/media/avatars/{}.{}", self.0, user.id, hash))
    }
}

impl fmt::Display for BaseUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The error returned when an instance root URL cannot be parsed.
///
/// Deliberately carries no copy of the input: this error is logged at startup
/// and a typo'd URL may embed credentials (`user:pw@host`), which must not end
/// up in the logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BaseUrlError {
    /// Not a valid `http(s)` URL with a host.
    #[error("invalid instance root URL: expected http(s) URL with a host")]
    Invalid,
    /// The URL embedded a username or password.
    #[error("invalid instance root URL: credentials are not allowed")]
    Credentials,
    /// The URL carried a query string or fragment.
    #[error("invalid instance root URL: query string and fragment are not allowed")]
    QueryOrFragment,
}

#[cfg(test)]
mod tests {
    use fluxer_neptunium::model::{
        id::{
            Id,
            marker::{ChannelMarker, MessageMarker},
        },
        user::PartialUser,
    };

    use super::{BaseUrl, BaseUrlError};

    fn base() -> BaseUrl {
        BaseUrl::parse("https://fluxer.example").unwrap()
    }

    #[test]
    fn strips_trailing_slashes() {
        assert_eq!(
            BaseUrl::parse("https://a.example///").unwrap().as_str(),
            "https://a.example"
        );
        assert_eq!(
            BaseUrl::parse("https://a.example").unwrap().as_str(),
            "https://a.example"
        );
    }

    #[test]
    fn rejects_empty_and_non_http() {
        assert!(BaseUrl::parse("").is_err());
        assert!(BaseUrl::parse("   ").is_err());
        assert!(BaseUrl::parse("fluxer.example").is_err());
        assert!(BaseUrl::parse("ftp://fluxer.example").is_err());
        assert!(BaseUrl::parse("https://user:pw@fluxer.example").is_err());
    }

    #[test]
    fn rejects_credentials_without_echoing_them() {
        let err = BaseUrl::parse("https://user:hunter2@fluxer.example").unwrap_err();
        assert_eq!(err, BaseUrlError::Credentials);
        let rendered = err.to_string();
        assert!(!rendered.contains("hunter2"), "{rendered}");
        assert!(!rendered.contains("user"), "{rendered}");

        assert_eq!(
            BaseUrl::parse("https://user@fluxer.example"),
            Err(BaseUrlError::Credentials)
        );
    }

    #[test]
    fn rejects_query_and_fragment() {
        assert_eq!(
            BaseUrl::parse("https://fluxer.example?x=1"),
            Err(BaseUrlError::QueryOrFragment)
        );
        assert_eq!(
            BaseUrl::parse("https://fluxer.example/#top"),
            Err(BaseUrlError::QueryOrFragment)
        );
        assert_eq!(
            BaseUrl::parse("https://fluxer.example/fluxer?x=1#top"),
            Err(BaseUrlError::QueryOrFragment)
        );
    }

    #[test]
    fn accepts_a_path_prefix() {
        assert_eq!(
            BaseUrl::parse("https://fluxer.example/fluxer/")
                .unwrap()
                .as_str(),
            "https://fluxer.example/fluxer"
        );
    }

    #[test]
    fn builds_message_links() {
        let channel = Id::<ChannelMarker>::new(111);
        let message = Id::<MessageMarker>::new(222);
        assert_eq!(
            base().message_link_ids(channel, message),
            "https://fluxer.example/channels/111/111/222"
        );
    }

    #[test]
    fn builds_avatar_urls() {
        let user = PartialUser {
            id: Id::new(42),
            username: "pie".to_string(),
            global_name: None,
            avatar: Some("deadbeef".to_string()),
            avatar_color: None,
            bot: false,
            discriminator: "0".to_string(),
            flags: fluxer_neptunium::model::user::flags::PublicUserFlags::empty(),
            system: false,
            mention_flags: None,
        };
        assert_eq!(
            base().avatar_url(&user),
            Some("https://fluxer.example/media/avatars/42.deadbeef".to_string())
        );

        let mut no_avatar = user.clone();
        no_avatar.avatar = None;
        assert_eq!(base().avatar_url(&no_avatar), None);
    }
}
