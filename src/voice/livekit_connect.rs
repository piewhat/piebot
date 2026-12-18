//! How the bot picks the LiveKit endpoint and join credential.
//!
//! Normally the gateway's `VOICE_SERVER_UPDATE` grant carries both: the
//! endpoint (Fluxer's LiveKit relay) and a token valid against it. That
//! works only while the relay is reachable. When the operator runs their
//! own LiveKit server (`LIVEKIT_URL`), the grant's endpoint/token must be
//! replaced:
//!
//! - `LIVEKIT_URL` set: connect there instead of the grant's endpoint.
//! - `LIVEKIT_API_KEY` + `LIVEKIT_API_SECRET` both set: mint a join token
//!   for that server with [`livekit_token`] (the grant token is useless
//!   against a foreign server).
//! - Otherwise (URL override only): keep using the grant token — the server
//!   may be configured to accept it, or verify nothing (connect then fails
//!   at the handshake, which is the signal to add credentials).
//!
//! A `LIVEKIT_URL` with only one of the two credential halves is a
//! configuration error and is rejected rather than silently ignored.

/// Environment-backed connection settings, read once at startup.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveKitConnectConfig {
    /// Operator's LiveKit server; `None` uses the grant's endpoint.
    pub url: Option<String>,
    /// API credentials for minting join tokens on that server.
    pub credentials: Option<LiveKitCredentials>,
}

/// An API key/secret pair for signing join tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveKitCredentials {
    pub api_key: String,
    pub api_secret: String,
}

impl LiveKitConnectConfig {
    /// Reads `LIVEKIT_URL`, `LIVEKIT_API_KEY`, and `LIVEKIT_API_SECRET` from
    /// the environment, rejecting half-configured credentials.
    pub fn from_env() -> Result<Self, String> {
        let url = non_empty_env("LIVEKIT_URL");
        let api_key = non_empty_env("LIVEKIT_API_KEY");
        let api_secret = non_empty_env("LIVEKIT_API_SECRET");

        let credentials = match (api_key, api_secret) {
            (Some(key), Some(secret)) => Some(LiveKitCredentials {
                api_key: key,
                api_secret: secret,
            }),
            (None, None) => None,
            _ => {
                return Err(
                    "LIVEKIT_API_KEY and LIVEKIT_API_SECRET must be set together".to_string(),
                );
            }
        };

        Ok(Self { url, credentials })
    }

    /// Whether API credentials (not just a URL override) are configured.
    #[must_use]
    pub fn has_credentials(&self) -> bool {
        self.credentials.is_some()
    }

    /// Resolves the endpoint (and whether the grant token applies) for a
    /// given grant. Pure. When `credentials` is configured the caller must
    /// mint a join token before connecting (issuance can fail, so it stays
    /// async and out of here).
    pub fn resolve<'a>(
        &'a self,
        endpoint: &'a str,
        grant_token: &'a str,
    ) -> ResolvedConnection<'a> {
        let source = if self.url.is_some() {
            UrlSource::EnvOverride
        } else {
            UrlSource::GatewayGrant
        };
        match (&self.url, &self.credentials) {
            (Some(url), Some(creds)) => ResolvedConnection {
                url,
                token: Some(grant_token),
                minted: Some(creds),
                source,
            },
            (Some(url), None) => ResolvedConnection {
                url,
                token: Some(grant_token),
                minted: None,
                source,
            },
            (None, _) => ResolvedConnection {
                url: endpoint,
                token: Some(grant_token),
                minted: None,
                source,
            },
        }
    }
}

/// The endpoint and credential the connect call should use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedConnection<'a> {
    /// Endpoint to connect to (grant endpoint or `LIVEKIT_URL`).
    pub url: &'a str,
    /// The grant token, if it should be used as-is.
    pub token: Option<&'a str>,
    /// Credentials to mint a join token from (when set, they take
    /// precedence over the grant token).
    pub minted: Option<&'a LiveKitCredentials>,
    /// Which path produced [`Self::url`], for log lines.
    pub source: UrlSource,
}

/// The URL source for log lines, so operators can see at connect time which
/// path is in use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlSource {
    /// The endpoint announced by the gateway's `VOICE_SERVER_UPDATE` grant.
    GatewayGrant,
    /// The operator-configured `LIVEKIT_URL`.
    EnvOverride,
}

impl UrlSource {
    pub fn as_str(self) -> &'static str {
        match self {
            UrlSource::GatewayGrant => "gateway grant",
            UrlSource::EnvOverride => "LIVEKIT_URL",
        }
    }
}

/// Reads an env var, trimming whitespace; empty/unset both read as absent.
fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(url: Option<&str>, creds: bool) -> LiveKitConnectConfig {
        LiveKitConnectConfig {
            url: url.map(str::to_string),
            credentials: creds.then(|| LiveKitCredentials {
                api_key: "key".into(),
                api_secret: "secret".into(),
            }),
        }
    }

    #[test]
    fn no_env_uses_grant_endpoint_and_token() {
        let cfg = LiveKitConnectConfig::default();
        let resolved = cfg.resolve("wss://relay.fluxer.example", "grant-token");
        assert_eq!(resolved.url, "wss://relay.fluxer.example");
        assert_eq!(resolved.token, Some("grant-token"));
        assert_eq!(resolved.minted, None);
        assert_eq!(resolved.source, UrlSource::GatewayGrant);
    }

    #[test]
    fn url_override_keeps_grant_token_without_credentials() {
        let cfg = config(Some("wss://lk.local:7880"), false);
        let resolved = cfg.resolve("wss://relay.fluxer.example", "grant-token");
        assert_eq!(resolved.url, "wss://lk.local:7880");
        assert_eq!(resolved.token, Some("grant-token"));
        assert_eq!(resolved.minted, None);
        assert_eq!(resolved.source, UrlSource::EnvOverride);
    }

    #[test]
    fn url_override_reported_even_when_it_matches_the_grant_endpoint() {
        // Classification follows the config, not string comparison: an
        // override equal to the grant URL is still the override path.
        let cfg = config(Some("wss://same.example"), false);
        let resolved = cfg.resolve("wss://same.example", "grant-token");
        assert_eq!(resolved.source, UrlSource::EnvOverride);
    }

    #[test]
    fn url_and_credentials_mint_instead_of_using_grant_token() {
        let cfg = config(Some("wss://lk.local:7880"), true);
        let resolved = cfg.resolve("wss://relay.fluxer.example", "grant-token");
        assert_eq!(resolved.url, "wss://lk.local:7880");
        assert_eq!(resolved.minted, cfg.credentials.as_ref());
    }

    #[test]
    fn credentials_without_url_override_do_not_affect_grant_connection() {
        // Credentials alone (no LIVEKIT_URL) change nothing: the grant path
        // is self-sufficient.
        let cfg = LiveKitConnectConfig {
            url: None,
            credentials: Some(LiveKitCredentials {
                api_key: "k".into(),
                api_secret: "s".into(),
            }),
        };
        let resolved = cfg.resolve("wss://relay.fluxer.example", "grant-token");
        assert_eq!(resolved.url, "wss://relay.fluxer.example");
        assert_eq!(resolved.token, Some("grant-token"));
        assert_eq!(resolved.minted, None);
    }

    #[test]
    fn url_source_labels() {
        assert_eq!(UrlSource::EnvOverride.as_str(), "LIVEKIT_URL");
        assert_eq!(UrlSource::GatewayGrant.as_str(), "gateway grant");
    }
}
