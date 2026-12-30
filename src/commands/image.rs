use std::{sync::OnceLock, time::Duration};

use exn::{Exn, ResultExt};
use fluxer_neptunium::{
    cache::CachedMessage,
    model::channel::message::embed::{EmbedMediaInput, RichEmbed},
    prelude::*,
};
use serde::Deserialize;

use crate::{
    commands::parse::ImageArgs,
    error::{AppError, Result},
};

/// Total timeout (connect + body) for one image search request.
const IMAGE_SEARCH_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Deserialize)]
struct SearchResult {
    items: Option<Vec<SearchItem>>,
}

#[derive(Deserialize)]
struct SearchItem {
    link: String,
}

/// The classification of an image search API response.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SearchOutcome {
    /// The first image link in the result set.
    Found(String),
    /// A successful response with no image results.
    NoResults,
    /// A non-success HTTP status (e.g. 403 quota exceeded, 429 rate limited).
    HttpError(u16),
    /// A successful status whose body was not a valid search response.
    Malformed,
}

/// Classifies a search response from its status code and body.
///
/// The status is checked before the body is parsed: Google's error responses
/// (`{"error": ...}`) deserialize to `items: None`, so without this a quota or
/// rate-limit error would look like an empty result set.
fn classify_response(status: reqwest::StatusCode, body: &str) -> SearchOutcome {
    if !status.is_success() {
        return SearchOutcome::HttpError(status.as_u16());
    }
    match serde_json::from_str::<SearchResult>(body) {
        Ok(SearchResult { items }) => items
            .and_then(|items| items.into_iter().next())
            .map_or(SearchOutcome::NoResults, |item| {
                SearchOutcome::Found(item.link)
            }),
        Err(_) => SearchOutcome::Malformed,
    }
}

/// The shared HTTP client for image searches, built once on first use.
///
/// The error string is kept (rather than panicking) so a client build failure
/// surfaces as an ordinary command error.
fn http_client() -> Result<reqwest::Client> {
    static CLIENT: OnceLock<core::result::Result<reqwest::Client, String>> = OnceLock::new();
    match CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(IMAGE_SEARCH_TIMEOUT)
            .build()
            .map_err(|err| err.without_url().to_string())
    }) {
        // `Client` is a cheap handle (shared connection pool).
        Ok(client) => Ok(client.clone()),
        Err(msg) => Err(Exn::new(AppError::internal(format!(
            "Failed to create the image search HTTP client: {msg}"
        )))),
    }
}

/// The Google Programmable Search credentials, read from the environment once.
fn credentials() -> Option<(&'static str, &'static str)> {
    static CREDENTIALS: OnceLock<Option<(String, String)>> = OnceLock::new();
    CREDENTIALS
        .get_or_init(|| {
            let api_key = std::env::var("GOOGLE_API_KEY").ok()?;
            let cx = std::env::var("GOOGLE_SEARCH_CX").ok()?;
            if api_key.is_empty() || cx.is_empty() {
                return None;
            }
            Some((api_key, cx))
        })
        .as_ref()
        .map(|(api_key, cx)| (api_key.as_str(), cx.as_str()))
}

/// Builds the Google Custom Search JSON API URL for an image search.
///
/// `safe=active` enables SafeSearch filtering: this bot serves general
/// servers, so unfiltered internet image results are not acceptable.
fn search_url(api_key: &str, cx: &str, query: &str) -> String {
    format!(
        "https://www.googleapis.com/customsearch/v1?\
         key={api_key}&cx={cx}&q={query_encoded}&searchType=image&num=1&safe=active",
        query_encoded = urlencoding::encode(query)
    )
}

/// Handles the `!image <query>` command (Google Programmable Search).
pub async fn handle(fluxer: &Context, message: &CachedMessage, args: ImageArgs) -> Result<()> {
    let query = args.query.trim();
    if query.is_empty() {
        crate::error::fluxer(
            message
                .reply(fluxer, "Usage: `!image <query>` — e.g. `!image cute cat`.")
                .await,
        )?;
        return Ok(());
    }

    let Some((api_key, cx)) = credentials() else {
        crate::error::fluxer(
            message
                .reply(
                    fluxer,
                    "Image search is not configured on this bot (GOOGLE_API_KEY / GOOGLE_SEARCH_CX are missing).",
                )
                .await,
        )?;
        return Ok(());
    };

    let url = search_url(api_key, cx, query);

    // Errors are stripped of their URL before being wrapped: the request URL
    // carries the API key, and the error chain is logged.
    let resp = http_client()?
        .get(&url)
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .or_raise(|| AppError::internal("Failed to send the image search request"))?;

    let status = resp.status();
    let body = resp
        .text()
        .await
        .map_err(reqwest::Error::without_url)
        .or_raise(|| AppError::internal("Failed to read the image search response"))?;

    match classify_response(status, &body) {
        SearchOutcome::Found(image_url) => {
            let embed = RichEmbed::builder()
                .title(format!("Image search: {query}"))
                .image(EmbedMediaInput::builder().url(image_url).build())
                .build();

            crate::error::fluxer(message.reply(fluxer, embed).await)?;
        }
        SearchOutcome::NoResults => {
            crate::error::fluxer(
                message
                    .reply(fluxer, format!("No images found for `{query}`."))
                    .await,
            )?;
        }
        SearchOutcome::HttpError(code) => {
            tracing::warn!(status = code, "Image search request failed");
            crate::error::fluxer(
                message
                    .reply(fluxer, format!("Image search failed (HTTP {code})."))
                    .await,
            )?;
        }
        SearchOutcome::Malformed => {
            return Err(Exn::new(AppError::internal(
                "Failed to parse the image search response",
            )));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use reqwest::StatusCode;

    use super::{SearchOutcome, classify_response, search_url};

    #[test]
    fn reports_http_errors_instead_of_no_results() {
        // Google's error bodies deserialize to `items: None`; the status must
        // win so a quota/rate-limit failure is not reported as "no images".
        assert_eq!(
            classify_response(StatusCode::FORBIDDEN, r#"{"error":{"code":403}}"#),
            SearchOutcome::HttpError(403)
        );
        assert_eq!(
            classify_response(StatusCode::TOO_MANY_REQUESTS, "{}"),
            SearchOutcome::HttpError(429)
        );
    }

    #[test]
    fn distinguishes_empty_results_from_errors() {
        assert_eq!(
            classify_response(StatusCode::OK, "{}"),
            SearchOutcome::NoResults
        );
        assert_eq!(
            classify_response(StatusCode::OK, r#"{"items":[]}"#),
            SearchOutcome::NoResults
        );
        assert_eq!(
            classify_response(
                StatusCode::OK,
                r#"{"items":[{"link":"https://img.example/a.png"}]}"#
            ),
            SearchOutcome::Found("https://img.example/a.png".to_string())
        );
    }

    #[test]
    fn search_url_enables_safe_search() {
        let url = search_url("KEY", "CX", "cute cat");
        assert!(
            url.contains("safe=active"),
            "image search URL must enable SafeSearch: {url}"
        );
        assert!(url.contains("q=cute%20cat"));
        assert!(url.contains("searchType=image"));
        assert!(url.contains("num=1"));
    }

    #[test]
    fn flags_malformed_bodies() {
        assert_eq!(
            classify_response(StatusCode::OK, "<html>not json</html>"),
            SearchOutcome::Malformed
        );
    }
}
