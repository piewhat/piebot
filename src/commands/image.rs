use std::{sync::OnceLock, time::Duration};

use exn::{Exn, ResultExt};
use fluxer_neptunium::{cache::CachedMessage, prelude::*};
use serde::Deserialize;

use crate::{
    commands::{
        image_results::{self, ImageResult},
        parse::ImageArgs,
    },
    context::BotContext,
    error::{AppError, Result},
};

/// Total timeout (connect + body) for one image search request.
const IMAGE_SEARCH_TIMEOUT: Duration = Duration::from_secs(15);

/// How many results to request per search (the CSE API maximum for `num`).
const RESULTS_PER_PAGE: u32 = 10;

#[derive(Deserialize)]
struct SearchResult {
    items: Option<Vec<SearchItem>>,
}

/// One item of a CSE image search response. Only the fields the bot shows are
/// read: `link` is the image itself, `title` its caption, and `image` carries
/// the hosting page (`contextLink`).
#[derive(Deserialize)]
struct SearchItem {
    link: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    image: Option<SearchItemImage>,
}

#[derive(Deserialize)]
struct SearchItemImage {
    #[serde(default, rename = "contextLink")]
    context_link: Option<String>,
}

impl SearchItem {
    /// Converts the API item into the browsable result shape.
    fn into_result(self) -> ImageResult {
        ImageResult {
            image_url: self.link,
            title: self.title,
            context_link: self
                .image
                .and_then(|image| image.context_link)
                .filter(|link| !link.is_empty()),
        }
    }
}

/// The classification of an image search API response.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SearchOutcome {
    /// The image results in the order the API returned them.
    Found(Vec<ImageResult>),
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
        Ok(SearchResult { items }) => match items {
            Some(items) if !items.is_empty() => {
                SearchOutcome::Found(items.into_iter().map(SearchItem::into_result).collect())
            }
            _ => SearchOutcome::NoResults,
        },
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
/// servers, so unfiltered internet image results are not acceptable. `num`
/// requests a whole page of results (the CSE maximum) so the next/previous
/// arrows have somewhere to flip to.
fn search_url(api_key: &str, cx: &str, query: &str) -> String {
    format!(
        "https://www.googleapis.com/customsearch/v1?\
         key={api_key}&cx={cx}&q={query_encoded}&searchType=image\
         &num={RESULTS_PER_PAGE}&safe=active",
        query_encoded = urlencoding::encode(query)
    )
}

/// Handles the `!image <query>` command (Google Programmable Search).
///
/// Posts the first result as an embed and — when the search returned more
/// than one image — adds the next/previous arrows, remembering the whole
/// result list under the bot's reply message id so the reaction handler in
/// [`image_results`] can flip through it.
pub async fn handle(
    app: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    args: ImageArgs,
) -> Result<()> {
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
        SearchOutcome::Found(results) => {
            let requester = message.author.load().id;
            let results = image_results::ImageResults::new(query.to_string(), results, requester);
            let Some(embed) = image_results::build_embed(&results) else {
                // `classify_response` never returns an empty result set, so
                // this is unreachable; bail out without posting anything.
                return Ok(());
            };

            let sent = crate::error::fluxer(message.reply(fluxer, embed).await)?;

            // Only a result set with somewhere to flip to gets the arrows.
            if results.is_browsable() {
                app.image_results.insert(sent.id, results);
                image_results::add_control_reaction(
                    fluxer,
                    sent.channel_id,
                    sent.id,
                    image_results::PREVIOUS_EMOJI,
                )
                .await;
                image_results::add_control_reaction(
                    fluxer,
                    sent.channel_id,
                    sent.id,
                    image_results::NEXT_EMOJI,
                )
                .await;
            }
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

    use crate::commands::image_results::ImageResult;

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
            SearchOutcome::Found(vec![ImageResult {
                image_url: "https://img.example/a.png".to_string(),
                title: None,
                context_link: None,
            }])
        );
    }

    #[test]
    fn keeps_the_whole_page_of_results_in_order() {
        let body = r#"{"items":[{"link":"https://img.example/a.png","title":"A","image":{"contextLink":"https://page.example/a"}},{"link":"https://img.example/b.png","title":"B","image":{"contextLink":""}}]}"#;
        assert_eq!(
            classify_response(StatusCode::OK, body),
            SearchOutcome::Found(vec![
                ImageResult {
                    image_url: "https://img.example/a.png".to_string(),
                    title: Some("A".to_string()),
                    context_link: Some("https://page.example/a".to_string()),
                },
                ImageResult {
                    image_url: "https://img.example/b.png".to_string(),
                    title: Some("B".to_string()),
                    // An empty context link is dropped, not shown.
                    context_link: None,
                },
            ])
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
        // A page of results is requested, so the arrows have something to flip.
        assert!(url.contains("num=10"));
    }

    #[test]
    fn flags_malformed_bodies() {
        assert_eq!(
            classify_response(StatusCode::OK, "<html>not json</html>"),
            SearchOutcome::Malformed
        );
    }
}
