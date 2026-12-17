use exn::ResultExt;
use fluxer_neptunium::{
    cache::CachedMessage,
    model::channel::message::embed::{EmbedMediaInput, RichEmbed},
    prelude::*,
};
use serde::Deserialize;

use crate::{commands::parse::ImageArgs, error::Result};

#[derive(Deserialize)]
struct SearchResult {
    items: Option<Vec<SearchItem>>,
}

#[derive(Deserialize)]
struct SearchItem {
    link: String,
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

    let api_key = std::env::var("GOOGLE_API_KEY").or_raise(|| {
        crate::error::AppError::config("GOOGLE_API_KEY environment variable is not set")
    })?;
    let cx = std::env::var("GOOGLE_SEARCH_CX").or_raise(|| {
        crate::error::AppError::config("GOOGLE_SEARCH_CX environment variable is not set")
    })?;

    let url = format!(
        "https://www.googleapis.com/customsearch/v1?\
         key={api_key}&cx={cx}&q={query_encoded}&searchType=image&num=1",
        query_encoded = urlencoding::encode(query)
    );

    let resp = reqwest::get(&url)
        .await
        .or_raise(|| crate::error::AppError::internal("Failed to send the image search request"))?;

    let search_result: SearchResult = resp.json().await.or_raise(|| {
        crate::error::AppError::internal("Failed to parse the image search response")
    })?;

    let image_url = search_result
        .items
        .and_then(|items| items.into_iter().next())
        .map(|item| item.link);

    if let Some(image_url) = image_url {
        let embed = RichEmbed::builder()
            .title(format!("Image search: {query}"))
            .image(EmbedMediaInput::builder().url(image_url).build())
            .build();

        crate::error::fluxer(message.reply(fluxer, embed).await)?;
    } else {
        crate::error::fluxer(
            message
                .reply(fluxer, "No images found for that query.")
                .await,
        )?;
    }

    Ok(())
}
