use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::ResultExt;
use serde::Deserialize;
use std::sync::Arc;
use twilight_model::application::interaction::application_command::CommandOptionValue;
use twilight_model::application::interaction::{Interaction, InteractionData};
use twilight_model::http::interaction::{InteractionResponse, InteractionResponseType};
use twilight_util::builder::embed::{EmbedBuilder, ImageSource};

#[derive(Deserialize)]
struct SearchResult {
    items: Option<Vec<SearchItem>>,
}

#[derive(Deserialize)]
struct SearchItem {
    link: String,
}

/// Handler for the `/image` command.
pub async fn handle(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let data = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data,
        _ => return Ok(()),
    };

    let query = data
        .options
        .iter()
        .find(|opt| opt.name == "query")
        .and_then(|opt| match &opt.value {
            CommandOptionValue::String(s) => Some(s.as_str()),
            _ => None,
        })
        .ok_or_else(|| AppError::new(ErrorKind::Internal, "Missing query option"))?;

    let interaction_client = ctx.http.interaction(ctx.application_id);

    interaction_client
        .create_response(
            interaction.id,
            &interaction.token,
            &InteractionResponse {
                kind: InteractionResponseType::DeferredChannelMessageWithSource,
                data: None,
            },
        )
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to defer interaction response"))?;

    let api_key = std::env::var("GOOGLE_API_KEY").or_raise(|| {
        AppError::new(
            ErrorKind::Config,
            "GOOGLE_API_KEY environment variable is not set",
        )
    })?;
    let cx = std::env::var("GOOGLE_SEARCH_CX").or_raise(|| {
        AppError::new(
            ErrorKind::Config,
            "GOOGLE_SEARCH_CX environment variable is not set",
        )
    })?;

    let url = format!(
        "https://www.googleapis.com/customsearch/v1?key={}&cx={}&q={}&searchType=image&num=1",
        api_key,
        cx,
        urlencoding::encode(query)
    );

    let resp =
        ctx.reqwest.get(&url).send().await.or_raise(|| {
            AppError::new(ErrorKind::Internal, "Failed to send image search request")
        })?;

    let search_result: SearchResult = resp
        .json()
        .await
        .or_raise(|| AppError::new(ErrorKind::Internal, "Failed to parse image search response"))?;

    let image_url = search_result
        .items
        .and_then(|items| items.into_iter().next())
        .map(|item| item.link);

    if let Some(url) = image_url {
        let embed = EmbedBuilder::new()
            .title(format!("Image search: {query}"))
            .image(ImageSource::url(url).or_raise(|| {
                AppError::new(ErrorKind::Internal, "Invalid image URL found in search")
            })?)
            .build();

        interaction_client
            .update_response(&interaction.token)
            .embeds(Some(&[embed]))
            .await
            .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send image result"))?;
    } else {
        interaction_client
            .update_response(&interaction.token)
            .content(Some("No images found for that query."))
            .await
            .or_raise(|| {
                AppError::new(ErrorKind::Discord, "Failed to send 'no results' message")
            })?;
    }

    Ok(())
}
