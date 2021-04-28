use std::{io::Cursor, env};

use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

use image::io::Reader as ImageReader;

#[command]
#[description("Responds with an image from Google Images.")]
#[aliases("img")]
async fn image(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let key = env::var("GOOGLE_API_KEY").expect("Expected a GOOGLE_API_KEY in the environment");
    let cx = env::var("GOOGLE_CX").expect("Expected a GOOGLE_CX in the environment");

    if args.message().contains("safe=") {
        return Ok(());
    }
    let endpoint = &format!("https://www.googleapis.com/customsearch/v1?key={}&cx={}&searchType=image&num=10&safe=active&q={}", key, cx, args.message());
    let search_results = reqwest::Client::new()
        .get(endpoint)
        .send()
        .await?
        .json::<serde_json::Value>()
        .await?;

    let items = match search_results["items"].as_array() {
        Some(items) => items,
        None => {
            let _ = msg.channel_id.say(&ctx.http, "No results.");
            return Ok(());
        }
    };

    for e in items {
        let link = match e["link"].as_str() {
            Some(link) => { 
                link
            },
            None => {
                let _ = msg.channel_id.say(&ctx.http, "No results.");
                return Ok(());
            }
        };

        if link.ends_with(".jpg")
            || link.ends_with(".jpeg")
            || link.ends_with(".png")
            || link.ends_with(".gif")
        {
            let title = e["title"].as_str().unwrap_or("image");

            let ext = match e["mime"].as_str() {
                Some(s) => s.split("/").last().unwrap_or("error"),
                None => return Err("JSON did not contain a mime.".into()),
            };

            let bytes = reqwest::get(link).await?.bytes().await?;

            if let Err(err) = ImageReader::new(Cursor::new(bytes.clone())).with_guessed_format()?.decode() {
                println!("{}", err);
                continue;
            }

            if bytes.len() > 8000000 {
                let _ = msg.channel_id.say(&ctx.http, link).await;
            }

            let _ = msg
                .channel_id
                .send_files(
                    &ctx,
                    vec![(bytes.as_ref(), format!("{}.{}", title, ext).as_str())],
                    |m| m,
                )
                .await;
            break;
        }
    }

    Ok(())
}
