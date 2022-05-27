use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Responds with a joke from r/Jokes.")]
async fn joke(ctx: &Context, msg: &Message) -> CommandResult {
    let joke_json = reqwest::Client::new()
        .get("https://reddit.com/r/Jokes/random.json")
        .send()
        .await?
        .json::<serde_json::Value>()
        .await?;

    let url = joke_json[0]["data"]["children"][0]["data"]["url"]
        .as_str()
        .unwrap_or("Error");

    let author = joke_json[0]["data"]["children"][0]["data"]["author"]
        .as_str()
        .unwrap_or("Error");

    let title = match joke_json[0]["data"]["children"][0]["data"]["title"].as_str() {
        Some(title) => {
            if title.len() > 256 {
                msg.channel_id.say(&ctx.http, url).await?;
                return Ok(());
            }

            title
        }
        None => "Error",
    };

    let selftext = match joke_json[0]["data"]["children"][0]["data"]["selftext"].as_str() {
        Some(selftext) => {
            if selftext.len() > 2048 {
                msg.channel_id.say(&ctx.http, url).await?;
                return Ok(());
            }

            selftext
        }
        None => "Error",
    };

    msg.channel_id.send_message(&ctx.http, |m| {
        m.embed(|e| {
            e.author(|a| {
                a.name("/r/Jokes")
                    .icon_url("https://b.thumbs.redditmedia.com/CHnD-x0HX-wjdrvChSHeSWHx14ypmaIuMrP3IORcUOw.png")
                    .url("https://reddit.com/r/Jokes")
            })
                .title(title)
                .url(url)
                .description(selftext)
                .footer(|f| f.text(format!("by {}", author)))
                .color((255, 173, 188))
            })
        }).await?;

    Ok(())
}
