use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Responds with a showerthought from r/ShowerThoughts.")]
async fn shower(ctx: &Context, msg: &Message) -> CommandResult {
    let shower_json = reqwest::Client::new()
        .get("https://reddit.com/r/Showerthoughts/random.json")
        .send()
        .await?
        .json::<serde_json::Value>()
        .await?;

    let url = shower_json[0]["data"]["children"][0]["data"]["url"]
        .as_str()
        .unwrap_or("Error");

    let author = shower_json[0]["data"]["children"][0]["data"]["author"]
        .as_str()
        .unwrap_or("Error");

    let title = match shower_json[0]["data"]["children"][0]["data"]["title"].as_str() {
        Some(title) => {
            if title.len() > 256 {
                msg.channel_id.say(&ctx.http, url).await?;
                return Ok(());
            }

            title
        }
        None => "Error",
    };

    let selftext = match shower_json[0]["data"]["children"][0]["data"]["selftext"].as_str() {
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
                a.name("/r/Showerthoughts")
                    .icon_url("https://b.thumbs.redditmedia.com/q0bGsXH16vdr73XZwl1ScRWAIZwen-OMrnuMeR8zMIE.png")
                    .url("https://reddit.com/r/Showerthoughts/")
                })
            .title(title)
            .url(url)
            .description(selftext)
            .footer(|f| f.text(format!("by {}", author)))
            .color((16, 47, 64))
        })
    }).await?;

    Ok(())
}
