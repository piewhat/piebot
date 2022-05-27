use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Responds with a random definition from Urban Dictionary.")]
async fn urban(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let url = &format!(
        "https://api.urbandictionary.com/v0/define?term={}",
        args.message()
    );

    let urban_search = reqwest::Client::new()
        .get(url)
        .send()
        .await?
        .json::<serde_json::Value>()
        .await?;

    let mut fields: Vec<(&str, &str, bool)> = vec![];

    let permalink = urban_search["list"][0]["permalink"].as_str().unwrap_or("");

    let word = match urban_search["list"][0]["word"].as_str() {
        Some(word) => {
            if word.len() > 256 {
                msg.channel_id.say(&ctx.http, permalink).await?;
                return Ok(());
            }

            word
        }
        None => {
            msg.channel_id
                .say(
                    &ctx.http,
                    format!(
                        "There is no definition for {}.",
                        args.clone().single::<String>()?
                    ),
                )
                .await?;
            return Ok(());
        }
    };

    match urban_search["list"][0]["definition"].as_str() {
        Some(definition) => {
            if definition.len() > 1024 {
                msg.channel_id.say(&ctx.http, permalink).await?;
                return Ok(());
            }

            fields.push(("Meaning", definition, true))
        }
        None => (),
    };

    match urban_search["list"][0]["example"].as_str() {
        Some(example) => {
            if example.len() > 1024 {
                msg.channel_id.say(&ctx.http, permalink).await?;
                return Ok(());
            }

            fields.push(("Example", example, true))
        }
        None => (),
    };

    let author = urban_search["list"][0]["author"]
        .as_str()
        .unwrap_or("unknown");

    msg.channel_id
        .send_message(&ctx.http, |m| {
            m.embed(|e| {
                e.author(|a| {
                    a.name("Urban Dictionary")
                        .icon_url("https://i.imgur.com/TkcMAPi.png")
                        .url("https://www.urbandictionary.com/")
                })
                .title(word)
                .footer(|f| f.text(format!("by {}", author)))
                .url(permalink)
                .color(15229474 as i32)
                .fields(fields)
            })
        })
        .await?;

    Ok(())
}
