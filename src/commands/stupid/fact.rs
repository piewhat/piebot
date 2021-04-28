use serenity::framework::standard::{CommandResult, macros::command};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Reponds with a random fact pulled from the internet.")]
async fn fact(ctx: &Context, msg: &Message) -> CommandResult {
    let fact_text = reqwest::Client::new().get("http://numbersapi.com/random").send().await?.text().await?;

    if fact_text.is_empty() {
        let _ = msg.channel_id.say(&ctx.http, "Error fact is empty.").await;
        return Ok(());
    }

    let _ = msg.channel_id.say(&ctx.http, fact_text).await;

    Ok(())
}