use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Reponds with a random fact pulled from the internet.")]
async fn fact(ctx: &Context, msg: &Message) -> CommandResult {
    let fact_text = reqwest::Client::new()
        .get("http://numbersapi.com/random")
        .send()
        .await?
        .text()
        .await?;

    if fact_text.is_empty() {
        msg.channel_id
            .say(&ctx.http, "Error fact is empty.")
            .await?;
        return Ok(());
    }

    msg.channel_id.say(&ctx.http, fact_text).await?;

    Ok(())
}
