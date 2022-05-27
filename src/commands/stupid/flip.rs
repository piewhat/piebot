use rand::prelude::SliceRandom;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Virtual coinflip that has two possible outcomes.")]
async fn flip(ctx: &Context, msg: &Message) -> CommandResult {
    let coin = vec!["heads", "tails"];
    let side = match coin.choose(&mut rand::thread_rng()) {
        Some(side) => side,
        None => return Err("Faild to pick side.".into()),
    };

    msg.channel_id.say(&ctx.http, *side).await?;

    Ok(())
}
