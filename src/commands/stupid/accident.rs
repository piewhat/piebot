use chrono::Utc;
use serenity::framework::standard::{CommandResult, macros::command};
use serenity::model::prelude::*;
use serenity::prelude::*;

use crate::StartTime;

#[command]
#[description("Responds with the number of days since the bot went online.")]
async fn accident(ctx: &Context, msg: &Message) -> CommandResult {
    let start_time = ctx
        .data
        .write()
        .await
        .get::<StartTime>()
        .cloned()
        .expect("Expected StartTime in ShareMap.");
    let duration = Utc::now().signed_duration_since(start_time);
    let _ = msg.channel_id.say(
        &ctx.http,
        format!("{} days since last accident.", duration.num_days()),
    ).await;

    Ok(())
}