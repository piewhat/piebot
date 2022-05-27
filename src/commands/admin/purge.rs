use serenity::framework::standard::{macros::command, Args, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;
use serenity::Error;

#[command]
#[aliases("wumbo")]
#[description("Removes however many messages that came before it including the message that stated the command.")]
#[only_in(guilds)]
async fn purge(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let limit = args.clone().single::<u64>()?;
    msg.delete(&ctx).await?;
    let messages = msg
        .channel_id
        .messages(&ctx.http, |g| g.limit(limit))
        .await?;

    match msg.channel_id.delete_messages(&ctx.http, messages).await {
        Ok(()) => {}
        Err(Error::Model(ModelError::BulkDeleteAmount)) => {
            msg.channel_id.say(&ctx.http, "Provided too few or too many messages to delete. Must provide at least 2 and at most 100 messages to delete.").await?;
        }
        Err(_) => {
            msg.channel_id.say(&ctx.http, "Failed").await?;
        }
    };

    Ok(())
}
