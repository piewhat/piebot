use rand::prelude::*;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description(
    "Responds with 8-Ball themed answers; named from the conch in an episode in Spongebob."
)]
async fn conch(ctx: &Context, msg: &Message) -> CommandResult {
    let chance = vec![
        "It is certain",
        "Very doubtful",
        "It is decidedly so",
        "Outlook not so good",
        "Without a doubt",
        "My sources say no",
        "Yes, definitely",
        "My reply is no",
        "You may rely on it",
        "Don't count on it",
        "As I see it, yes",
        "Concentrate and ask again",
        "Most likely",
        "Cannot predict now",
        "Outlook good",
        "Better not tell you now",
        "Yes",
        "Ask again later",
        "Signs point to yes",
        "Reply hazy",
        "try again",
    ];

    let phrase = match chance.choose(&mut rand::thread_rng()) {
        Some(x) => x,
        None => panic!(),
    };

    let _ = msg.channel_id.say(&ctx.http, phrase).await;

    Ok(())
}