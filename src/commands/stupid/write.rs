use serenity::framework::standard::{Args, CommandResult, macros::command};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Responds with whatever the user inputs following the command in letter emojis.")]
async fn write(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let w = args
        .message()
        .to_lowercase()
        .replace(" ", "  ")
        .replace("a", "🇦 ")
        .replace("b", "🇧 ")
        .replace("c", "🇨 ")
        .replace("d", "🇩 ")
        .replace("e", "🇪 ")
        .replace("f", "🇫 ")
        .replace("g", "🇬 ")
        .replace("h", "🇭 ")
        .replace("i", "🇮 ")
        .replace("j", "🇯 ")
        .replace("k", "🇰 ")
        .replace("l", "🇱 ")
        .replace("m", "🇲 ")
        .replace("n", "🇳 ")
        .replace("o", "🇴 ")
        .replace("p", "🇵 ")
        .replace("q", "🇶 ")
        .replace("r", "🇷 ")
        .replace("s", "🇸 ")
        .replace("t", "🇹 ")
        .replace("u", "🇺 ")
        .replace("v", "🇻 ")
        .replace("w", "🇼 ")
        .replace("x", "🇽 ")
        .replace("y", "🇾 ")
        .replace("z", "🇿 ")
        .replace("1", "1⃣ ")
        .replace("2", "2⃣ ")
        .replace("3", "3⃣ ")
        .replace("4", "4⃣ ")
        .replace("5", "5⃣ ")
        .replace("6", "6⃣ ")
        .replace("7", "7⃣ ")
        .replace("8", "8⃣ ")
        .replace("9", "9⃣ ")
        .replace("0", "0⃣ ");

    let _ = msg.channel_id.say(&ctx.http, w).await;

    Ok(())
}