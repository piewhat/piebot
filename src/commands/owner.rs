use crate::ShardManagerContainer;

use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;


#[command]
#[owners_only]
async fn quit(ctx: &Context, msg: &Message) -> CommandResult {
    let data = ctx.data.read().await;

    if let Some(manager) = data.get::<ShardManagerContainer>() {
        msg.reply(ctx, "Shutting down!").await?;
        manager.lock().await.shutdown_all().await;
    } else {
        msg.reply(ctx, "There was a problem getting the shard manager")
            .await?;

        return Ok(());
    }

    Ok(())
}

#[command]
#[owners_only]
async fn test(ctx: &Context, msg: &Message) -> CommandResult {
    let author = &msg.author;
    let challenger = msg.mentions.first().unwrap();

    let _a = if challenger.accent_colour.unwrap() > author.accent_colour.unwrap() {
        challenger
    } else {
        author
    };

    let fav = testy(author, challenger);

    msg.channel_id
        .say(&ctx.http, format!("{} is my favorit", fav))
        .await?;

    /*
        let guild = msg.guild(&ctx.cache).unwrap();

        let names = std::fs::read_to_string("name.ron")?;
        let config: HashMap<u64, &str> = match from_str(&names) {
            Ok(x) => x,
            Err(e) => {
                println!("Failed to load config: {}", e);

                std::process::exit(1);
            }
        };

        println!("Config: {:?}", &config);
        println!("len: {:?}", &guild.members.len());
        let mut i = 0;
        for (id, _member) in &guild.members {
            i += 1;
            println!("{}", i);
            let new_name = match config.get(&id.0) {
                Some(name) => name,
                None => continue,
            };

            if id.0 == 92240576992268288 {
                continue;
            }

            let a = guild.edit_member(&ctx, id, |m| m.nickname(*new_name)).await;

            match a {
                Ok(_) => {}
                Err(e) => println!("{}", e),
            }
        }
    */
    Ok(())
}

fn testy<'a>(a: &'a User, b: &'a User) -> &'a User {
    if a.accent_colour.unwrap() > b.accent_colour.unwrap() {
        a
    } else {
        b
    }
}
