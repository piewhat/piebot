use ron::from_str;
use crate::ShardManagerContainer;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::*;
use serenity::prelude::*;
use std::collections::HashMap;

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
    let guild = msg.guild(&ctx.cache).await.unwrap();

    let names =  std::fs::read_to_string("name.ron")?;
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
            continue
        }

        let a = guild.edit_member(&ctx, id, |m| m.nickname(new_name)).await;

        match a {
            Ok(_) => {},
            Err(e) => println!("{}", e),
        }
    }

    Ok(())
}
