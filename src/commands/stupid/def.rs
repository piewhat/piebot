/*
use std::env;

use reqwest::header::{HeaderMap, HeaderValue};
use serenity::framework::standard::{Args, CommandResult, macros::command};
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Responds with a definition pulled from the Oxford Dictionary.")]
async fn def(ctx: &Context, msg: &Message, args: Args) -> CommandResult {
    let url = &format!(
        "https://od-api.oxforddictionaries.com:443/api/v2/entries/en-us/{}",
        args.clone().single::<String>()?.to_lowercase()
    );
    println!("1 {}", url);
    
    let key = env::var("OXFORD_KEY").expect("Expected a OXFORD_KEY in the environment");
    let id = env::var("OXFORD_ID").expect("Expected a OXFORD_ID in the environment");
    println!("{} {}", key , id);
    let mut headers = HeaderMap::new();
    headers.insert("app_id", HeaderValue::from_str(&id)?);
    headers.insert("app_key", HeaderValue::from_str(&key)?);
    println!("1");
    
    //let di = reqwest::blocking::Client::new().get(url).send()?.json::<serde_json::Value>()?;
    let di = reqwest::Client::new().get(url).header("app_id", id).header("app_key", key).send().await.unwrap().text().await.unwrap();
    println!("di {}", di);
    Ok(())
    /*
    println!("1");
    let word = match di["results"][0]["id"].as_str() {
        Some(word) => word,
        None => return Err("JSON did not contain word id.".into()),
    };
    println!("1");
    let definition =
        di["results"][0]["lexicalEntries"][0]["entries"][0]["senses"][0]["definitions"][0].as_str();
    let pronunciation =
        di["results"][0]["lexicalEntries"][0]["pronunciations"][0]["phoneticSpelling"].as_str();
    let example = di["results"][0]["lexicalEntries"][0]["entries"][0]["senses"][0]["examples"][0]
        ["text"]
        .as_str();

    let word_url = format!("https://en.oxforddictionaries.com/definition/{}", word);

    let mut fields: Vec<(&str, &str, bool)> = vec![];

    match definition {
        Some(definition) => {
            if definition.len() > 1024 {
                let _ = msg.channel_id.say(&ctx.http, word_url);
                return Ok(());
            }

            fields.push(("Definition", definition, true))
        }
        None => (),
    };

    match example {
        Some(example) => {
            if example.len() > 1024 {
                let _ = msg.channel_id.say(&ctx.http, word_url);
                return Ok(());
            }

            fields.push(("Example", example, true))
        }
        None => (),
    };

    match pronunciation {
        Some(pronunciation) => fields.push(("Pronunciation", pronunciation, true)),
        None => (),
    };

    let _ = msg.channel_id.send_message(&ctx.http, |m| m
    .embed(|e| e
      .author(|a| a
        .name("Oxford Dictionaries")
        .icon_url("https://images-ext-2.discordapp.net/external/AeNTPmnA258r-45cLx44yJqkI3DroGeIJLrguNOy18E/https/en.oxforddictionaries.com/favicon-194x194.png")
        .url("https://en.oxforddictionaries.com/")
      )
      .title(word)
      .url(word_url)
      .color((0, 189, 242))
      .fields(fields)
    )).await;

    Ok(())
}
*/
*/