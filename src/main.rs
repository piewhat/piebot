mod checks;
mod commands;
mod data;
mod groups;

use chrono::Utc;
use data::*;
use groups::*;
use serenity::{
    async_trait,
    builder::CreateEmbed,
    framework::{
        standard::{
            help_commands,
            macros::{help, hook},
            Args, CommandGroup, CommandResult, HelpOptions,
        },
        StandardFramework,
    },
    model::{
        channel::{Channel, Message, Reaction, ReactionType},
        event::ResumedEvent,
        id::{ChannelId, UserId},
        prelude::{component::ButtonStyle, Ready},
    },
    prelude::*,
};
use songbird::serenity::SerenityInit;
use sqlx::postgres::PgPoolOptions;
use std::{collections::HashMap, collections::HashSet, env, sync::Arc};
use tracing::{error, info};
use tracing_subscriber::{EnvFilter, FmtSubscriber};

struct Handler;

#[async_trait]
impl EventHandler for Handler {
    async fn ready(&self, _: Context, ready: Ready) {
        info!("Connected as {}", ready.user.name);
    }

    async fn resume(&self, _: Context, _: ResumedEvent) {
        info!("Resumed");
    }

    async fn reaction_add(&self, ctx: Context, reaction: Reaction) {
        starboard(&ctx, &reaction, true).await.unwrap()
    }

    async fn reaction_remove(&self, ctx: Context, reaction: Reaction) {
        starboard(&ctx, &reaction, false).await.unwrap()
    }
}

#[tokio::main]
async fn main() {
    dotenv::dotenv().expect("Failed to load .env file");

    let now = Utc::now();

    let pfx = env::var("PREFIX").expect("Expected a token in the environment");

    let pool = PgPoolOptions::new()
        .connect(&env::var("DATABASE_URL").expect("DATABASE_URL env"))
        .await
        .expect("Failed to connect to database");

    if let Err(e) = sqlx::migrate!().run(&pool).await {
        eprintln!("{}", e);
        return;
    }

    let subscriber = FmtSubscriber::builder()
        .with_env_filter(EnvFilter::from_default_env())
        .finish();

    tracing::subscriber::set_global_default(subscriber).expect("Failed to start the logger");

    let token = env::var("DISCORD_TOKEN").expect("Expected a token in the environment");
    let app_id = env::var("APPLICATION_ID").expect("Expected a app id in the environment");

    let http = serenity::http::Http::new(&token);

    let (owners, _bot_id) = match http.get_current_application_info().await {
        Ok(info) => {
            let mut owners = HashSet::new();
            owners.insert(info.owner.id);

            (owners, info.id)
        }
        Err(why) => panic!("Could not access application info: {:?}", why),
    };

    let framework = StandardFramework::new()
        .configure(|c| c.owners(owners).prefix(&pfx).case_insensitivity(true))
        .before(before)
        .after(after)
        .help(&HELP)
        .group(&OWNER_GROUP)
        .group(&ADMIN_GROUP)
        .group(&VOICE_GROUP)
        .group(&STUPID_GROUP);

    let mut client = Client::builder(&token, GatewayIntents::all())
        .application_id(app_id.parse().unwrap())
        .event_handler(Handler)
        .framework(framework)
        .register_songbird()
        .await
        .expect("Err creating client");

    {
        let mut data = client.data.write().await;
        data.insert::<ShardManagerContainer>(client.shard_manager.clone());
        data.insert::<Database>(pool);
        data.insert::<StartTime>(now);
        data.insert::<StarBoard>(Arc::new(Mutex::new(HashMap::default())));
        data.insert::<Tracks>(Arc::new(Mutex::new(HashMap::default())));
    }

    let shard_manager = client.shard_manager.clone();

    tokio::spawn(async move {
        tokio::signal::ctrl_c()
            .await
            .expect("Could not register ctrl+c handler");
        shard_manager.lock().await.shutdown_all().await;
    });

    if let Err(why) = client.start().await {
        error!("Client error: {:?}", why);
    }
}

#[help]
#[individual_command_tip = "To get help with an individual command, pass its name as an argument to this command."]
#[command_not_found_text = "Could not find: `{}`."]
#[max_levenshtein_distance(3)]
#[lacking_permissions = "Hide"]
#[lacking_role = "Nothing"]
#[wrong_channel = "Hide"]
async fn help(
    context: &Context,
    msg: &Message,
    args: Args,
    help_options: &'static HelpOptions,
    groups: &[&'static CommandGroup],
    owners: HashSet<UserId>,
) -> CommandResult {
    help_commands::with_embeds(context, msg, args, &help_options, groups, owners).await?;
    Ok(())
}

#[hook]
async fn before(_ctx: &Context, msg: &Message, command_name: &str) -> bool {
    info!(
        "Running command '{}' invoked by '{}'",
        command_name,
        msg.author.tag()
    );

    true
}

#[hook]
async fn after(_ctx: &Context, _msg: &Message, command_name: &str, command_result: CommandResult) {
    match command_result {
        Ok(()) => {}
        Err(why) => println!("Command '{}' returned error {:?}", command_name, why),
    }
}

async fn starboard(
    ctx: &Context,
    reaction: &Reaction,
    new: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    if reaction.emoji != ReactionType::Unicode("⭐".into()) {
        return Ok(());
    }

    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    let star_messages = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<StarBoard>()
            .expect("Expected a starboard in TypeMap.")
            .clone()
    };

    let starboad = sqlx::query!(
        "SELECT channel_id FROM starboard WHERE guild_id = $1",
        &i64::from(reaction.guild_id.unwrap()),
    )
    .fetch_one(&pool)
    .await?;

    let channel = match ChannelId(starboad.channel_id as u64)
        .to_channel(ctx)
        .await?
    {
        Channel::Guild(channel) => channel,
        _ => return Ok(()),
    };

    let react_message = reaction.clone().message(&ctx.http).await.unwrap();
    let mut stars = 0;
    for r in &react_message.reactions {
        if r.reaction_type == ReactionType::Unicode("⭐".into()) {
            stars = r.count;
            break;
        }
    }

    let user = ctx.http.get_user(react_message.author.id.0).await.unwrap();

    let mut stars_lock = star_messages.lock().await;
    let star_channel = stars_lock.entry(react_message.id.0).or_insert(None);

    if stars == 3 && new {
        let message = channel
            .send_message(&ctx.http, |m| {
                m.components(|c| {
                    c.create_action_row(|a| {
                        a.create_button(|b| {
                            b.label("Original");
                            b.url(react_message.link());
                            b.style(ButtonStyle::Link)
                        })
                    })
                });

                m.embed(|e| {
                    e.title(&react_message.content);
                    e.author(|a| {
                        if let Some(url) = &react_message.author.avatar_url() {
                            a.icon_url(url);
                        }
                        a.name(&react_message.author.name)
                    });

                    if let Some(colour) = user.accent_colour {
                        e.color(colour);
                    }

                    e.timestamp(react_message.timestamp);
                    e.footer(|f| f.text(format!("⭐ {}", stars)));

                    if let Some(a) = react_message.attachments.first() {
                        if react_message.content.is_empty() {
                            e.title(&a.filename);
                        }
                        if let Some(c) = &a.content_type {
                            if c.contains("video") {
                                e.description(c);
                            } else if c.contains("image") {
                                e.image(&a.url);
                            }
                        }
                    }

                    if let Some(m) = react_message.embeds.first() {
                        if let Some(t) = &m.thumbnail {
                            e.image(&t.url);
                        }

                        if let Some(i) = &m.image {
                            e.image(&i.url);
                        }
                    }

                    e
                });

                m
            })
            .await?;

        *star_channel = Some(message.id.0);
    } else if stars == 0 {
        if let Some(message_id) = star_channel {
            let star_message = channel.message(&ctx.http, *message_id).await?;
            star_message.delete(&ctx.http).await?;
        }
    } else {
        if let Some(message_id) = star_channel {
            let mut star_message = channel.message(&ctx.http, *message_id).await?;
            if let Some(embed) = star_message.embeds.first() {
                let mut embed = CreateEmbed::from(embed.clone());
                embed.footer(|f| f.text(format!("⭐ {}", stars)));
                star_message.edit(&ctx.http, |m| m.set_embed(embed)).await?;
            }
        }
    }

    Ok(())
}
