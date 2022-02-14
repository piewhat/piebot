mod commands;
use bb8_postgres::PostgresConnectionManager;
use chrono::{DateTime, Utc};
use commands::{admin::*, owner::*, stupid::*, voice::*};
use serenity::{
    async_trait,
    client::{bridge::gateway::ShardManager, Client, Context, EventHandler},
    framework::{
        standard::{
            help_commands,
            macros::{check, group, help, hook},
            Args, CommandGroup, CommandOptions, CommandResult, HelpOptions, Reason,
        },
        StandardFramework,
    },
    http::Http,
    model::{channel::Message, event::ResumedEvent, gateway::Ready, prelude::UserId},
    prelude::*,
};
use songbird::SerenityInit;
use std::{collections::HashMap, collections::HashSet, env, sync::Arc};

use tracing::{error, info};
use tracing_subscriber::{EnvFilter, FmtSubscriber};

use bb8;
use bb8_postgres;
use tokio_postgres::NoTls;

struct ShardManagerContainer;

impl TypeMapKey for ShardManagerContainer {
    type Value = Arc<Mutex<ShardManager>>;
}

struct Database;
impl TypeMapKey for Database {
    type Value = bb8::Pool<PostgresConnectionManager<NoTls>>;
}

struct StartTime;
impl TypeMapKey for StartTime {
    type Value = DateTime<Utc>;
}

struct Tracks;
impl TypeMapKey for Tracks {
    type Value = Arc<Mutex<HashMap<u64, songbird::tracks::TrackHandle>>>;
}

#[hook]
async fn before(_ctx: &Context, msg: &Message, command_name: &str) -> bool {
    println!(
        "Running command '{}' invoked by '{}'",
        command_name,
        msg.author.tag()
    );

    true
}

struct Handler;

#[async_trait]
impl EventHandler for Handler {
    async fn ready(&self, _: Context, ready: Ready) {
        info!("Connected as {}", ready.user.name);
    }

    async fn resume(&self, _: Context, _: ResumedEvent) {
        info!("Resumed");
    }
}

#[group]
#[commands(quit, test)]
#[owners_only]
struct Owner;

#[group]
#[commands(
    conch, wisdom, addwisdom, rmwisdom, wisdominfo, avatar, boop, urban, roleinfo, guildinfo,
    userinfo, image, joke, shower, accident, fact, flip, write, marbles
)]
#[checks(auth, enabled)]
struct Stupid;

#[group]
#[commands(
    authadd, authremove, authinfo, disable, enable, purge, lock, unlock, moveto, clear
)]
#[checks(auth, enabled)]
#[only_in(guilds)]
struct Admin;

#[group]
#[commands(join, leave, play, stop, killme, quote, addquote)]
#[checks(auth, enabled)]
#[only_in(guilds)]
struct Voice;

#[tokio::main]
async fn main() {
    dotenv::dotenv().expect("Failed to load .env file");

    let now = Utc::now();

    let pg_url = env::var("PG_URL").expect("Expected a token in the environment");

    let pfx = env::var("PREFIX").expect("Expected a token in the environment");

    let manager = bb8_postgres::PostgresConnectionManager::new(pg_url.parse().unwrap(), NoTls);
    let pool = bb8::Pool::builder().build(manager).await.unwrap();

    let subscriber = FmtSubscriber::builder()
        .with_env_filter(EnvFilter::from_default_env())
        .finish();

    tracing::subscriber::set_global_default(subscriber).expect("Failed to start the logger");

    let token = env::var("DISCORD_TOKEN").expect("Expected a token in the environment");

    let http = Http::new_with_token(&token);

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
        .bucket("basic", |b| b.delay(2).time_span(10).limit(3))
        .await
        .before(before)
        .help(&HELP)
        .group(&OWNER_GROUP)
        .group(&ADMIN_GROUP)
        .group(&VOICE_GROUP)
        .group(&STUPID_GROUP);

    let mut client = Client::builder(&token)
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

#[check]
#[name = "auth"]
async fn auth_check(
    ctx: &Context,
    msg: &Message,
    _: &mut Args,
    co: &CommandOptions,
) -> Result<(), Reason> {
    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    let conn = pool.get().await.unwrap();

    let guild = match msg.guild(&ctx).await {
        Some(guild) => guild.clone(),
        None => return Err(Reason::Log(String::from("guild not found."))),
    };

    let guild_id = *guild.id.as_u64() as i64;

    let member = match msg.member(&ctx).await {
        Ok(member) => member,
        Err(_) => return Err(Reason::Log(String::from("member not found."))),
    };

    if guild.owner_id == member.user.id {
        return Ok(());
    }

    for role_id in &member.roles {
        let role_id = *role_id.as_u64() as i64;
        for name in co.names {
            let query = match conn.query(
                "SELECT * FROM role_commands WHERE guild_id = $1 AND role_id = $2 AND command = $3",
                &[&guild_id, &role_id, &name],
            ).await {
                Ok(query) => query,
                Err(_) => return Err(Reason::Log(String::from("Role not found."))),
            };

            if query.len() > 0 {
                return Ok(());
            }
        }
    }

    Err(Reason::User(String::from("Missing an allowed role.")))
}

#[check]
#[name = "enabled"]
async fn e_check(
    ctx: &Context,
    msg: &Message,
    _: &mut Args,
    co: &CommandOptions,
) -> Result<(), Reason> {
    let pool = {
        let data_read = ctx.data.read().await;
        data_read
            .get::<Database>()
            .expect("Expected a database in TypeMap.")
            .clone()
    };

    let conn = pool.get().await.unwrap();

    let guild_id = match msg.guild_id {
        Some(guild_id) => guild_id.0 as i64,
        None => return Err(Reason::Unknown),
    };

    let mut q = 0;

    for name in co.names {
        let query = match conn
            .query(
                "SELECT * FROM disabled_commands WHERE guild_id = $1 AND command = $2",
                &[&guild_id, &name],
            )
            .await
        {
            Ok(query) => query,
            Err(_) => return Err(Reason::Unknown),
        };

        q = q + query.len();
    }

    if q == 0 {
        return Ok(());
    }

    Err(Reason::User(String::from("Missing an allowed role.")))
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
    help_commands::with_embeds(context, msg, args, &help_options, groups, owners).await;
    Ok(())
}
