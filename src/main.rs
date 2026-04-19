mod commands;
mod context;
mod error;
mod gateway;
mod starboard;

use exn::ResultExt;
use std::sync::Arc;
use tracing::{debug, error as log_error, info};
use tracing_subscriber::{EnvFilter, fmt, prelude::*};
use twilight_lavalink::Lavalink;
use twilight_model::id::Id;
use twilight_model::id::marker::{ApplicationMarker, GuildMarker, UserMarker};

#[tokio::main]
async fn main() -> error::Result<()> {
    let _ = dotenvy::dotenv();

    tracing_subscriber::registry()
        .with(fmt::layer())
        .with(EnvFilter::from_default_env())
        .init();

    info!("PieBot is starting up...");

    if let Err(err) = run().await {
        log_error!("Application encountered an error");
        return Err(err);
    }

    info!("PieBot shutting down gracefully.");
    Ok(())
}

async fn run() -> error::Result<()> {
    let app_id_str = std::env::var("DISCORD_APPLICATION_ID").or_raise(|| {
        error::AppError::new(
            error::ErrorKind::Config,
            "DISCORD_APPLICATION_ID environment variable is missing",
        )
    })?;

    let app_id: Id<ApplicationMarker> = Id::new(app_id_str.parse::<u64>().or_raise(|| {
        error::AppError::new(
            error::ErrorKind::Config,
            format!("Invalid DISCORD_APPLICATION_ID: {app_id_str}"),
        )
    })?);

    let token = std::env::var("DISCORD_TOKEN").or_raise(|| {
        error::AppError::new(
            error::ErrorKind::Config,
            "DISCORD_TOKEN environment variable is missing",
        )
    })?;

    let lavalink_addr_str = std::env::var("LAVALINK_ADDR").or_raise(|| {
        error::AppError::new(
            error::ErrorKind::Config,
            "LAVALINK_ADDR environment variable is missing",
        )
    })?;

    let lavalink_addr: std::net::SocketAddr = lavalink_addr_str
        .parse::<std::net::SocketAddr>()
        .or_raise(|| {
            error::AppError::new(
                error::ErrorKind::Config,
                format!("Invalid LAVALINK_ADDR: {lavalink_addr_str}"),
            )
        })?;

    let lavalink_auth = std::env::var("LAVALINK_AUTH").or_raise(|| {
        error::AppError::new(
            error::ErrorKind::Config,
            "LAVALINK_AUTH environment variable is missing",
        )
    })?;

    let db_url = std::env::var("DATABASE_URL").or_raise(|| {
        error::AppError::new(
            error::ErrorKind::Config,
            "DATABASE_URL environment variable is missing",
        )
    })?;

    let db = sqlx::PgPool::connect(&db_url).await.or_raise(|| {
        error::AppError::new(
            error::ErrorKind::Config,
            format!("Failed to connect to database: {db_url}"),
        )
    })?;

    sqlx::migrate!("./migrations").run(&db).await.or_raise(|| {
        error::AppError::new(
            error::ErrorKind::Config,
            "Failed to run database migrations",
        )
    })?;

    let user_id = Id::<UserMarker>::new(app_id.get());
    let lavalink = Arc::new(Lavalink::new(user_id, 1));

    let ctx = context::BotContext::new(token, app_id, lavalink.clone(), db);
    let arc_ctx = Arc::new(ctx);

    // Connect to the Lavalink node and handle its events.
    let (_node, mut events) = lavalink
        .add(lavalink_addr, lavalink_auth, None)
        .await
        .or_raise(|| {
            error::AppError::new(
                error::ErrorKind::Lavalink,
                format!("Failed to connect to Lavalink node at {lavalink_addr}"),
            )
        })?;

    let lavalink_ctx = arc_ctx.clone();
    tokio::spawn(async move {
        use futures_util::StreamExt;
        while let Some(event) = events.next().await {
            if let Err(err) = handle_lavalink_event(lavalink_ctx.clone(), event).await {
                log_error!(?err, "Error handling Lavalink event");
            }
        }
    });

    debug!("Discord HTTP client and In-memory cache initialized.");

    info!("Bot context initialized successfully.");

    gateway::run(arc_ctx).await?;

    Ok(())
}

async fn handle_lavalink_event(
    ctx: Arc<context::BotContext>,
    event: twilight_lavalink::model::incoming::IncomingEvent,
) -> error::Result<()> {
    use twilight_lavalink::model::incoming::{EventData, IncomingEvent, TrackEndReason};
    use twilight_lavalink::model::outgoing::Play;

    if let IncomingEvent::Event(ev) = event
        && let EventData::TrackEndEvent(end) = ev.data
    {
        // When a track ends naturally or is stopped (skipped), play the next one in the queue.
        if matches!(
            end.reason,
            TrackEndReason::Finished | TrackEndReason::Stopped
        ) {
            let guild_id = ev.guild_id.parse::<u64>().or_raise(|| {
                error::AppError::new(
                    error::ErrorKind::Internal,
                    format!("Invalid guild ID from Lavalink: {}", ev.guild_id),
                )
            })?;
            let guild_id = Id::<GuildMarker>::new(guild_id);

            let next_track = {
                let mut queue = match ctx.queues.get_mut(&guild_id) {
                    Some(q) => q,
                    None => return Ok(()),
                };
                queue.pop_front();
                queue.front().cloned()
            };

            if let Some(track) = next_track {
                let player = ctx.lavalink.player(guild_id).await.or_raise(|| {
                    error::AppError::new(error::ErrorKind::Lavalink, "Player not found")
                })?;
                let play_event = Play::new(guild_id, track.encoded, None, None, true);
                player.send(play_event).or_raise(|| {
                    error::AppError::new(error::ErrorKind::Lavalink, "Failed to play next track")
                })?;
            }
        }
    }
    Ok(())
}
