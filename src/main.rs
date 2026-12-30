mod args;
mod base_url;
mod commands;
mod context;
mod db;
mod error;
mod ids;
mod mentions;
mod starboard;
mod voice;

use std::sync::Arc;

use exn::ResultExt;
use fluxer_neptunium::{
    client::{Client, ClientConfig},
    prelude::*,
};
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt, prelude::*};

use crate::{
    base_url::BaseUrl,
    context::{BotContext, Config, Services},
    error::{AppError, Result},
};

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();

    tracing_subscriber::registry()
        .with(fmt::layer())
        .with(EnvFilter::from_default_env())
        .init();

    info!("PieBot is starting up...");

    run().await?;

    info!("PieBot shutting down gracefully.");
    Ok(())
}

async fn run() -> Result<()> {
    let token = std::env::var("FLUXER_TOKEN")
        .map_err(|_| AppError::config("FLUXER_TOKEN environment variable is missing"))?;

    let db_url = std::env::var("DATABASE_URL")
        .map_err(|_| AppError::config("DATABASE_URL environment variable is missing"))?;

    let prefix = std::env::var("PREFIX").unwrap_or_else(|_| "!".to_string());

    let instance_root = BaseUrl::parse(
        &std::env::var("FLUXER_INSTANCE_ROOT").unwrap_or_else(|_| "https://fluxer.com".to_string()),
    )
    .map_err(|err| AppError::Config(err.to_string()))?;

    let db = sqlx::PgPool::connect(&db_url)
        .await
        .map_err(|err| AppError::Internal(format!("Failed to connect to the database: {err}")))?;

    sqlx::migrate!("./migrations")
        .run(&db)
        .await
        .map_err(|err| AppError::Internal(format!("Failed to run database migrations: {err}")))?;

    // Fluxer bot tokens are passed raw (no "Bot " prefix) and there are no
    // Discord-style gateway intents.
    let session_config = SessionConfig::builder().token(token).build();
    // Untrusted text (track titles, wisdom phrases, quote names, unknown
    // commands) is echoed back to Fluxer; never let it parse mentions unless
    // a send explicitly opts in.
    let client_config = ClientConfig::builder()
        .instance_root(instance_root.as_str().to_string())
        .default_allowed_mentions(mentions::suppressed())
        .build();

    let mut client = Client::create_with_config(session_config, client_config)
        .await
        .or_raise(|| {
            AppError::config("Failed to create the Fluxer client (instance discovery failed)")
        })?;

    // The bot's own user ID comes from the token (`<user id>.<token>`).
    let user_id = client.context().get_user_id_from_token().ok_or_else(|| {
        AppError::config(
            "FLUXER_TOKEN is not a bot token of the expected `<user id>.<token>` format",
        )
    })?;

    let config = Config {
        prefix,
        user_id,
        instance_root,
    };

    // Lavalink is optional. Its typed client is used for v4 track resolution;
    // the media stream URL is resolved with yt-dlp, fetched with Reqwest, and
    // decoded by FFmpeg before the samples are sent to LiveKit.
    let lavalink_url = std::env::var("LAVALINK_URL")
        .ok()
        .or_else(|| std::env::var("NODELINK_URL").ok());
    let lavalink = if let Some(url) = lavalink_url {
        let password = std::env::var("LAVALINK_PASSWORD")
            .ok()
            .or_else(|| std::env::var("NODELINK_PASSWORD").ok())
            .unwrap_or_default();
        if password.is_empty() {
            tracing::warn!("LAVALINK_PASSWORD is empty; Lavalink requests may be rejected.");
        }
        Some(crate::voice::lavalink::LavalinkClient::new(url, password, u64::from(user_id)).await?)
    } else {
        info!("LAVALINK_URL is not set; music playback is disabled.");
        None
    };

    // Voice transport override: when set, the bot connects to the operator's
    // LiveKit server (LIVEKIT_URL) instead of the endpoint from the Fluxer
    // voice grant; with API credentials it mints its own join tokens.
    let ytdlp = crate::voice::ytdlp::YtdlpResolver::from_env()
        .map_err(|err| AppError::config(err.to_string()))?;
    if lavalink.is_some() {
        info!(
            ytdlp = %ytdlp.path().display(),
            "Music media will be resolved with yt-dlp"
        );
    }

    let livekit_config = crate::voice::livekit_connect::LiveKitConnectConfig::from_env()
        .map_err(AppError::config)?;
    if let Some(url) = &livekit_config.url {
        info!(
            %url,
            auth = if livekit_config.has_credentials() { "api key/secret" } else { "grant token" },
            "LIVEKIT_URL is set; voice joins will use it instead of the gateway grant endpoint."
        );
    }

    let services = Services::new(db, lavalink, ytdlp, livekit_config);
    let ctx = Arc::new(BotContext::new(config, services));

    let handler = commands::Handler {
        ctx: Arc::clone(&ctx),
    };
    client.register_event_handler(handler);

    info!("Bot context initialized; connecting to the Fluxer gateway.");
    // `start` runs until the process exits; its Ok variant is uninhabited.
    match client.start().await {
        Err(err) => Err(AppError::Fluxer(err))?,
        Ok(infallible) => match infallible {},
    }
}
