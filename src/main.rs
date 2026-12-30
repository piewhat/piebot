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
use std::time::Duration;

use exn::ResultExt;
use fluxer_neptunium::{
    client::{Client, ClientConfig},
    prelude::*,
};
use tracing::{info, warn};
use tracing_subscriber::{EnvFilter, fmt, prelude::*};

use crate::{
    base_url::BaseUrl,
    context::{BotContext, Config, Services},
    error::{AppError, Result},
};

/// How long to wait for the `yt-dlp --version` probe at startup.
const YTDLP_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long to wait for the voice sessions to close during shutdown.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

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

/// Resolves when the process is asked to stop: SIGINT (Ctrl-C) on every
/// platform, plus SIGTERM on Unix (the signal containers and service managers
/// send). The resolved value is the signal name, for logging.
async fn shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = match signal(SignalKind::terminate()) {
            Ok(terminate) => terminate,
            Err(err) => {
                warn!(
                    %err,
                    "Failed to install a SIGTERM handler; only SIGINT will shut down gracefully."
                );
                let _ = tokio::signal::ctrl_c().await;
                return "SIGINT";
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => "SIGINT",
            _ = terminate.recv() => "SIGTERM",
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "SIGINT"
    }
}

/// Whether `path` is a usable yt-dlp binary (it answers `--version`).
async fn yt_dlp_usable(path: &std::path::Path) -> bool {
    let mut command = tokio::process::Command::new(path);
    command
        .arg("--version")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    match tokio::time::timeout(YTDLP_PROBE_TIMEOUT, command.status()).await {
        Ok(Ok(status)) => status.success(),
        Ok(Err(err)) => {
            warn!(%err, binary = %path.display(), "yt-dlp is not runnable");
            false
        }
        Err(_) => {
            warn!(binary = %path.display(), "yt-dlp did not answer `--version` in time");
            false
        }
    }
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
        .map_err(crate::db::database_error)?;

    sqlx::migrate!("./migrations")
        .run(&db)
        .await
        .map_err(|err| crate::db::database_error(sqlx::Error::from(err)))?;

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
    let mut lavalink = if let Some(url) = lavalink_url {
        let password = std::env::var("LAVALINK_PASSWORD")
            .ok()
            .or_else(|| std::env::var("NODELINK_PASSWORD").ok())
            .unwrap_or_default();
        if password.is_empty() {
            warn!("LAVALINK_PASSWORD is empty; Lavalink requests may be rejected.");
        }
        Some(crate::voice::lavalink::LavalinkClient::new(url, password, u64::from(user_id)).await?)
    } else {
        info!("LAVALINK_URL is not set; music playback is disabled.");
        None
    };

    // Voice transport override: when set, the bot connects to the operator's
    // LiveKit server (LIVEKIT_URL) instead of the endpoint from the Fluxer
    // voice grant; with API credentials it mints its own join tokens.
    //
    // `YtdlpResolver::from_env` only builds an HTTP client and records the
    // binary path — it never runs yt-dlp — and `Services::new` requires a
    // resolver, so it is constructed either way. The binary is probed only
    // when music is configured: a missing or unusable yt-dlp disables music
    // with a warning instead of preventing the bot from booting.
    let ytdlp = crate::voice::ytdlp::YtdlpResolver::from_env()
        .map_err(|err| err.raise(AppError::config("Failed to initialize the yt-dlp resolver")))?;
    if lavalink.is_some() {
        if yt_dlp_usable(ytdlp.path()).await {
            info!(
                ytdlp = %ytdlp.path().display(),
                "Music media will be resolved with yt-dlp"
            );
        } else {
            warn!(
                ytdlp = %ytdlp.path().display(),
                "yt-dlp is not usable; music playback is disabled."
            );
            lavalink = None;
        }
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
    // `start_cancellable` runs the gateway until the shutdown signal resolves,
    // stops the gateway cleanly, and returns the future's value (the signal
    // name) alongside the resume info.
    let (_, signal) = crate::error::fluxer(client.start_cancellable(shutdown_signal()).await)?;
    info!(%signal, "Shutdown signal received; closing voice sessions and the database pool.");

    // Best-effort voice teardown. The voice manager has no bulk shutdown API,
    // so leave each guild the gateway cache knows about: that sends the
    // gateway op 4 (which fails fast below because the client is gone),
    // aborts the guild's pump (killing its FFmpeg child) and closes the
    // LiveKit room. Dropping the client first releases the gateway.
    let guild_ids: Vec<_> = client
        .context()
        .cache
        .guilds
        .iter()
        .map(|entry| *entry.key())
        .collect();
    drop(client);

    let close_voice = async {
        for guild_id in guild_ids {
            let _ = ctx.services.voice.leave(guild_id).await;
        }
    };
    if tokio::time::timeout(SHUTDOWN_TIMEOUT, close_voice)
        .await
        .is_err()
    {
        warn!("Timed out waiting for the voice sessions to close; continuing shutdown.");
    }

    ctx.services.db.close().await;
    Ok(())
}
