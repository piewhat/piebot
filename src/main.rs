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
    voice::ytdlp,
};

/// How long to wait for the `yt-dlp --version` probe at startup.
const YTDLP_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// How often the background task re-checks for a newer yt-dlp release. yt-dlp
/// ships YouTube extractor fixes often and a stale binary is the usual cause
/// of resolve failures; 12 hours picks up a release the same day without
/// hammering the release feed (an up-to-date check is a single ~1 s run).
const YTDLP_UPDATE_INTERVAL: Duration = Duration::from_secs(12 * 60 * 60);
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

/// Best-effort yt-dlp self-update at startup, then a periodic background
/// update.
///
/// `try_self_update` logs its own outcome and never fails startup: a missing
/// binary, a network error, or exit 100 (read-only binary directory) leaves
/// the binary that just passed the probe in place. Returns `false` only when
/// the updater replaced the binary with one that no longer answers
/// `--version`, which is the one case where music must be disabled.
async fn update_ytdlp(path: &std::path::Path) -> bool {
    // `YTDLP_PATH` is expected to be UTF-8; a lossy rewrite could point the
    // updater at a different file, so skip rather than guess.
    let Some(binary) = path.to_str() else {
        warn!(
            ytdlp = %path.display(),
            "The yt-dlp path is not valid UTF-8; self-update is disabled."
        );
        return true;
    };
    if ytdlp::try_self_update(binary).await.is_some() && !yt_dlp_usable(path).await {
        warn!(
            ytdlp = %path.display(),
            "The updated yt-dlp is not usable; music playback is disabled."
        );
        return false;
    }
    // The first periodic check runs after the interval; the startup update
    // above already covered the immediate case.
    drop(ytdlp::spawn_update_task(
        binary.to_string(),
        YTDLP_UPDATE_INTERVAL,
    ));
    true
}

async fn run() -> Result<()> {
    // Remove media temp files left behind by a previous process that died
    // without running its destructors (SIGKILL, OOM, crash). Only files older
    // than an hour are touched, so a concurrent instance's live download is
    // safe.
    let swept = ytdlp::sweep_stale_media_files();
    if swept > 0 {
        info!(
            files = swept,
            "Removed stale media temp files from a previous run"
        );
    }

    // Enforce the media cache budget at startup too: a process that was down
    // for a while (or a cache filled by a burst of downloads) is trimmed to
    // `MEDIA_CACHE_MAX_AGE_DAYS` / `MEDIA_CACHE_MAX_BYTES` before serving.
    let evicted = ytdlp::evict_media_cache();
    if evicted > 0 {
        info!(
            files = evicted,
            "Evicted media cache files older than the configured limits"
        );
    }

    let token = std::env::var("FLUXER_TOKEN")
        .map_err(|_| AppError::config("FLUXER_TOKEN environment variable is missing"))?;

    let db_url = std::env::var("DATABASE_URL")
        .map_err(|_| AppError::config("DATABASE_URL environment variable is missing"))?;

    let prefix = std::env::var("PREFIX").unwrap_or_else(|_| "!".to_string());

    let instance_root = BaseUrl::parse(
        &std::env::var("FLUXER_INSTANCE_ROOT").unwrap_or_else(|_| "https://fluxer.com".to_string()),
    )
    .map_err(|err| {
        exn::Exn::new(err).raise(AppError::config(
            "FLUXER_INSTANCE_ROOT is not a valid instance root URL",
        ))
    })?;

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
    let ytdlp = ytdlp::YtdlpResolver::from_env()
        .map_err(|err| err.raise(AppError::config("Failed to initialize the yt-dlp resolver")))?;
    if lavalink.is_some() {
        let path = ytdlp.path();
        if yt_dlp_usable(path).await {
            info!(
                ytdlp = %path.display(),
                "Music media will be resolved with yt-dlp"
            );
            // Probe first, then update, then re-probe: the binary is known
            // good before the updater touches it, and a replacement that does
            // not answer `--version` disables music instead of failing every
            // resolve later.
            if !update_ytdlp(path).await {
                lavalink = None;
            }
        } else {
            warn!(
                ytdlp = %path.display(),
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
