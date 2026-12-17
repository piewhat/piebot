mod commands;
mod context;
mod error;
mod starboard;

use std::sync::Arc;

use exn::ResultExt;
use fluxer_neptunium::{
    client::{Client, ClientConfig},
    prelude::*,
};
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt, prelude::*};

use crate::context::BotContext;
use crate::error::{AppError, ErrorKind};

#[tokio::main]
async fn main() -> error::Result<()> {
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

async fn run() -> error::Result<()> {
    let token = std::env::var("FLUXER_TOKEN").or_raise(|| {
        AppError::new(
            ErrorKind::Config,
            "FLUXER_TOKEN environment variable is missing",
        )
    })?;

    let db_url = std::env::var("DATABASE_URL").or_raise(|| {
        AppError::new(
            ErrorKind::Config,
            "DATABASE_URL environment variable is missing",
        )
    })?;

    let prefix = std::env::var("PREFIX").unwrap_or_else(|_| "!".to_string());

    let instance_root = std::env::var("FLUXER_INSTANCE_ROOT")
        .unwrap_or_else(|_| "https://fluxer.com".to_string())
        .trim_end_matches('/')
        .to_string();

    let db = sqlx::PgPool::connect(&db_url)
        .await
        .or_raise(|| AppError::new(ErrorKind::Config, "Failed to connect to the database"))?;

    sqlx::migrate!("./migrations")
        .run(&db)
        .await
        .or_raise(|| AppError::new(ErrorKind::Config, "Failed to run database migrations"))?;

    // Fluxer bot tokens are passed raw (no "Bot " prefix) and there are no
    // Discord-style gateway intents.
    let session_config = SessionConfig::builder().token(token).build();
    let client_config = ClientConfig::builder()
        .instance_root(instance_root.clone())
        .build();

    let mut client = Client::create_with_config(session_config, client_config)
        .await
        .or_raise(|| {
            AppError::new(
                ErrorKind::Config,
                "Failed to create the Fluxer client (instance discovery failed)",
            )
        })?;

    // The bot's own user ID comes from the token (`<user id>.<token>`).
    let user_id = client.context().get_user_id_from_token().ok_or_else(|| {
        AppError::new(
            ErrorKind::Config,
            "FLUXER_TOKEN is not a bot token of the expected `<user id>.<token>` format",
        )
    })?;

    let ctx = Arc::new(BotContext::new(db, instance_root));

    let handler = commands::Handler {
        ctx: Arc::clone(&ctx),
        prefix,
        user_id,
    };
    client.register_event_handler(handler);

    info!("Bot context initialized; connecting to the Fluxer gateway.");
    // `start` runs until the process exits; its Ok variant is uninhabited.
    match client.start().await {
        Err(err) => Err(AppError::new(
            ErrorKind::Fluxer,
            format!("The gateway session ended: {err}"),
        ))?,
        Ok(infallible) => match infallible {},
    }
}
