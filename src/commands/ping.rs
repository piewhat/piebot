use fluxer_neptunium::{cache::CachedMessage, prelude::*};

use crate::error::{Result, fluxer_error};

/// Handles the `!ping` command: replies with a simple pong message.
pub async fn handle(fluxer: &Context, message: &CachedMessage) -> Result<()> {
    fluxer_error(message.reply(fluxer, "Pong!").await)?;
    Ok(())
}
