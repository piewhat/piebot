use fluxer_neptunium::{cache::CachedMessage, prelude::*};

use crate::error::Result;

/// Handles the `!ping` command.
pub async fn handle(fluxer: &Context, message: &CachedMessage) -> Result<()> {
    crate::error::fluxer(message.reply(fluxer, "Pong!").await)?;
    Ok(())
}
