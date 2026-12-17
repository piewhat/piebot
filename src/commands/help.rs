use fluxer_neptunium::{cache::CachedMessage, prelude::*};

use crate::{commands::parse::COMMANDS, error::Result};

/// Handles the `!help` command — builds the help text from the registry so
/// help can never drift from the implemented commands.
pub async fn handle(fluxer: &Context, message: &CachedMessage, prefix: &str) -> Result<()> {
    let mut help = String::from("**PieBot commands**\n");
    for cmd in COMMANDS {
        help.push_str(&format!(
            "`{prefix}{}` — {} (`{}`)\n",
            cmd.name, cmd.description, cmd.usage
        ));
    }
    crate::error::fluxer(message.reply(fluxer, help).await)?;
    Ok(())
}
