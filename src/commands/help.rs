use fluxer_neptunium::{cache::CachedMessage, prelude::*};

use crate::{commands::parse::COMMANDS, error::Result};

/// Handles the `!help` command — builds the help text from the registry so
/// help can never drift from the implemented commands.
///
/// With no argument, lists all commands; with a command name (`!help remove`),
/// shows that command's usage details. An unknown topic falls back to the
/// full list with a note.
pub async fn handle(
    fluxer: &Context,
    message: &CachedMessage,
    prefix: &str,
    topic: Option<&str>,
) -> Result<()> {
    let help = match topic {
        Some(topic) => match find_command(topic) {
            Some(cmd) => format!(
                "**`{prefix}{name}`** — {description}\nUsage: `{usage}`\n\n{details}",
                name = cmd.name,
                description = cmd.description,
                usage = cmd.usage,
                details = cmd.details,
            ),
            None => format!(
                "Unknown command: `{topic}`. Try `{}help` for the full list.",
                prefix
            ),
        },
        None => {
            let mut help = String::from("**PieBot commands**\n");
            for cmd in COMMANDS {
                help.push_str(&format!(
                    "`{prefix}{}` — {} (`{}`)\n",
                    cmd.name, cmd.description, cmd.usage
                ));
            }
            help.push_str(&format!(
                "\nUse `{prefix}help <command>` for details on a command."
            ));
            help
        }
    };
    crate::error::fluxer(message.reply(fluxer, help).await)?;
    Ok(())
}

/// Finds a command by name (case-insensitive).
#[must_use]
pub fn find_command(name: &str) -> Option<&'static crate::commands::parse::CommandInfo> {
    COMMANDS
        .iter()
        .find(|cmd| cmd.name.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_commands_case_insensitively() {
        assert!(find_command("remove").is_some());
        assert!(find_command("REMOVE").is_some());
        assert!(find_command("Help").is_some());
        assert!(find_command("nope").is_none());
    }
}
