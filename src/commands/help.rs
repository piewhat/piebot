use fluxer_neptunium::{cache::CachedMessage, prelude::*};

use crate::{
    commands::parse::{COMMANDS, Category, CommandInfo},
    error::Result,
};

/// Handles the `{prefix}help` command — builds the help text from the registry
/// so help can never drift from the implemented commands.
///
/// With no argument, lists all commands grouped by category; with a command
/// name or alias (`{prefix}help remove`, `{prefix}help r`), shows that
/// command's usage details. An unknown topic replies with an unknown-command
/// note. DMs are allowed: the help text is not guild-scoped.
pub async fn handle(
    fluxer: &Context,
    message: &CachedMessage,
    prefix: &str,
    topic: Option<&str>,
) -> Result<()> {
    let help = match topic {
        Some(topic) => match find_command(topic) {
            Some(cmd) => render_command(cmd, prefix),
            None => format!("Unknown command: `{topic}`. Try `{prefix}help` for the full list."),
        },
        None => render_list(prefix),
    };
    crate::error::fluxer(message.reply(fluxer, help).await)?;
    Ok(())
}

/// Renders the grouped command list: one section per category, listing each
/// command's canonical name and description.
#[must_use]
pub fn render_list(prefix: &str) -> String {
    let mut help = String::from("**PieBot commands**\n");
    for category in Category::ALL {
        let commands: Vec<&CommandInfo> = COMMANDS
            .iter()
            .filter(|cmd| cmd.category == *category)
            .collect();
        if commands.is_empty() {
            continue;
        }
        help.push_str(&format!("\n**{}**\n", category.title()));
        for cmd in commands {
            help.push_str(&format!("`{prefix}{}` — {}\n", cmd.name, cmd.description));
        }
    }
    help.push_str(&format!(
        "\nUse `{prefix}help <command>` for details on a command."
    ));
    help
}

/// Renders the per-command help: canonical name, description, prefix-aware
/// usage (only when the command takes arguments — for no-argument commands the
/// usage is just the name already shown in the heading), aliases, and details.
#[must_use]
pub fn render_command(cmd: &CommandInfo, prefix: &str) -> String {
    let mut text = format!(
        "**`{prefix}{name}`** — {description}\n",
        name = cmd.name,
        description = cmd.description,
    );
    if cmd.takes_arguments(prefix) {
        text.push_str(&format!("Usage: `{}`\n", cmd.usage_with(prefix)));
    }
    if !cmd.aliases.is_empty() {
        let aliases = cmd
            .aliases
            .iter()
            .map(|alias| format!("`{prefix}{alias}`"))
            .collect::<Vec<_>>()
            .join(", ");
        text.push_str(&format!("Aliases: {aliases}\n"));
    }
    text.push('\n');
    text.push_str(&cmd.details_with(prefix));
    text
}

/// Finds a command by canonical name or alias (case-insensitive).
#[must_use]
pub fn find_command(name: &str) -> Option<&'static CommandInfo> {
    crate::commands::parse::resolve_command(name)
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

    #[test]
    fn finds_commands_by_alias() {
        assert_eq!(find_command("p").map(|c| c.name), Some("play"));
        assert_eq!(find_command("NEXT").map(|c| c.name), Some("skip"));
        assert_eq!(find_command("np").map(|c| c.name), Some("queue"));
        assert_eq!(find_command("player").map(|c| c.name), Some("player"));
        assert_eq!(find_command("Controls").map(|c| c.name), Some("player"));
        assert_eq!(find_command("dc").map(|c| c.name), Some("leave"));
        assert_eq!(find_command("h").map(|c| c.name), Some("help"));
    }

    #[test]
    fn list_groups_commands_by_category() {
        let help = render_list("!");
        // Headings appear in the documented order.
        let music = help.find("**Music**").expect("music heading");
        let saved = help.find("**Saved content**").expect("saved heading");
        let moderation = help.find("**Moderation**").expect("moderation heading");
        let misc = help.find("**Misc**").expect("misc heading");
        assert!(music < saved && saved < moderation && moderation < misc);

        // Each command is listed once, in its category's section.
        for cmd in COMMANDS {
            let line = format!("`!{}` — {}", cmd.name, cmd.description);
            assert_eq!(
                help.matches(&line).count(),
                1,
                "command {} should appear exactly once",
                cmd.name
            );
        }
        // Aliases are not list rows.
        assert!(!help.contains("`!np`"));
        assert!(!help.contains("`!p` —"));
    }

    #[test]
    fn list_uses_the_configured_prefix() {
        let help = render_list("?");
        assert!(help.contains("`?play` — "));
        assert!(help.contains("Use `?help <command>`"));
        assert!(!help.contains("`!play"));
    }

    #[test]
    fn per_command_help_shows_prefix_usage_and_aliases() {
        let play = find_command("play").expect("play");
        let text = render_command(play, "?");
        assert!(text.starts_with("**`?play`** — "));
        assert!(text.contains("Usage: `?play <query or URL>`"));
        assert!(text.contains("Aliases: `?p`"));

        // No-argument commands do not repeat the bare usage line.
        let ping = find_command("ping").expect("ping");
        let text = render_command(ping, "!");
        assert!(text.starts_with("**`!ping`** — "));
        assert!(!text.contains("Usage:"));
        assert!(!text.contains("Aliases:"));

        // Multiple aliases are listed.
        let skip = find_command("skip").expect("skip");
        let text = render_command(skip, "!");
        assert!(text.contains("Aliases: `!s`, `!next`"));
        assert!(!text.contains("Usage:"));
    }
}
