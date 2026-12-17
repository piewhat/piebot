//! Typed command parsing and dispatch.
//!
//! Commands are represented as a closed enum with typed argument structs,
//! parsed from the raw input string by a pure function. This makes it impossible
//! to add a command variant without handling it in the dispatch match — the
//! compiler enforces exhaustiveness.

use crate::args::Args;

/// A parsed command with typed arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// `!ping`
    Ping,
    /// `!image <query>`
    Image(ImageArgs),
    /// `!wisdom [query]`
    Wisdom(WisdomArgs),
    /// `!add wisdom <phrase>` or `!add quote <name> <url>`
    Add(AddArgs),
    /// `!remove wisdom <phrase>` or `!remove quote <name>`
    Remove(RemoveArgs),
    /// `!help`
    Help,
    /// An unrecognized command.
    Unknown(String),
}

/// Typed arguments for the `!image` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageArgs {
    /// The search query (may be empty).
    pub query: String,
}

/// Typed arguments for the `!wisdom` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WisdomArgs {
    /// Optional search query (empty for random wisdom).
    pub query: String,
}

/// Typed arguments for the `!add` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddArgs {
    /// `!add wisdom <phrase>`
    Wisdom { phrase: String },
    /// `!add quote <name> <url>`
    Quote { name: String, url: reqwest::Url },
    /// The `wisdom` or `quote` subcommand was given but required arguments are
    /// missing (e.g. `!add wisdom` with no phrase, or `!add quote` with no url).
    Incomplete { kind: Kind },
    /// An unknown subcommand (e.g. `!add foobar`).
    Unknown { kind: String },
}

/// Typed arguments for the `!remove` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoveArgs {
    /// `!remove wisdom <phrase>`
    Wisdom { phrase: String },
    /// `!remove quote <name>`
    Quote { name: String },
    /// The `wisdom` or `quote` subcommand was given but required arguments are
    /// missing (e.g. `!remove wisdom` with no phrase).
    Incomplete { kind: Kind },
    /// An unknown subcommand (e.g. `!remove foobar`).
    Unknown { kind: String },
}

/// The subcommand kind of `!add` / `!remove`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The `wisdom` kind.
    Wisdom,
    /// The `quote` kind.
    Quote,
}

/// A command registry entry for help text generation.
#[derive(Debug, Clone, Copy)]
pub struct CommandInfo {
    /// The command name (without prefix).
    pub name: &'static str,
    /// A one-line description.
    pub description: &'static str,
    /// Usage syntax.
    pub usage: &'static str,
}

/// The command registry, used to generate help text.
pub const COMMANDS: &[CommandInfo] = &[
    CommandInfo {
        name: "ping",
        description: "Check bot responsiveness.",
        usage: "!ping",
    },
    CommandInfo {
        name: "image",
        description: "Search for an image.",
        usage: "!image <query>",
    },
    CommandInfo {
        name: "wisdom",
        description: "Show a random wisdom, or search for one.",
        usage: "!wisdom [query]",
    },
    CommandInfo {
        name: "add",
        description: "Add a piece of wisdom or a quote.",
        usage: "!add wisdom <phrase> | !add quote <name> <url>",
    },
    CommandInfo {
        name: "remove",
        description: "Remove one of your wisdoms or a quote.",
        usage: "!remove wisdom <phrase> | !remove quote <name>",
    },
    CommandInfo {
        name: "help",
        description: "Show this help message.",
        usage: "!help",
    },
];

/// Parses a command from the input string (prefix already stripped).
#[must_use]
pub fn parse(input: &str) -> Command {
    let mut args = Args::new(input);

    let Some(name) = args.next_lower() else {
        return Command::Unknown(String::new());
    };

    match name.as_str() {
        "ping" => Command::Ping,
        "image" => Command::Image(ImageArgs {
            query: args.rest().to_string(),
        }),
        "wisdom" => Command::Wisdom(WisdomArgs {
            query: args.rest().to_string(),
        }),
        "add" => Command::Add(parse_add_args(args)),
        "remove" => Command::Remove(parse_remove_args(args)),
        "help" => Command::Help,
        _ => Command::Unknown(name),
    }
}

fn parse_add_args(mut args: Args<'_>) -> AddArgs {
    let Some(kind) = args.next_lower() else {
        return AddArgs::Unknown {
            kind: String::new(),
        };
    };

    match kind.as_str() {
        "wisdom" => {
            let phrase = args.rest().to_string();
            if phrase.is_empty() {
                AddArgs::Incomplete { kind: Kind::Wisdom }
            } else {
                AddArgs::Wisdom { phrase }
            }
        }
        "quote" => {
            let Some(name) = args.next() else {
                return AddArgs::Incomplete { kind: Kind::Quote };
            };
            let Some(url) = args.next_url() else {
                return AddArgs::Incomplete { kind: Kind::Quote };
            };
            AddArgs::Quote {
                name: name.to_string(),
                url,
            }
        }
        _ => AddArgs::Unknown { kind },
    }
}

fn parse_remove_args(mut args: Args<'_>) -> RemoveArgs {
    let Some(kind) = args.next_lower() else {
        return RemoveArgs::Unknown {
            kind: String::new(),
        };
    };

    match kind.as_str() {
        "wisdom" => {
            let phrase = args.rest().to_string();
            if phrase.is_empty() {
                RemoveArgs::Incomplete { kind: Kind::Wisdom }
            } else {
                RemoveArgs::Wisdom { phrase }
            }
        }
        "quote" => {
            let Some(name) = args.next() else {
                return RemoveArgs::Incomplete { kind: Kind::Quote };
            };
            RemoveArgs::Quote {
                name: name.to_string(),
            }
        }
        _ => RemoveArgs::Unknown { kind },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ping() {
        assert_eq!(parse("ping"), Command::Ping);
        assert_eq!(parse("  ping  "), Command::Ping);
    }

    #[test]
    fn parses_image() {
        assert_eq!(
            parse("image cute cat"),
            Command::Image(ImageArgs {
                query: "cute cat".to_string()
            })
        );
        assert_eq!(
            parse("image"),
            Command::Image(ImageArgs {
                query: String::new()
            })
        );
    }

    #[test]
    fn parses_wisdom() {
        assert_eq!(
            parse("wisdom"),
            Command::Wisdom(WisdomArgs {
                query: String::new()
            })
        );
        assert_eq!(
            parse("wisdom be excellent"),
            Command::Wisdom(WisdomArgs {
                query: "be excellent".to_string()
            })
        );
    }

    #[test]
    fn parses_add_wisdom() {
        assert_eq!(
            parse("add wisdom be excellent to each other"),
            Command::Add(AddArgs::Wisdom {
                phrase: "be excellent to each other".to_string()
            })
        );
        assert_eq!(
            parse("add wisdom"),
            Command::Add(AddArgs::Incomplete { kind: Kind::Wisdom })
        );
    }

    #[test]
    fn parses_add_quote() {
        assert_eq!(
            parse("add quote pie https://example.com/pie.mp3"),
            Command::Add(AddArgs::Quote {
                name: "pie".to_string(),
                url: reqwest::Url::parse("https://example.com/pie.mp3").unwrap(),
            })
        );
        // Missing URL.
        assert_eq!(
            parse("add quote pie"),
            Command::Add(AddArgs::Incomplete { kind: Kind::Quote })
        );
        // Invalid URL.
        assert_eq!(
            parse("add quote pie not-a-url"),
            Command::Add(AddArgs::Incomplete { kind: Kind::Quote })
        );
    }

    #[test]
    fn parses_remove_wisdom() {
        assert_eq!(
            parse("remove wisdom be excellent"),
            Command::Remove(RemoveArgs::Wisdom {
                phrase: "be excellent".to_string()
            })
        );
        assert_eq!(
            parse("remove wisdom"),
            Command::Remove(RemoveArgs::Incomplete { kind: Kind::Wisdom })
        );
    }

    #[test]
    fn parses_remove_quote() {
        assert_eq!(
            parse("remove quote pie"),
            Command::Remove(RemoveArgs::Quote {
                name: "pie".to_string()
            })
        );
        assert_eq!(
            parse("remove quote"),
            Command::Remove(RemoveArgs::Incomplete { kind: Kind::Quote })
        );
    }

    #[test]
    fn parses_help() {
        assert_eq!(parse("help"), Command::Help);
    }

    #[test]
    fn parses_unknown() {
        assert_eq!(parse("foobar"), Command::Unknown("foobar".to_string()));
        assert_eq!(parse(""), Command::Unknown(String::new()));
    }

    #[test]
    fn invalid_add_subcommand() {
        assert_eq!(
            parse("add foobar"),
            Command::Add(AddArgs::Unknown {
                kind: "foobar".to_string()
            })
        );
        assert_eq!(
            parse("add"),
            Command::Add(AddArgs::Unknown {
                kind: String::new()
            })
        );
    }

    #[test]
    fn invalid_remove_subcommand() {
        assert_eq!(
            parse("remove foobar"),
            Command::Remove(RemoveArgs::Unknown {
                kind: "foobar".to_string()
            })
        );
        assert_eq!(
            parse("remove"),
            Command::Remove(RemoveArgs::Unknown {
                kind: String::new()
            })
        );
    }

    #[test]
    fn registry_has_all_commands() {
        let names: Vec<_> = COMMANDS.iter().map(|c| c.name).collect();
        assert!(names.contains(&"ping"));
        assert!(names.contains(&"image"));
        assert!(names.contains(&"wisdom"));
        assert!(names.contains(&"add"));
        assert!(names.contains(&"remove"));
        assert!(names.contains(&"help"));
    }
}
