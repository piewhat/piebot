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
    /// `!clear <n>`
    Clear(ClearArgs),
    /// `!join [voice channel]`
    Join(JoinArgs),
    /// `!leave`
    Leave,
    /// `!play <query|url>`
    Play(PlayArgs),
    /// `!skip`
    Skip,
    /// `!stop`
    Stop,
    /// `!queue`
    Queue,
    /// `!help [command]`
    Help(Option<String>),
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
    /// `!add quote <name>` with no URL argument — the URL may still be supplied
    /// by an attachment (on this message or its reply target), which the
    /// handler resolves before deciding the command is incomplete.
    QuoteNeedsUrl { name: String },
    /// The `wisdom` or `quote` subcommand was given but required arguments are
    /// missing (e.g. `!add wisdom` with no phrase).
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
    /// `!remove wisdom` / `!remove quote` with no name: send the caller a
    /// numbered list of their own entries (DM if possible), and remove by
    /// number with `!remove <kind> <number>`.
    List { kind: Kind },
    /// `!remove wisdom <number>` / `!remove quote <number>`: remove the Nth
    /// entry of the caller's own ordered list (see [`crate::commands::listing`]).
    WisdomByNumber { number: u32 },
    /// `!remove quote <number>`
    QuoteByNumber { number: u32 },
    /// An unknown subcommand (e.g. `!remove foobar`).
    Unknown { kind: String },
}

/// The inclusive upper bound of `!clear <n>`: the API rejects bulk deletes of
/// more than 100 messages (`CannotDeleteMoreThan100Messages`) and a message
/// page holds at most 100 messages, so 100 is both the natural and the
/// maximally cheap bound for a single `!clear`.
pub const MAX_CLEAR_COUNT: u8 = 100;

/// Typed arguments for the `!clear` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClearArgs {
    /// `!clear <n>`: delete the last `n` messages (`1..=MAX_CLEAR_COUNT`).
    Count { count: u8 },
    /// `!clear` with no count.
    Missing,
    /// `!clear <token>` where the token is not a whole number (e.g. `!clear all`).
    NotANumber { token: String },
    /// `!clear <n>` where `n` is outside `1..=MAX_CLEAR_COUNT` (including
    /// values too large to parse). The raw token is kept for the error message.
    OutOfRange { token: String },
}

/// Typed arguments for the `!join` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinArgs {
    /// What the user asked to join: a channel mention (`<#123>`), a raw
    /// channel ID, or `None` for "join the channel I am in right now" (the
    /// handler resolves that from the voice-state registry).
    pub target: Option<String>,
}

/// Typed arguments for the `!play` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlayArgs {
    /// The search query or media URL (`ytsearch:`-prefixed by the client
    /// when it is not a URL).
    pub query: String,
}

/// The subcommand kind of `!add` / `!remove`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The `wisdom` kind.
    Wisdom,
    /// The `quote` kind.
    Quote,
}

impl Kind {
    /// The kind's name, as it appears in commands.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Kind::Wisdom => "wisdom",
            Kind::Quote => "quote",
        }
    }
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
    /// Longer explanation shown by `!help <name>`; `None` keeps help terse.
    pub details: &'static str,
}

/// The command registry, used to generate help text.
pub const COMMANDS: &[CommandInfo] = &[
    CommandInfo {
        name: "ping",
        description: "Check bot responsiveness.",
        usage: "!ping",
        details: "Checks that the bot is running and responding.",
    },
    CommandInfo {
        name: "image",
        description: "Search for an image.",
        usage: "!image <query>",
        details: "Searches Google Images for the query and posts the best result.\n\
                  Example: `!image cute cat`",
    },
    CommandInfo {
        name: "wisdom",
        description: "Show a random wisdom, or search for one.",
        usage: "!wisdom [query]",
        details: "Without a query, shows a random wisdom from this server.\n\
                  With a query, shows the first wisdom whose phrase partially matches.\n\
                  Example: `!wisdom be excellent`",
    },
    CommandInfo {
        name: "add",
        description: "Add a piece of wisdom or a quote.",
        usage: "!add wisdom <phrase> | !add quote <name> [url]",
        details: "`!add wisdom <phrase>` — saves a quote of your wisdom for this server.\n\
                  `!add quote <name> [url]` — saves a linkable quote (e.g. a video or image).\n\
                  The URL is optional for quotes: reply to a message with a file/image \
                  attachment and run `!add quote <name>` (or attach the file to the command \
                  message itself) and the attachment's URL is used. If both an explicit URL \
                  and an attachment are available, the explicit URL wins.",
    },
    CommandInfo {
        name: "remove",
        description: "Remove one of your wisdoms or a quote.",
        usage: "!remove wisdom [phrase|#] | !remove quote [name|#]",
        details: "Removes an entry by exact name: `!remove wisdom <phrase>` or \
                  `!remove quote <name>`. Only the entry's owner (or an administrator) \
                  may remove it.\n\
                  With no name (`!remove wisdom` / `!remove quote`) the bot DMs you a \
                  numbered list of your own entries for this server; remove one with \
                  its number: `!remove wisdom 3` or `!remove quote 3`. Numbers map to \
                  the current ordered list, so list again if entries changed.",
    },
    CommandInfo {
        name: "clear",
        description: "Delete the last few messages in this channel.",
        usage: "!clear <n>",
        details: "Deletes the last `n` messages in the current channel (most recent \
                  first), where `n` is between 1 and 100. Requires the Manage Messages \
                  permission or administrator. The `!clear` command message itself is kept \
                  so the summary can reply to it, and messages that cannot be deleted \
                  (e.g. system messages) are skipped.\n\
                  Example: `!clear 20`",
    },
    CommandInfo {
        name: "join",
        description: "Join one of the server's voice channels.",
        usage: "!join [#voice-channel] or !join <voice-channel-id>",
        details: "Joins the voice channel given as a channel mention (`!join <#123>`) or a \n\
                  channel ID (`!join 123456789012345678`). Channel names are not supported \n\
                  yet. With no argument the bot joins the voice channel you are in right now \n\
                  (so join one first, then run `!join` again). The bot joins and stays \n\
                  connected until `!leave`.\n\
                  Example: `!join <#1427764813854588940>`",
    },
    CommandInfo {
        name: "leave",
        description: "Leave the current voice channel.",
        usage: "!leave",
        details: "Disconnects the bot from the voice channel it is currently in.",
    },
    CommandInfo {
        name: "play",
        description: "Play a song or playlist from the music server.",
        usage: "!play <query or URL>",
        details: "Searches Lavalink for the query and plays the top YouTube result, or plays \
                  a YouTube URL directly. Other media sources can be resolved but are not yet \
                  supported by the stream adapter. The bot must be in a voice channel (`!join`). \
                  Additional `!play` calls queue behind the current track.\n\
                  Example: `!play never gonna give you up`",
    },
    CommandInfo {
        name: "skip",
        description: "Skip the current track.",
        usage: "!skip",
        details: "Ends the current track and plays the next one in the queue. When the queue \
                  is empty, the bot stays connected and publishes silence.",
    },
    CommandInfo {
        name: "stop",
        description: "Stop playback and clear the queue.",
        usage: "!stop",
        details: "Stops the current track and removes every queued track. The bot stays in \
                  the voice channel and publishes silence until `!leave` or a new `!play`.",
    },
    CommandInfo {
        name: "queue",
        description: "Show the current track and the queue.",
        usage: "!queue",
        details: "Lists what is playing right now and the tracks queued behind it.",
    },
    CommandInfo {
        name: "help",
        description: "Show this help message.",
        usage: "!help [command]",
        details: "With no argument, lists all commands. With a command name, shows that \
                  command's usage details (e.g. `!help remove`).",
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
        "clear" => Command::Clear(parse_clear_args(args)),
        "join" => Command::Join(JoinArgs {
            target: args.next().map(str::to_string),
        }),
        "leave" => Command::Leave,
        "play" => Command::Play(PlayArgs {
            query: args.rest().to_string(),
        }),
        "skip" => Command::Skip,
        "stop" => Command::Stop,
        "queue" => Command::Queue,
        "help" => Command::Help(args.next().map(str::to_string)),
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
            // The URL is optional at parse time: an attachment (on this
            // message or the one it replies to) may supply it. Anything that
            // is not a valid URL stays a token so the handler can tell
            // "missing URL" apart from "malformed URL".
            match args.next_url() {
                Some(url) => AddArgs::Quote {
                    name: name.to_string(),
                    url,
                },
                None => AddArgs::QuoteNeedsUrl {
                    name: name.to_string(),
                },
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
                // No phrase: offer the numbered-list flow instead of a bare
                // usage error.
                RemoveArgs::List { kind: Kind::Wisdom }
            } else if let Some(number) = parse_number(&phrase) {
                RemoveArgs::WisdomByNumber { number }
            } else {
                RemoveArgs::Wisdom { phrase }
            }
        }
        "quote" => {
            let Some(name) = args.next() else {
                return RemoveArgs::List { kind: Kind::Quote };
            };
            if let Some(number) = parse_number(name) {
                RemoveArgs::QuoteByNumber { number }
            } else {
                RemoveArgs::Quote {
                    name: name.to_string(),
                }
            }
        }
        _ => RemoveArgs::Unknown { kind },
    }
}

fn parse_clear_args(mut args: Args<'_>) -> ClearArgs {
    let Some(token) = args.next() else {
        return ClearArgs::Missing;
    };
    // Only a purely-digit token is a count: anything else (`all`, `-3`, `5x`)
    // is reported back to the caller as not a number.
    if !token.bytes().all(|b| b.is_ascii_digit()) {
        return ClearArgs::NotANumber {
            token: token.to_string(),
        };
    }
    let Ok(count) = token.parse::<u64>() else {
        // Digits too long for a `u64`: a number, but certainly out of range.
        return ClearArgs::OutOfRange {
            token: token.to_string(),
        };
    };
    if (1..=u64::from(MAX_CLEAR_COUNT)).contains(&count) {
        // The range check guarantees the value fits in a `u8`.
        ClearArgs::Count {
            count: u8::try_from(count).expect("clear count is at most MAX_CLEAR_COUNT (100)"),
        }
    } else {
        ClearArgs::OutOfRange {
            token: token.to_string(),
        }
    }
}

/// Parses a strict positive 1-based list number (`1`-`999`), or `None` when
/// the token is not exactly such a number.
///
/// Strictness matters: a phrase or name that happens to be numeric (e.g. the
/// wisdom `42`) is treated as a name, not a list index — only tokens that are
/// *purely* digits are numbers, and a token with a leading `#`, `0`, or more
/// than three digits is not a number at all.
fn parse_number(token: &str) -> Option<u32> {
    if token.is_empty() || token.len() > 3 || !token.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let number: u32 = token.parse().ok()?;
    (1..=999).contains(&number).then_some(number)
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
        // Missing URL: parsed as "needs URL" so the handler can try an
        // attachment before giving up.
        assert_eq!(
            parse("add quote pie"),
            Command::Add(AddArgs::QuoteNeedsUrl {
                name: "pie".to_string()
            })
        );
        // A non-URL token after the name is also "needs URL" — the handler
        // distinguishes attachment-availability from the final usage error.
        assert_eq!(
            parse("add quote pie not-a-url"),
            Command::Add(AddArgs::QuoteNeedsUrl {
                name: "pie".to_string()
            })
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
        // No phrase: the numbered-list flow.
        assert_eq!(
            parse("remove wisdom"),
            Command::Remove(RemoveArgs::List { kind: Kind::Wisdom })
        );
        // A numeric phrase is a list index, not a name.
        assert_eq!(
            parse("remove wisdom 2"),
            Command::Remove(RemoveArgs::WisdomByNumber { number: 2 })
        );
        // Only purely-digit tokens up to three digits count as numbers.
        assert_eq!(
            parse("remove wisdom 0"),
            Command::Remove(RemoveArgs::Wisdom {
                phrase: "0".to_string()
            })
        );
        assert_eq!(
            parse("remove wisdom #2"),
            Command::Remove(RemoveArgs::Wisdom {
                phrase: "#2".to_string()
            })
        );
        assert_eq!(
            parse("remove wisdom 1000"),
            Command::Remove(RemoveArgs::Wisdom {
                phrase: "1000".to_string()
            })
        );
        assert_eq!(
            parse("remove wisdom 2a"),
            Command::Remove(RemoveArgs::Wisdom {
                phrase: "2a".to_string()
            })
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
        // No name: the numbered-list flow.
        assert_eq!(
            parse("remove quote"),
            Command::Remove(RemoveArgs::List { kind: Kind::Quote })
        );
        // A numeric name is a list index, not a name.
        assert_eq!(
            parse("remove quote 3"),
            Command::Remove(RemoveArgs::QuoteByNumber { number: 3 })
        );
        assert_eq!(
            parse("remove quote 999"),
            Command::Remove(RemoveArgs::QuoteByNumber { number: 999 })
        );
        // 1000 is out of range and stays a name.
        assert_eq!(
            parse("remove quote 1000"),
            Command::Remove(RemoveArgs::Quote {
                name: "1000".to_string()
            })
        );
        assert_eq!(
            parse("remove quote #4"),
            Command::Remove(RemoveArgs::Quote {
                name: "#4".to_string()
            })
        );
    }

    #[test]
    fn parses_help() {
        assert_eq!(parse("help"), Command::Help(None));
        assert_eq!(
            parse("help remove"),
            Command::Help(Some("remove".to_string()))
        );
        // The topic is passed through verbatim; resolving it is the handler's job.
        assert_eq!(
            parse("help FOOBAR"),
            Command::Help(Some("FOOBAR".to_string()))
        );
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
    fn parses_clear() {
        assert_eq!(
            parse("clear 5"),
            Command::Clear(ClearArgs::Count { count: 5 })
        );
        // The bounds of the accepted range are inclusive.
        assert_eq!(
            parse("clear 1"),
            Command::Clear(ClearArgs::Count { count: 1 })
        );
        assert_eq!(
            parse("clear 100"),
            Command::Clear(ClearArgs::Count { count: 100 })
        );
        // No count: the handler replies with usage help.
        assert_eq!(parse("clear"), Command::Clear(ClearArgs::Missing));
        // Non-numeric arguments are rejected with a clear user-facing message.
        assert_eq!(
            parse("clear all"),
            Command::Clear(ClearArgs::NotANumber {
                token: "all".to_string()
            })
        );
        assert_eq!(
            parse("clear -3"),
            Command::Clear(ClearArgs::NotANumber {
                token: "-3".to_string()
            })
        );
        assert_eq!(
            parse("clear 5x"),
            Command::Clear(ClearArgs::NotANumber {
                token: "5x".to_string()
            })
        );
        // Out-of-range counts are reported as such, not as non-numbers.
        assert_eq!(
            parse("clear 0"),
            Command::Clear(ClearArgs::OutOfRange {
                token: "0".to_string()
            })
        );
        assert_eq!(
            parse("clear 101"),
            Command::Clear(ClearArgs::OutOfRange {
                token: "101".to_string()
            })
        );
        // Digits too large for any integer type are still "out of range".
        assert_eq!(
            parse("clear 99999999999999999999999999"),
            Command::Clear(ClearArgs::OutOfRange {
                token: "99999999999999999999999999".to_string()
            })
        );
        // Trailing junk is ignored (only the first token is the count).
        assert_eq!(
            parse("clear 5 now"),
            Command::Clear(ClearArgs::Count { count: 5 })
        );
        // Leading zeros are still a number (numeric, not textual, comparison).
        assert_eq!(
            parse("clear 005"),
            Command::Clear(ClearArgs::Count { count: 5 })
        );
    }

    #[test]
    fn parses_join() {
        assert_eq!(parse("join"), Command::Join(JoinArgs { target: None }));
        assert_eq!(
            parse("join #music"),
            Command::Join(JoinArgs {
                target: Some("#music".to_string())
            })
        );
        assert_eq!(
            parse("join <#123456789012345678>"),
            Command::Join(JoinArgs {
                target: Some("<#123456789012345678>".to_string())
            })
        );
        assert_eq!(
            parse("join 123456789012345678"),
            Command::Join(JoinArgs {
                target: Some("123456789012345678".to_string())
            })
        );
    }

    #[test]
    fn parses_leave() {
        assert_eq!(parse("leave"), Command::Leave);
        assert_eq!(parse("leave now"), Command::Leave);
    }

    #[test]
    fn parses_play() {
        assert_eq!(
            parse("play never gonna give you up"),
            Command::Play(PlayArgs {
                query: "never gonna give you up".to_string()
            })
        );
        assert_eq!(
            parse("play https://www.youtube.com/watch?v=dQw4w9WgXcQ"),
            Command::Play(PlayArgs {
                query: "https://www.youtube.com/watch?v=dQw4w9WgXcQ".to_string()
            })
        );
        // No query: the handler replies with usage help.
        assert_eq!(
            parse("play"),
            Command::Play(PlayArgs {
                query: String::new()
            })
        );
    }

    #[test]
    fn parses_skip_stop_queue() {
        assert_eq!(parse("skip"), Command::Skip);
        assert_eq!(parse("stop"), Command::Stop);
        assert_eq!(parse("queue"), Command::Queue);
        // Trailing junk is ignored (the commands take no arguments).
        assert_eq!(parse("skip now"), Command::Skip);
    }

    #[test]
    fn registry_has_all_commands() {
        let names: Vec<_> = COMMANDS.iter().map(|c| c.name).collect();
        assert!(names.contains(&"ping"));
        assert!(names.contains(&"image"));
        assert!(names.contains(&"wisdom"));
        assert!(names.contains(&"add"));
        assert!(names.contains(&"remove"));
        assert!(names.contains(&"clear"));
        assert!(names.contains(&"join"));
        assert!(names.contains(&"leave"));
        assert!(names.contains(&"play"));
        assert!(names.contains(&"skip"));
        assert!(names.contains(&"stop"));
        assert!(names.contains(&"queue"));
        assert!(names.contains(&"help"));
    }
}
