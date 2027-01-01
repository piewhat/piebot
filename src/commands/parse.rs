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
    /// `!add wisdom <phrase>` or `!add quote <name>`
    Add(AddArgs),
    /// `!remove wisdom <phrase>` or `!remove quote <name>`
    Remove(RemoveArgs),
    /// `!wisdoms [page]`
    Wisdoms(PageArgs),
    /// `!quotes [page]`
    Quotes(PageArgs),
    /// `!quote [name]` / `!quote get <name>`: play a quote clip, or get the
    /// clip file as an attachment.
    Quote(QuoteArgs),
    /// `!clear [n|all]`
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
    /// `!pause`
    Pause,
    /// `!resume`
    Resume,
    /// `!restart`
    Restart,
    /// `!prev`
    Prev,
    /// `!player` (aliases `!controls`, `!c`): (re)post the player controls
    /// message in this channel.
    Player,
    /// `!volume [0-200]`
    Volume(VolumeArgs),
    /// `!playlist save|play|list|show|delete ...` (alias `!pl`)
    Playlist(PlaylistArgs),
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
    /// `!add quote <name> <url>` — a trailing URL token is still parsed into
    /// `url` for compatibility but is never fetched: the clip always comes
    /// from an attachment on this message or its reply target. The name is
    /// the trimmed remainder, so it may contain spaces.
    Quote { name: String, url: reqwest::Url },
    /// `!add quote <name>` with no URL argument — the clip comes from an
    /// attachment on this message or its reply target, which the handler
    /// resolves before deciding the command is incomplete. The name is the
    /// trimmed remainder, so it may contain spaces.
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

/// The count `!clear` uses when no argument is given.
pub const DEFAULT_CLEAR_COUNT: u8 = 10;

/// Typed arguments for the `!clear` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClearArgs {
    /// `!clear`, `!clear <n>` or `!clear all`: delete the last `count` messages
    /// (`1..=MAX_CLEAR_COUNT`). No argument means [`DEFAULT_CLEAR_COUNT`] and
    /// `all` means [`MAX_CLEAR_COUNT`].
    Count { count: u8 },
    /// `!clear <token>` where the token is neither a whole number nor `all`.
    NotANumber { token: String },
    /// `!clear <n>` where `n` is outside `1..=MAX_CLEAR_COUNT` (including
    /// values too large to parse). The raw token is kept for the error message.
    OutOfRange { token: String },
}

/// Typed arguments for the `!wisdoms [page]` and `!quotes [page]` commands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageArgs {
    /// A 1-based page number; `None` in the input means page 1.
    Page { page: u32 },
    /// A page token that is not a positive whole number (e.g. `!wisdoms abc`
    /// or `!wisdoms 0`). The raw token is kept for the error message.
    Invalid { token: String },
}

/// Typed arguments for the `!quote` command.
///
/// `!quote` plays a random clip, `!quote <name>` plays that one, and
/// `!quote get <name>` uploads the clip file as an attachment instead of
/// playing it. `get` is a subcommand only when a second token follows it, so a
/// quote literally named `get` is still playable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuoteArgs {
    /// `!quote`: play a random quote clip.
    Random,
    /// `!quote <name>`: play the quote called `name`.
    Play {
        /// The quote's `(guild_id, name)` key.
        name: String,
    },
    /// `!quote get <name>`: upload the quote's clip file as an attachment.
    Get {
        /// The quote's `(guild_id, name)` key.
        name: String,
    },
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

/// The longest saved-playlist name `!playlist save` accepts.
pub const MAX_PLAYLIST_NAME_CHARS: usize = 50;

/// Typed arguments for the `!playlist` command (alias `!pl`).
///
/// The handler owns the subcommand behaviour; this enum only carries the
/// parsed shape, so a malformed invocation can be answered with a usage reply
/// instead of reaching the database. Every name-carrying arm keeps the trimmed
/// remainder of the input (empty when no name was given): a playlist name may
/// contain spaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaylistArgs {
    /// `!playlist save <playlist-url> <name>`: save `name` as a linked
    /// playlist that resolves `url` when played.
    Save { url: String, name: String },
    /// `!playlist save` with arguments that do not name both a URL and a
    /// name (e.g. `!playlist save lo-fi`): the handler answers with the
    /// usage.
    InvalidSave { args: String },
    /// `!playlist play <name>`: enqueue every track of `name` that URL holds.
    Play { name: String },
    /// `!playlist delete <name>`: delete `name`.
    Delete { name: String },
    /// `!playlist list` (also `!playlist` with no subcommand): list the
    /// caller's playlists.
    List,
    /// An unknown subcommand (e.g. `!playlist frobnicate`); empty when none was
    /// given.
    Unknown { subcommand: String },
}

/// Splits the argument of `!playlist save <playlist-url> <name>` into its
/// URL and name.
///
/// The URL is the **first** whitespace-separated token (an
/// `http://`/`https://` URL or a `spotify:{kind}:{id}` URI); the name is the
/// trimmed remainder, so a playlist name may itself contain spaces. Returns
/// `None` when no leading link is present. Whether the link is a *playlist*
/// link is checked by the command handler, which can explain the refusal.
#[must_use]
pub fn split_save_args(rest: &str) -> Option<(String, String)> {
    let rest = rest.trim();
    let (url, name) = rest.split_once(char::is_whitespace)?;
    let name = name.trim();
    if name.is_empty() || !crate::voice::youtube::is_link(url) {
        return None;
    }
    Some((url.to_string(), name.to_string()))
}

/// The usage hint for `!playlist`, prefix-aware.
#[must_use]
pub fn playlist_usage(prefix: &str) -> String {
    format!(
        "`{prefix}playlist save <playlist-url> <name>` | `{prefix}playlist play <name>` | \
         `{prefix}playlist list` | `{prefix}playlist delete <name>`"
    )
}

/// Typed arguments for the `!volume` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeArgs {
    /// `!volume` with no argument: show the current volume.
    Show,
    /// `!volume <n>`: set the volume to `percent` in percent, already clamped
    /// to `0..=MAX_VOLUME_PERCENT`; `clamped` says the input was above the
    /// maximum (for the reply).
    Set { percent: u8, clamped: bool },
    /// `!volume <token>` where the token is not a whole number (e.g. `-5`).
    NotANumber { token: String },
}

/// The loudest per-guild volume `!volume` accepts (mirrors the decoder's
/// `MAX_VOLUME_PERCENT`).
pub const MAX_VOLUME_PERCENT: u16 = 200;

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

/// A help category: `!help` groups commands under their category instead of
/// listing them flat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Category {
    /// Music and voice playback.
    Music,
    /// Saved content (wisdom and quotes).
    Saved,
    /// Moderation tools.
    Moderation,
    /// Everything else.
    Misc,
}

impl Category {
    /// Every category, in the order `!help` lists them.
    pub const ALL: &[Category] = &[
        Category::Music,
        Category::Saved,
        Category::Moderation,
        Category::Misc,
    ];

    /// The heading shown in `!help`.
    #[must_use]
    pub fn title(self) -> &'static str {
        match self {
            Category::Music => "Music",
            Category::Saved => "Saved content",
            Category::Moderation => "Moderation",
            Category::Misc => "Misc",
        }
    }
}

/// The placeholder standing in for the configured command prefix in registry
/// text (`usage` and `details`). It is substituted by [`CommandInfo::usage_with`]
/// and [`CommandInfo::details_with`] so help never hardcodes `!`.
pub const PREFIX_PLACEHOLDER: &str = "{prefix}";

/// A command registry entry for help text generation.
#[derive(Debug, Clone, Copy)]
pub struct CommandInfo {
    /// The canonical command name (without prefix). Aliases are never listed
    /// as their own registry rows.
    pub name: &'static str,
    /// Alternative names that parse to this command (without prefix).
    pub aliases: &'static [&'static str],
    /// The group `!help` lists this command under.
    pub category: Category,
    /// A one-line description.
    pub description: &'static str,
    /// Usage syntax. `{prefix}` stands for the configured command prefix — see
    /// [`CommandInfo::usage_with`].
    pub usage: &'static str,
    /// Longer explanation shown by `!help <name>`. `{prefix}` is substituted as
    /// in `usage`.
    pub details: &'static str,
}

impl CommandInfo {
    /// The usage syntax with `{prefix}` replaced by the configured prefix.
    #[must_use]
    pub fn usage_with(&self, prefix: &str) -> String {
        with_prefix(self.usage, prefix)
    }

    /// The details text with `{prefix}` replaced by the configured prefix.
    #[must_use]
    pub fn details_with(&self, prefix: &str) -> String {
        with_prefix(self.details, prefix)
    }

    /// Whether the command takes arguments: i.e. whether its usage is more
    /// than the bare `{prefix}{name}` invocation.
    #[must_use]
    pub fn takes_arguments(&self, prefix: &str) -> bool {
        self.usage_with(prefix) != format!("{prefix}{}", self.name)
    }
}

/// Replaces the `{prefix}` placeholder in registry text with the configured
/// command prefix.
fn with_prefix(text: &str, prefix: &str) -> String {
    text.replace(PREFIX_PLACEHOLDER, prefix)
}

/// Resolves a command token (a canonical name or an alias, case-insensitive)
/// to the registry entry it names.
#[must_use]
pub fn resolve_command(name: &str) -> Option<&'static CommandInfo> {
    COMMANDS.iter().find(|cmd| {
        cmd.name.eq_ignore_ascii_case(name)
            || cmd
                .aliases
                .iter()
                .any(|alias| alias.eq_ignore_ascii_case(name))
    })
}

/// The command registry, used to generate help text. Commands are grouped in
/// the order their categories appear in [`Category::ALL`].
pub const COMMANDS: &[CommandInfo] = &[
    CommandInfo {
        name: "play",
        aliases: &["p"],
        category: Category::Music,
        description: "Play a song or playlist from the music server.",
        usage: "{prefix}play <query or URL>",
        details: "Searches YouTube for the query and plays the top YouTube result, or plays \
                  a YouTube URL directly. Other media sources can be resolved but are not yet \
                  supported by the stream adapter. You must be in a voice channel: the bot \
                  joins your channel if it is not connected, moves there if it is connected \
                  elsewhere, and plays as-is if it is already there. Additional \
                  `{prefix}play` calls queue behind the current track.\n\
                  A now-playing message is posted in this channel and edited in place; react \
                  to it with ⏮ previous, ⏯ pause/resume, ⏭ skip, 🔁 restart, 🔀 shuffle, or ⏹ stop \
                  (you must be in the bot's voice channel for the controls to work).\n\
                  Example: `{prefix}play never gonna give you up`",
    },
    CommandInfo {
        name: "skip",
        aliases: &["s", "next"],
        category: Category::Music,
        description: "Skip the current track.",
        usage: "{prefix}skip",
        details: "Ends the current track and plays the next one in the queue. When the queue \
                  is empty, the bot stays connected and publishes silence. You must be in \
                  the bot's voice channel to use this command.",
    },
    CommandInfo {
        name: "stop",
        aliases: &[],
        category: Category::Music,
        description: "Stop playback and clear the queue.",
        usage: "{prefix}stop",
        details: "Stops the current track and removes every queued track. The bot stays in \
                  the voice channel and publishes silence until `{prefix}leave` or a new \
                  `{prefix}play`. You must be in the bot's voice channel to use this command.",
    },
    CommandInfo {
        name: "queue",
        aliases: &["q", "np"],
        category: Category::Music,
        description: "Show the current track and the queue.",
        usage: "{prefix}queue",
        details: "Lists what is playing right now and the tracks queued behind it. You must be \
                  in the bot's voice channel to use this command.",
    },
    CommandInfo {
        name: "pause",
        aliases: &[],
        category: Category::Music,
        description: "Pause the current track.",
        usage: "{prefix}pause",
        details: "Pauses the current track and remembers how far into it playback had got. \
                  The queue does not advance while paused; `{prefix}resume` continues from \
                  the same position. Pausing is cleared by `{prefix}skip`, `{prefix}stop`, \
                  `{prefix}restart`, `{prefix}prev`, or a channel move. You must be in the \
                  bot's voice channel to use this command.",
    },
    CommandInfo {
        name: "resume",
        aliases: &[],
        category: Category::Music,
        description: "Resume the paused track.",
        usage: "{prefix}resume",
        details: "Continues a paused track from the position remembered by `{prefix}pause`. \
                  You must be in the bot's voice channel to use this command.",
    },
    CommandInfo {
        name: "restart",
        aliases: &["replay"],
        category: Category::Music,
        description: "Restart the current track from the beginning.",
        usage: "{prefix}restart",
        details: "Replays the current track from 0:00, including a paused one. You must be in \
                  the bot's voice channel to use this command.",
    },
    CommandInfo {
        name: "prev",
        aliases: &["previous", "back"],
        category: Category::Music,
        description: "Replay the previous track.",
        usage: "{prefix}prev",
        details: "Replays the most recently finished (or skipped) track from 0:00. Anything \
                  currently playing or loading is kept and queued behind it. The last 10 \
                  tracks are remembered; `{prefix}prev` walks back through them. You must be \
                  in the bot's voice channel to use this command.",
    },
    CommandInfo {
        name: "player",
        aliases: &["controls", "c"],
        category: Category::Music,
        description: "Post a fresh player controls message.",
        usage: "{prefix}player",
        details: "Posts a new now-playing message with the reaction controls in this channel and \
                  deletes the previous one, so the controls are back within reach after the card \
                  scrolled away. Nothing is interrupted: the track keeps playing. With nothing \
                  playing there is no card to show and the command says so. You must be in the \
                  bot's voice channel to use this command.",
    },
    CommandInfo {
        name: "volume",
        aliases: &["vol"],
        category: Category::Music,
        description: "Show or change the playback volume.",
        usage: "{prefix}volume [0-200]",
        details: "With no argument shows this server's playback volume (default 100%). \
                  `{prefix}volume 150` sets it; values above 200 are clamped to 200. A \
                  change is applied to the current track immediately when it is playing, \
                  and always applies to the tracks after it. The volume is per server and \
                  resets when the bot restarts. You must be in the bot's voice channel to \
                  use this command.",
    },
    CommandInfo {
        name: "playlist",
        aliases: &["pl"],
        category: Category::Music,
        description: "Save and play named playlist links.",
        usage: "{prefix}playlist save <playlist-url> <name> | play|delete <name> | list",
        details: "`{prefix}playlist save <playlist-url> <name>` — saves a YouTube or Spotify \
                  playlist URL as your own playlist called `name`. Only the URL is stored: \
                  playing it resolves the URL then, exactly like `{prefix}play <url>`, so edits \
                  you make to the playlist on YouTube or Spotify are picked up on the next \
                  play. Nothing is downloaded when you save: each track is downloaded and \
                  cached the first time it is played.\n\
                  Saving over an existing name replaces it.\n\
                  `{prefix}playlist play <name>` — queues every track that the saved playlist \
                  currently holds and starts playback when nothing is playing.\n\
                  `{prefix}playlist list` — lists your playlists in this server.\n\
                  `{prefix}playlist delete <name>` — deletes one of your playlists.\n\
                  Playlists are per user: only you can list, play, or delete yours. You can \
                  keep up to 20 playlists per server.\n\
                  Example: `{prefix}playlist save https://www.youtube.com/playlist?list=PL123 \
                  lo-fi`",
    },
    CommandInfo {
        name: "join",
        aliases: &["j"],
        category: Category::Music,
        description: "Join one of the server's voice channels.",
        usage: "{prefix}join [#voice-channel] or {prefix}join <voice-channel-id>",
        details: "Joins the voice channel given as a channel mention (`{prefix}join <#123>`) or a \n\
                  channel ID (`{prefix}join 123456789012345678`). Channel names are not \n\
                  supported yet. With no argument the bot joins the voice channel you are in \n\
                  right now (so join one first, then run `{prefix}join` again). With a target \n\
                  you must be in that channel yourself. The bot joins and stays connected \n\
                  until `{prefix}leave`.\n\
                  Example: `{prefix}join <#1427764813854588940>`",
    },
    CommandInfo {
        name: "leave",
        aliases: &["dc", "disconnect"],
        category: Category::Music,
        description: "Leave the current voice channel.",
        usage: "{prefix}leave",
        details: "Disconnects the bot from the voice channel it is currently in. You must be \
                  in the bot's voice channel to use this command.",
    },
    CommandInfo {
        name: "wisdom",
        aliases: &["w"],
        category: Category::Saved,
        description: "Show a random wisdom, or search for one.",
        usage: "{prefix}wisdom [query]",
        details: "Without a query, shows a random wisdom from this server.\n\
                  With a query, shows the first wisdom whose phrase partially matches.\n\
                  Example: `{prefix}wisdom be excellent`",
    },
    CommandInfo {
        name: "wisdoms",
        aliases: &[],
        category: Category::Saved,
        description: "List the wisdom saved in this server.",
        usage: "{prefix}wisdoms [page]",
        details: "Lists this server's saved wisdom phrases, oldest first, one page at a \
                  time. Use `{prefix}wisdoms <page>` to see another page.\n\
                  Example: `{prefix}wisdoms 2`",
    },
    CommandInfo {
        name: "add",
        aliases: &[],
        category: Category::Saved,
        description: "Add a piece of wisdom or a quote.",
        usage: "{prefix}add wisdom <phrase> | {prefix}add quote <name>",
        details: "`{prefix}add wisdom <phrase>` — saves a quote of your wisdom for this \
                  server.\n\
                  `{prefix}add quote <name>` — saves a sound clip: attach an audio file to \
                  the command message (or reply to a message that has one). It is downloaded \
                  into the bot's quotes directory, and `{prefix}quote <name>` plays it from \
                  there.",
    },
    CommandInfo {
        name: "remove",
        aliases: &[],
        category: Category::Saved,
        description: "Remove one of your wisdoms or a quote.",
        usage: "{prefix}remove wisdom [phrase|#] | {prefix}remove quote [name|#]",
        details: "Removes an entry by exact name: `{prefix}remove wisdom <phrase>` or \
                  `{prefix}remove quote <name>`. Only the entry's owner (or an \
                  administrator) may remove it.\n\
                  With no name (`{prefix}remove wisdom` / `{prefix}remove quote`) the bot DMs \
                  you a numbered list of your own entries for this server; remove one with \
                  its number: `{prefix}remove wisdom 3` or `{prefix}remove quote 3`. Numbers \
                  map to the current ordered list, so list again if entries changed.\n\
                  The numbered remove also works in a DM with the bot: it uses the server of \
                  the most recent listing DM it sent you (run `{prefix}remove` in that server \
                  to set it).",
    },
    CommandInfo {
        name: "quotes",
        aliases: &[],
        category: Category::Saved,
        description: "List the quotes saved in this server.",
        usage: "{prefix}quotes [page]",
        details: "Lists this server's saved quote names, oldest first, one page at a time. \
                  Use `{prefix}quote <name>` to show one and `{prefix}quotes <page>` to see \
                  another page.\n\
                  Example: `{prefix}quotes 2`",
    },
    CommandInfo {
        name: "quote",
        aliases: &[],
        category: Category::Saved,
        description: "Play a quote clip, or get the clip as a file.",
        usage: "{prefix}quote [name] | {prefix}quote get <name>",
        details: "`{prefix}quote` — plays a random quote clip in your voice channel, pausing \
                  whatever is playing and resuming it afterwards.\n\
                  `{prefix}quote <name>` — plays that quote's clip instead.\n\
                  `{prefix}quote get <name>` — uploads the clip file as an attachment instead \
                  of playing it (no playback, no voice channel needed).\n\
                  Playing a quote requires you to be in a voice channel, the same as \
                  `{prefix}play`: the bot joins your channel if it is not connected. Quote \
                  names are matched exactly (case-sensitively) and may contain spaces.\n\
                  Example: `{prefix}quote pie`",
    },
    CommandInfo {
        name: "clear",
        aliases: &[],
        category: Category::Moderation,
        description: "Delete the last few messages in this channel.",
        usage: "{prefix}clear [n|all]",
        details: "Deletes the last `n` messages in the current channel (most recent \
                  first). With no argument it deletes the last 10; `{prefix}clear all` \
                  deletes 100; otherwise `n` is between 1 and 100. Requires the \
                  administrator permission. The `{prefix}clear` command message \
                  itself is kept so the summary can reply to it, and messages that cannot \
                  be deleted (e.g. system messages) are skipped.\n\
                  Example: `{prefix}clear 20`",
    },
    CommandInfo {
        name: "ping",
        aliases: &[],
        category: Category::Misc,
        description: "Check bot responsiveness.",
        usage: "{prefix}ping",
        details: "Checks that the bot is running and responding. Works in DMs too.",
    },
    CommandInfo {
        name: "image",
        aliases: &["i", "img"],
        category: Category::Misc,
        description: "Search for an image.",
        usage: "{prefix}image <query>",
        details: "Searches Google Images for the query and posts the best result.\n\
                  When more than one image is found, react with ⬅ or ➡ on the \
                  result to flip to the previous or next image (it wraps around \
                  at the ends).\n\
                  Example: `{prefix}image cute cat`",
    },
    CommandInfo {
        name: "help",
        aliases: &["h"],
        category: Category::Misc,
        description: "Show this help message.",
        usage: "{prefix}help [command]",
        details: "With no argument, lists all commands grouped by category. With a command \
                  name (or alias), shows that command's usage details (e.g. \
                  `{prefix}help remove`). Works in DMs too.",
    },
];

/// Parses a command from the input string (prefix already stripped).
#[must_use]
pub fn parse(input: &str) -> Command {
    let mut args = Args::new(input);

    let Some(name) = args.next_lower() else {
        return Command::Unknown(String::new());
    };

    // Aliases resolve to their canonical name via the registry, so an alias
    // can never drift from the command it names (or go missing from help).
    let canonical = resolve_command(&name).map_or(name.as_str(), |cmd| cmd.name);

    match canonical {
        "ping" => Command::Ping,
        "image" => Command::Image(ImageArgs {
            query: args.rest().to_string(),
        }),
        "wisdom" => Command::Wisdom(WisdomArgs {
            query: args.rest().to_string(),
        }),
        "add" => Command::Add(parse_add_args(args)),
        "remove" => Command::Remove(parse_remove_args(args)),
        "wisdoms" => Command::Wisdoms(parse_page_args(args)),
        "quotes" => Command::Quotes(parse_page_args(args)),
        "quote" => Command::Quote(parse_quote_args(args)),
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
        "pause" => Command::Pause,
        "resume" => Command::Resume,
        "restart" => Command::Restart,
        "prev" => Command::Prev,
        "player" => Command::Player,
        "volume" => Command::Volume(parse_volume_args(args)),
        "playlist" => Command::Playlist(parse_playlist_args(args)),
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
            // The name is the trimmed remainder, so a quote may be called
            // `my sound`. The clip always comes from an attachment (on this
            // message or the one it replies to), which the handler resolves
            // before deciding the command is incomplete.
            let rest = args.rest().to_string();
            if rest.is_empty() {
                return AddArgs::Incomplete { kind: Kind::Quote };
            }
            // A trailing `http(s)` URL token is still split off into `url`
            // for compatibility (it is never fetched). A URL-looking token
            // that is not a usable URL (e.g. one carrying credentials) is
            // dropped with the rest of the trailing token rather than kept
            // as part of the name, so a secret never becomes a quote name.
            if let Some((head, tail)) = rest.rsplit_once(char::is_whitespace) {
                let head = head.trim();
                if !head.is_empty() {
                    if let Some(url) = Args::new(tail).next_url() {
                        return AddArgs::Quote {
                            name: head.to_string(),
                            url,
                        };
                    }
                    if tail.contains("://") {
                        return AddArgs::QuoteNeedsUrl {
                            name: head.to_string(),
                        };
                    }
                }
            }
            AddArgs::QuoteNeedsUrl { name: rest }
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
            // The name is the trimmed remainder, so a quote may be called
            // `my sound`. The numbered-remove rule applies only when the
            // WHOLE remainder is a number: `!remove quote 3` is an index,
            // `my sound 3` is a name.
            let name = args.rest().to_string();
            if name.is_empty() {
                RemoveArgs::List { kind: Kind::Quote }
            } else if let Some(number) = parse_number(&name) {
                RemoveArgs::QuoteByNumber { number }
            } else {
                RemoveArgs::Quote { name }
            }
        }
        _ => RemoveArgs::Unknown { kind },
    }
}

/// Parses the optional `<percent>` argument of `!volume`.
///
/// With no argument the command shows the current volume. A purely-digit
/// token sets the volume, clamped to `0..=MAX_VOLUME_PERCENT` (with `clamped`
/// set when the input was above the maximum); anything else is reported back
/// as not a number.
fn parse_volume_args(mut args: Args<'_>) -> VolumeArgs {
    let Some(token) = args.next() else {
        return VolumeArgs::Show;
    };
    if !token.bytes().all(|b| b.is_ascii_digit()) {
        return VolumeArgs::NotANumber {
            token: token.to_string(),
        };
    }
    // A numeric token too large for `u16` is still a number: clamp it to the
    // maximum (any value above the cap means the same thing).
    let requested: u32 = token.parse().unwrap_or(u32::MAX);
    let clamped = requested > u32::from(MAX_VOLUME_PERCENT);
    let percent = requested.min(u32::from(MAX_VOLUME_PERCENT));
    VolumeArgs::Set {
        percent: u8::try_from(percent).expect("volume is capped at MAX_VOLUME_PERCENT (200)"),
        clamped,
    }
}

/// Parses the `!playlist` subcommand and its `<name>` argument.
///
/// The name is the trimmed remainder of the input, so a playlist may be
/// called `lo-fi beats`. A missing subcommand means `list` (the friendliest
/// default: it only ever reads). A name-carrying subcommand with no name
/// keeps an empty name so the handler can answer with a prefix-aware usage
/// reply.
fn parse_playlist_args(mut args: Args<'_>) -> PlaylistArgs {
    let Some(subcommand) = args.next_lower() else {
        return PlaylistArgs::List;
    };
    let rest = args.rest().trim().to_string();
    match subcommand.as_str() {
        "save" => match split_save_args(&rest) {
            Some((url, name)) => PlaylistArgs::Save { url, name },
            None => PlaylistArgs::InvalidSave { args: rest },
        },
        "play" => PlaylistArgs::Play { name: rest },
        "delete" => PlaylistArgs::Delete { name: rest },
        "list" => PlaylistArgs::List,
        _ => PlaylistArgs::Unknown { subcommand },
    }
}

/// Parses the optional `<page>` argument of `!wisdoms` / `!quotes`.
fn parse_page_args(mut args: Args<'_>) -> PageArgs {
    let Some(token) = args.next() else {
        return PageArgs::Page { page: 1 };
    };
    match parse_number(token) {
        // `parse_number` accepts 1..=999; that is ample for a page index and
        // rejects `0`, `#2`, `1000` and any non-numeric token.
        Some(page) => PageArgs::Page { page },
        None => PageArgs::Invalid {
            token: token.to_string(),
        },
    }
}

/// Parses the optional `<name>` argument of `!quote` / `!quote get`.
///
/// The name is the trimmed remainder of the input, so a quote may be called
/// `pie face`. `get` is a subcommand only when a non-empty remainder follows
/// it: a quote literally named `get` is still playable as `!quote get`.
fn parse_quote_args(mut args: Args<'_>) -> QuoteArgs {
    // The whole argument is trimmed; the first token is split off without
    // re-joining, so the name keeps the input's internal spacing verbatim.
    let rest = args.rest();
    if rest.is_empty() {
        // `!quote` with no argument: a random clip.
        return QuoteArgs::Random;
    }
    let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
    let first = &rest[..end];
    let tail = rest[end..].trim();
    if !tail.is_empty() && first.eq_ignore_ascii_case("get") {
        return QuoteArgs::Get {
            name: tail.to_string(),
        };
    }
    QuoteArgs::Play {
        name: rest.to_string(),
    }
}

fn parse_clear_args(mut args: Args<'_>) -> ClearArgs {
    let Some(token) = args.next() else {
        // No count: delete the default number of messages rather than failing
        // with a usage error.
        return ClearArgs::Count {
            count: DEFAULT_CLEAR_COUNT,
        };
    };
    // `all` is the explicit "as many as allowed" form.
    if token.eq_ignore_ascii_case("all") {
        return ClearArgs::Count {
            count: MAX_CLEAR_COUNT,
        };
    }
    // Only a purely-digit token is a count: anything else (`-3`, `5x`) is
    // reported back to the caller as not a number.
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
        // It stays part of the name: the name is the whole remainder.
        assert_eq!(
            parse("add quote pie not-a-url"),
            Command::Add(AddArgs::QuoteNeedsUrl {
                name: "pie not-a-url".to_string()
            })
        );
        // A quote name may contain spaces.
        assert_eq!(
            parse("add quote my sound"),
            Command::Add(AddArgs::QuoteNeedsUrl {
                name: "my sound".to_string()
            })
        );
        // No name at all: incomplete, so the handler answers with the usage.
        assert_eq!(
            parse("add quote"),
            Command::Add(AddArgs::Incomplete { kind: Kind::Quote })
        );
    }

    #[test]
    fn add_quote_splits_a_trailing_url_off_a_name_with_spaces() {
        // A trailing URL token is still split off the remainder for
        // compatibility (and is never fetched); the name keeps its spaces.
        assert_eq!(
            parse("add quote my sound https://example.com/pie.mp3"),
            Command::Add(AddArgs::Quote {
                name: "my sound".to_string(),
                url: reqwest::Url::parse("https://example.com/pie.mp3").unwrap(),
            })
        );
    }

    #[test]
    fn a_credentialed_quote_url_is_not_a_url() {
        // `Args::next_url` rejects credentials, so the token falls through to
        // "needs URL" (checked for an attachment, then the usage reply) — the
        // secret never reaches the stored quote.
        assert_eq!(
            parse("add quote pie https://user:hunter2@example.com/pie.mp3"),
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
        // A quote name may contain spaces: the name is the whole remainder.
        assert_eq!(
            parse("remove quote my sound"),
            Command::Remove(RemoveArgs::Quote {
                name: "my sound".to_string()
            })
        );
        // The numeric rule needs the WHOLE remainder to be a number.
        assert_eq!(
            parse("remove quote my sound 3"),
            Command::Remove(RemoveArgs::Quote {
                name: "my sound 3".to_string()
            })
        );
        assert_eq!(
            parse("remove quote 3 4"),
            Command::Remove(RemoveArgs::Quote {
                name: "3 4".to_string()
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
        // No count: the handler deletes the default number of messages.
        assert_eq!(
            parse("clear"),
            Command::Clear(ClearArgs::Count { count: 10 })
        );
        // `all` is the explicit maximum, case-insensitively.
        assert_eq!(
            parse("clear all"),
            Command::Clear(ClearArgs::Count { count: 100 })
        );
        assert_eq!(
            parse("clear ALL"),
            Command::Clear(ClearArgs::Count { count: 100 })
        );
        // Non-numeric arguments are rejected with a clear user-facing message.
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
    fn parses_playback_controls() {
        assert_eq!(parse("pause"), Command::Pause);
        assert_eq!(parse("resume"), Command::Resume);
        assert_eq!(parse("restart"), Command::Restart);
        assert_eq!(parse("prev"), Command::Prev);
        assert_eq!(parse("player"), Command::Player);
        // Trailing junk is ignored (no arguments).
        assert_eq!(parse("pause now"), Command::Pause);
        assert_eq!(parse("prev 2"), Command::Prev);
    }

    #[test]
    fn parses_volume() {
        // No argument: show the current volume.
        assert_eq!(parse("volume"), Command::Volume(VolumeArgs::Show));
        // In-range values set the volume, with the clamp flag clear.
        assert_eq!(
            parse("volume 150"),
            Command::Volume(VolumeArgs::Set {
                percent: 150,
                clamped: false
            })
        );
        assert_eq!(
            parse("volume 0"),
            Command::Volume(VolumeArgs::Set {
                percent: 0,
                clamped: false
            })
        );
        assert_eq!(
            parse("volume 200"),
            Command::Volume(VolumeArgs::Set {
                percent: 200,
                clamped: false
            })
        );
        // Above the maximum: clamped to 200 and flagged for the reply.
        assert_eq!(
            parse("volume 201"),
            Command::Volume(VolumeArgs::Set {
                percent: 200,
                clamped: true
            })
        );
        assert_eq!(
            parse("volume 99999999999999999999999999"),
            Command::Volume(VolumeArgs::Set {
                percent: 200,
                clamped: true
            })
        );
        // Negative and non-numeric tokens are not numbers.
        assert_eq!(
            parse("volume -5"),
            Command::Volume(VolumeArgs::NotANumber {
                token: "-5".to_string()
            })
        );
        assert_eq!(
            parse("volume loud"),
            Command::Volume(VolumeArgs::NotANumber {
                token: "loud".to_string()
            })
        );
        // Only the first token is the volume.
        assert_eq!(
            parse("volume 50 extra"),
            Command::Volume(VolumeArgs::Set {
                percent: 50,
                clamped: false
            })
        );
    }

    #[test]
    fn parses_aliases() {
        // Single-letter and short aliases map to their canonical commands.
        assert_eq!(
            parse("p never gonna give you up"),
            Command::Play(PlayArgs {
                query: "never gonna give you up".to_string()
            })
        );
        assert_eq!(parse("s"), Command::Skip);
        assert_eq!(parse("next"), Command::Skip);
        assert_eq!(parse("q"), Command::Queue);
        assert_eq!(parse("np"), Command::Queue);
        assert_eq!(parse("dc"), Command::Leave);
        assert_eq!(parse("disconnect"), Command::Leave);
        assert_eq!(parse("h"), Command::Help(None));
        assert_eq!(parse("h remove"), Command::Help(Some("remove".to_string())));
        assert_eq!(
            parse("w be excellent"),
            Command::Wisdom(WisdomArgs {
                query: "be excellent".to_string()
            })
        );
        assert_eq!(
            parse("i cute cat"),
            Command::Image(ImageArgs {
                query: "cute cat".to_string()
            })
        );
        // `c` is `!player`'s alias now: `!clear` takes its canonical name only.
        assert_eq!(parse("c"), Command::Player);
        assert_eq!(
            parse("clear 5"),
            Command::Clear(ClearArgs::Count { count: 5 })
        );
        // Aliases take arguments exactly like their canonical command.
        assert_eq!(
            parse("j <#123456789012345678>"),
            Command::Join(JoinArgs {
                target: Some("<#123456789012345678>".to_string())
            })
        );
        // Case-insensitivity covers aliases too.
        assert_eq!(parse("NEXT"), Command::Skip);
        assert_eq!(parse("Dc"), Command::Leave);
        assert_eq!(parse("NP"), Command::Queue);
        // New playback-control aliases.
        assert_eq!(
            parse("vol 150"),
            Command::Volume(VolumeArgs::Set {
                percent: 150,
                clamped: false
            })
        );
        assert_eq!(parse("vol"), Command::Volume(VolumeArgs::Show));
        assert_eq!(parse("replay"), Command::Restart);
        assert_eq!(parse("previous"), Command::Prev);
        assert_eq!(parse("back"), Command::Prev);
        assert_eq!(parse("controls"), Command::Player);
        assert_eq!(parse("c"), Command::Player);
        // `card` is gone from `!player`: it is no longer a command.
        assert_eq!(parse("card"), Command::Unknown("card".to_string()));
        // `img` is an alias for `image`, alongside `i`.
        assert_eq!(
            parse("img cute cat"),
            Command::Image(ImageArgs {
                query: "cute cat".to_string()
            })
        );
    }

    #[test]
    fn parses_playlist_subcommands() {
        assert_eq!(
            parse("playlist play lo-fi"),
            Command::Playlist(PlaylistArgs::Play {
                name: "lo-fi".to_string()
            })
        );
        assert_eq!(
            parse("playlist delete lo-fi"),
            Command::Playlist(PlaylistArgs::Delete {
                name: "lo-fi".to_string()
            })
        );
        // `list` and a bare `!playlist` both list.
        assert_eq!(
            parse("playlist list"),
            Command::Playlist(PlaylistArgs::List)
        );
        assert_eq!(parse("playlist"), Command::Playlist(PlaylistArgs::List));
        // `save` takes the playlist URL first and the name (which may contain
        // spaces) as the rest; anything else is an invalid save for the
        // handler's usage reply.
        assert_eq!(
            parse("playlist save https://example.com/list?x=1 lo-fi beats"),
            Command::Playlist(PlaylistArgs::Save {
                url: "https://example.com/list?x=1".to_string(),
                name: "lo-fi beats".to_string(),
            })
        );
        assert_eq!(
            parse("playlist save lo-fi"),
            Command::Playlist(PlaylistArgs::InvalidSave {
                args: "lo-fi".to_string(),
            })
        );
        assert_eq!(
            parse("playlist save"),
            Command::Playlist(PlaylistArgs::InvalidSave {
                args: String::new(),
            })
        );
        assert_eq!(
            parse("playlist save https://x.test"),
            Command::Playlist(PlaylistArgs::InvalidSave {
                args: "https://x.test".to_string(),
            })
        );
        assert_eq!(split_save_args("lo-fi"), None);
        assert_eq!(split_save_args("  "), None);
        assert_eq!(
            split_save_args("https://x.test lo-fi"),
            Some(("https://x.test".to_string(), "lo-fi".to_string()))
        );
        assert_eq!(split_save_args("https://x.test"), None);
        assert_eq!(split_save_args("lo-fi https://x.test"), None);
        // A `spotify:playlist:<id>` URI is a save argument too.
        assert_eq!(
            split_save_args("spotify:playlist:37i9dQZF1DXcBWIGoYBM5M lo-fi"),
            Some((
                "spotify:playlist:37i9dQZF1DXcBWIGoYBM5M".to_string(),
                "lo-fi".to_string()
            ))
        );
        assert_eq!(
            parse("playlist delete"),
            Command::Playlist(PlaylistArgs::Delete {
                name: String::new()
            })
        );
        // An unknown subcommand is reported back verbatim (case-folded).
        assert_eq!(
            parse("playlist frobnicate x"),
            Command::Playlist(PlaylistArgs::Unknown {
                subcommand: "frobnicate".to_string()
            })
        );
        // The `pl` alias parses exactly like `playlist`.
        assert_eq!(
            parse("pl play lo-fi"),
            Command::Playlist(PlaylistArgs::Play {
                name: "lo-fi".to_string()
            })
        );
        assert_eq!(parse("pl"), Command::Playlist(PlaylistArgs::List));
        assert_eq!(
            parse("PL save https://x.test morning mix"),
            Command::Playlist(PlaylistArgs::Save {
                url: "https://x.test".to_string(),
                name: "morning mix".to_string()
            })
        );
        // `show` was removed: it is no longer a subcommand.
        assert_eq!(
            parse("playlist show lo-fi"),
            Command::Playlist(PlaylistArgs::Unknown {
                subcommand: "show".to_string()
            })
        );
    }

    #[test]
    fn parses_browse_commands() {
        assert_eq!(
            parse("wisdoms"),
            Command::Wisdoms(PageArgs::Page { page: 1 })
        );
        assert_eq!(
            parse("wisdoms 2"),
            Command::Wisdoms(PageArgs::Page { page: 2 })
        );
        assert_eq!(
            parse("wisdoms abc"),
            Command::Wisdoms(PageArgs::Invalid {
                token: "abc".to_string()
            })
        );
        // Zero and out-of-range numbers are not page numbers.
        assert_eq!(
            parse("wisdoms 0"),
            Command::Wisdoms(PageArgs::Invalid {
                token: "0".to_string()
            })
        );
        assert_eq!(
            parse("wisdoms 1000"),
            Command::Wisdoms(PageArgs::Invalid {
                token: "1000".to_string()
            })
        );
        assert_eq!(parse("quotes"), Command::Quotes(PageArgs::Page { page: 1 }));
        assert_eq!(
            parse("quotes 3"),
            Command::Quotes(PageArgs::Page { page: 3 })
        );
        assert_eq!(
            parse("quote pie"),
            Command::Quote(QuoteArgs::Play {
                name: "pie".to_string()
            })
        );
        // No name: a random clip.
        assert_eq!(parse("quote"), Command::Quote(QuoteArgs::Random));
        // `get` is a subcommand only when a second token follows it.
        assert_eq!(
            parse("quote get pie"),
            Command::Quote(QuoteArgs::Get {
                name: "pie".to_string()
            })
        );
        assert_eq!(
            parse("quote get"),
            Command::Quote(QuoteArgs::Play {
                name: "get".to_string()
            })
        );
        // `get` is matched case-insensitively as a subcommand.
        assert_eq!(
            parse("quote GET pie"),
            Command::Quote(QuoteArgs::Get {
                name: "pie".to_string()
            })
        );
        // A quote name may contain spaces: the name is the whole remainder.
        assert_eq!(
            parse("quote pie face"),
            Command::Quote(QuoteArgs::Play {
                name: "pie face".to_string()
            })
        );
        assert_eq!(
            parse("quote get pie face"),
            Command::Quote(QuoteArgs::Get {
                name: "pie face".to_string()
            })
        );
        // Trailing and internal whitespace is trimmed/preserved verbatim.
        assert_eq!(
            parse("quote   pie   face  "),
            Command::Quote(QuoteArgs::Play {
                name: "pie   face".to_string()
            })
        );
    }

    #[test]
    fn registry_has_all_commands() {
        let names: Vec<_> = COMMANDS.iter().map(|c| c.name).collect();
        assert!(names.contains(&"ping"));
        assert!(names.contains(&"image"));
        assert!(names.contains(&"wisdom"));
        assert!(names.contains(&"wisdoms"));
        assert!(names.contains(&"add"));
        assert!(names.contains(&"remove"));
        assert!(names.contains(&"quotes"));
        assert!(names.contains(&"quote"));
        assert!(names.contains(&"clear"));
        assert!(names.contains(&"join"));
        assert!(names.contains(&"leave"));
        assert!(names.contains(&"play"));
        assert!(names.contains(&"skip"));
        assert!(names.contains(&"stop"));
        assert!(names.contains(&"queue"));
        assert!(names.contains(&"pause"));
        assert!(names.contains(&"resume"));
        assert!(names.contains(&"restart"));
        assert!(names.contains(&"prev"));
        assert!(names.contains(&"player"));
        assert!(names.contains(&"volume"));
        assert!(names.contains(&"playlist"));
        assert!(names.contains(&"help"));
    }

    #[test]
    fn registry_lists_each_aliased_command_once() {
        // Aliases are notes on the canonical row, never separate list rows.
        let aliases = [
            "p",
            "s",
            "next",
            "q",
            "np",
            "j",
            "dc",
            "disconnect",
            "h",
            "w",
            "i",
            "img",
            "vol",
            "replay",
            "previous",
            "back",
            "controls",
            "c",
            "pl",
        ];
        for alias in aliases {
            assert!(
                !COMMANDS.iter().any(|cmd| cmd.name == alias),
                "alias {alias} must not be its own registry row"
            );
            assert!(
                resolve_command(alias).is_some(),
                "alias {alias} must resolve to a command"
            );
        }
        // Every canonical name also resolves to itself.
        for cmd in COMMANDS {
            assert_eq!(resolve_command(cmd.name).map(|c| c.name), Some(cmd.name));
        }
        // Aliases are unique across the registry and never shadow a canonical
        // name.
        let mut all: Vec<&str> = COMMANDS
            .iter()
            .flat_map(|cmd| cmd.aliases)
            .copied()
            .collect();
        let total = all.len();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), total, "duplicate alias in registry");
        for alias in &all {
            assert!(
                !COMMANDS.iter().any(|cmd| cmd.name == *alias),
                "alias {alias} shadows a canonical command name"
            );
        }
    }

    #[test]
    fn registry_usage_is_prefix_relative() {
        // Registry text never hardcodes the default prefix: `{prefix}` is
        // substituted with whatever prefix the bot is configured with.
        for cmd in COMMANDS {
            assert!(
                !cmd.usage.contains("!") && !cmd.details.contains("`!"),
                "{} hardcodes `!` in its help text",
                cmd.name
            );
            assert!(
                cmd.usage_with("?").starts_with('?'),
                "usage for {} ignores the configured prefix",
                cmd.name
            );
        }
    }
}
