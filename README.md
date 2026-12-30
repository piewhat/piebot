# PieBot (Fluxer port)

A text bot for [Fluxer](https://fluxer.com), written in Rust on top of
`fluxer-neptunium`. It stores wisdom and quotes in PostgreSQL, searches
images via Google Custom Search, and runs a starboard that re-posts
star-reaction-worthy messages into a starboard channel.

Commands are prefix-based (default `!`) rather than slash commands.

## Prerequisites

- Rust (stable toolchain)
- FFmpeg (required at runtime for music playback; included in the supplied Docker image)
- PostgreSQL
- A Fluxer bot token (from the Fluxer developer portal)
- A Google Custom Search API key and CX id (only for `!image`)

## Environment variables

Set these in a `.env` file in the repository root:

| Variable | Meaning |
| --- | --- |
| `PREFIX` | Command prefix, e.g. `!` for `!ping` |
| `FLUXER_TOKEN` | Bot token, used raw (no `Bot ` prefix) |
| `FLUXER_INSTANCE_ROOT` | Instance root for API discovery, e.g. `https://fluxer.com` |
| `DATABASE_URL` | PostgreSQL connection string, e.g. `postgres://USER:PASSWORD@HOST/DB` |
| `GOOGLE_API_KEY` | Google Cloud API key for Custom Search |
| `GOOGLE_SEARCH_CX` | Programmable Search Engine id |
| `LAVALINK_URL` | Lavalink v4 base URL, e.g. `http://localhost:2333`. When unset, music commands are disabled. |
| `LAVALINK_PASSWORD` | Lavalink server password (plain Authorization header) |
| `LIVEKIT_URL` | Optional override: connect to your own LiveKit server (`wss://…`) instead of the endpoint from the Fluxer voice grant. See [Voice](#voice) |
| `LIVEKIT_API_KEY` | API key for minting join tokens on your LiveKit server; must be set together with `LIVEKIT_API_SECRET` |
| `LIVEKIT_API_SECRET` | API secret for minting join tokens on your LiveKit server |

## Commands

- `!ping` — check bot responsiveness.
- `!image <query>` — search Google Images.
- `!wisdom [query]` — retrieve a stored piece of wisdom.
- `!add wisdom <phrase>` — store a wisdom phrase.
- `!add quote <name> <url>` — store a quote linked to a URL.
- `!remove wisdom <phrase>` — remove wisdom (author or admin only).
- `!remove quote <name>` — remove a quote (author or admin only).
- `!help` — list available commands.

Star reactions automatically feed the starboard.

## Building

The repository ships a committed `.sqlx` offline query cache, so
`cargo build` works without a live database (`SQLX_OFFLINE=true`). This music
adapter adds `lavalink-rs`; run `cargo check` or `cargo build` once to resolve
and update `Cargo.lock` before using `--locked` builds. Migrations run with
`sqlx-cli` against your `DATABASE_URL`.

## Music

Music playback uses standard Lavalink v4 configured through
`LAVALINK_URL`/`LAVALINK_PASSWORD`. Install and enable the official
[YouTube Source plugin](https://github.com/lavalink-devs/youtube-source) on the
Lavalink server (with `lavasrc` if you want Spotify links translated to YouTube).
Lavalink resolves searches and playlists only: Piebot uses `lavalink-rs` for
typed track resolution, then resolves the direct audio stream URL for the
YouTube video id with [yt-dlp](https://github.com/yt-dlp/yt-dlp)
(`yt-dlp -q --no-warnings --no-playlist --js-runtimes deno -f
"bestaudio[ext=m4a]/bestaudio" -g https://www.youtube.com/watch?v=<id>`),
fetches that `googlevideo.com` URL with Reqwest, and decodes it through FFmpeg
before publishing 48 kHz stereo s16le PCM into LiveKit. yt-dlp resolves an
audio-only format, so the media has a real `Content-Length` and byte-range
support, and no video body is downloaded. If the media stream is cut short
mid-track (an upstream truncation, a read timeout, or a decoder stall), Piebot
resolves a fresh URL and retries the track once from the beginning before
advancing the queue. FFmpeg, yt-dlp and deno (yt-dlp's JavaScript runtime,
used to solve YouTube's player challenges) must be present in the runtime
image - the supplied Dockerfile installs all three. Set `YTDLP_PATH` if the
yt-dlp binary is not `yt-dlp` on `PATH`.

Piebot owns its queue and LiveKit playback lifecycle; it does not create
Lavalink players or depend on NodeLink's `/v4/loadstream` extension. The current
stream adapter supports YouTube tracks only. The Lavalink client also opens a
Lavalink v4 WebSocket connection using the bot's Fluxer user ID; no Lavalink
player or Discord voice-state integration is used. Other Lavalink sources can be
resolved, but playback will report that their source is unsupported.

## Voice

Voice joins (`!join`/`!leave`) use the LiveKit endpoint announced in the
Fluxer voice gateway grant. To use your own LiveKit server instead:

1. Set `LIVEKIT_URL=wss://your-livekit.example:7880`.
2. If your server requires authentication, also set `LIVEKIT_API_KEY` and
   `LIVEKIT_API_SECRET` — the bot then mints its own join tokens (the
   grant token is only valid against Fluxer's relay). Without credentials
   the grant token is reused, which only works if your server accepts it.

At connect time the bot logs which URL source is in use (`LIVEKIT_URL` vs
`gateway grant`). Half-configured credentials (only key or only secret)
are rejected at startup rather than silently ignored.

## License

See [LICENSE](LICENSE).