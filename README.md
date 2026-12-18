# PieBot (Fluxer port)

A text bot for [Fluxer](https://fluxer.com), written in Rust on top of
`fluxer-neptunium`. It stores wisdom and quotes in PostgreSQL, searches
images via Google Custom Search, and runs a starboard that re-posts
star-reaction-worthy messages into a starboard channel.

Commands are prefix-based (default `!`) rather than slash commands.

## Prerequisites

- Rust (stable toolchain)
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
| `NODELINK_URL` | Music server base URL, e.g. `http://localhost:2333`. When unset, the music commands (`!play`/`!skip`/`!stop`/`!queue`) reply "Music is not configured" |
| `NODELINK_PASSWORD` | NodeLink server password (plain Authorization header) |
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
`cargo build` works without a live database (`SQLX_OFFLINE=true`).
Migrations run with `sqlx-cli` against your `DATABASE_URL`.

## Music

Playback is provided by a Lavalink-compatible server (NodeLink v4 or
Lavalink v4) configured via `NODELINK_URL`/`NODELINK_PASSWORD`. The music
server must run with `enableLoadStreamEndpoint: true`, otherwise `/v4/loadstream`
404s and playback fails while searches still work.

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