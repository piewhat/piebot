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

Music/voice playback is not included in this branch yet; it will return
in phase 2 via a NodeLink → LiveKit bridge.

## License

See [LICENSE](LICENSE).