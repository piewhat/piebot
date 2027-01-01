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
| `SPOTIFY_CLIENT_ID` / `SPOTIFY_CLIENT_SECRET` | Spotify client credentials, needed for Spotify links |
| `MEDIA_CACHE_DIR` | Media disk cache directory (default `<tmp>/piebot-cache`; the Docker image uses `/var/lib/piebot/media-cache`) |
| `QUOTES_DIR` | Directory holding the `!quote` clip files (`!add quote` downloads into it; default `<tmp>/piebot-quotes`; the Docker image uses `/var/lib/piebot/quotes`) |
| `MEDIA_CACHE_MAX_BYTES` | Media cache size cap in bytes (default 2 GiB; `0` disables the cap) |
| `MEDIA_CACHE_MAX_AGE_DAYS` | Delete cached tracks older than this many days (default 30; `0` never) |
| `LIVEKIT_URL` | Optional override: connect to your own LiveKit server (`wss://…`) instead of the endpoint from the Fluxer voice grant. See [Voice](#voice) |
| `LIVEKIT_API_KEY` | API key for minting join tokens on your LiveKit server; must be set together with `LIVEKIT_API_SECRET` |
| `LIVEKIT_API_SECRET` | API secret for minting join tokens on your LiveKit server |

## Commands

- `!ping` — check bot responsiveness.
- `!image <query>` — search Google Images.
- `!wisdom [query]` — retrieve a stored piece of wisdom.
- `!add wisdom <phrase>` — store a wisdom phrase.
- `!add quote <name>` with a sound attached (or replying to one) — download it into `QUOTES_DIR`.
- `!quote [name]` — play a quote clip (random with no name) over whatever is playing, resuming the track afterwards.
- `!quote get <name>` — reply with a link to the quote instead of playing it.
- `!remove wisdom <phrase>` — remove wisdom (author or admin only).
- `!remove quote <name>` — remove a quote (author or admin only).
- `!help` — list available commands.

Star reactions automatically feed the starboard.

## Building

The repository ships a committed `.sqlx` offline query cache, so
`cargo build` works without a live database (`SQLX_OFFLINE=true`). Run `cargo build`
once to update `Cargo.lock` before using `--locked` builds. Migrations run with
`sqlx-cli` against your `DATABASE_URL`.

## Music

[yt-dlp](https://github.com/yt-dlp/yt-dlp) searches YouTube and reads YouTube
video and playlist links; other URLs are refused. Spotify track, album and
playlist links are read from the Spotify Web API, and each track is matched on
YouTube just before it plays. Piebot then resolves the direct audio stream URL
for the YouTube video id with yt-dlp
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

Piebot owns its queue and LiveKit playback lifecycle.

### Media disk cache

Every downloaded track is kept on disk, keyed by its YouTube video id, so a
track that is played again — a saved playlist (`!playlist save` /
`!playlist play`), `!prev`, or a repeat — is served from the cache: no yt-dlp
run, no network download. The cache is populated by every successful download,
so the second play of any track is free whether or not it was ever saved to a
playlist; the stored `saved_playlist_tracks.identifier` is the cache key, so no
schema change was needed.

The store is content-addressed, in the spirit of the Nix store:

```
$MEDIA_CACHE_DIR/
  dQw4w9WgXcQ.media  -> objects/9f86d0…   (symlink: one video id)
  oBbXyz12345.media  -> objects/9f86d0…   (identical bytes ⇒ one object)
  objects/
    9f86d0…                                (immutable, named by its SHA-256)
```

- Each finished download becomes an immutable object named by the SHA-256 of
  its bytes (`objects/<hex>`), and `<video_id>.media` is a symlink to it. Two
  ids whose downloads are byte-identical (the same track reached through
  different links, a re-encoded duplicate) share a single object, so the bytes
  are stored once; the symlink targets are relative, so the whole directory can
  be mounted at a different path without breaking the links.
- `MEDIA_CACHE_DIR` sets the directory (default `<tmp>/piebot-cache`; the
  Docker image uses `/var/lib/piebot/media-cache`, declared as a `VOLUME`).
  It is deliberately separate from the temp download directory
  (`<tmp>/piebot-media`), so the per-track delete-on-drop and the startup
  temp-file sweep never touch cached tracks.
- `MEDIA_CACHE_MAX_BYTES` (default 2 GiB) and `MEDIA_CACHE_MAX_AGE_DAYS`
  (default 30) bound the store. Garbage collection runs at startup and after
  each new cache insert: entries older than the age limit are unlinked, then
  the least-recently-used (oldest link mtime) are unlinked until the live
  objects fit the cap. An object is counted once however many ids share it,
  and is deleted when its last link goes; an object no link points at is
  collected too. Entries modified in the last 5 minutes are never evicted (a
  prepare may be about to open one), and a pinned entry (the playing track)
  keeps its object alive. Set either limit to `0` to disable it.
- An entry is only visible once it is complete: the object appears by a
  same-filesystem `rename` (a cross-filesystem download is copied to a staging
  name in `objects/` first), and the symlink is swapped in by `rename` too. A
  cached entry is never deleted when a track finishes or is skipped. A cache
  entry left by an older version as a plain file is still a hit and is evicted
  like any other; there is no migration step.
- Saved playlists download nothing up front: `!playlist save` stores only the
  URL, and the playlist's tracks are cached as they are played. The first play
  of each track downloads (and caches) it, and every later play is a cache hit.

### Quote clips

`!quote [name]` plays a short local mp3 clip (a random one with no argument)
over whatever is playing: the current track is set aside at the position it had
reached, the clip plays, and the track resumes from there (still paused if it
was paused), with the queue untouched. `!quote get <name>` uploads the clip
file as an attachment and plays nothing.

`QUOTES_DIR` is the directory the clips live in (default
`<tmp>/piebot-quotes`; the Docker image uses `/var/lib/piebot/quotes`, declared
as a `VOLUME`). Put your own mp3 files there, or attach a sound to an
`!add quote <name>` message (or reply to a message that has one) and let the
bot download the clip into it — that is the only way a clip ever gets there,
and playback never fetches anything. A quote row's `url` column always holds a **bare filename** (the
legacy rows look like `PEARINQUOTES.mp3`): the clip is `$QUOTES_DIR/<name>`.
The name must be a single path component — a value containing `/`, `\`, `..`,
or starting with `.` is refused, so a stored name can never escape the
directory; any other value (an `http(s)` URL included) has no playable clip.

While a clip plays, `!skip` ends the clip and resumes the track, `!stop` stops
everything, and `!pause`/`!resume`/`!prev`/`!restart` are refused with a
one-line note (they have no meaning for a clip). A room loss or `!leave` aborts
the clip; the queue is kept.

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