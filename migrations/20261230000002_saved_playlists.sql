-- Saved playlists: a per-user, per-guild named snapshot of the music queue.
--
-- A playlist is identified by (guild_id, owner_id, name): names are scoped to
-- their owner within one guild, so two users (or two guilds) can each have a
-- playlist called "lo-fi" without colliding. `owner_id` is part of every key
-- and every query, so a user can never read, play or delete another user's
-- playlist.
--
-- Tracks are stored in a second table keyed by (guild_id, owner_id,
-- playlist_name, position), ordered by `position` (0-based, contiguous as
-- written). Each row keeps the YouTube video `identifier` the playback path
-- resolves with yt-dlp, plus the display metadata (`title`, `author`,
-- `duration_ms`) so `!playlist list` / `show` never have to resolve anything.
--
-- The track rows hang off the playlist row through a composite FK with
-- ON DELETE CASCADE: deleting a playlist removes its tracks in the same
-- statement, and a track can never outlive (or exist without) its playlist.
CREATE TABLE saved_playlists (
    guild_id int8 NOT NULL,
    owner_id int8 NOT NULL,
    name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT saved_playlists_pkey PRIMARY KEY (guild_id, owner_id, name)
);

CREATE TABLE saved_playlist_tracks (
    guild_id int8 NOT NULL,
    owner_id int8 NOT NULL,
    playlist_name text NOT NULL,
    position int4 NOT NULL,
    identifier text NOT NULL,
    title text NOT NULL,
    author text NOT NULL,
    duration_ms int8 NOT NULL,
    CONSTRAINT saved_playlist_tracks_pkey
        PRIMARY KEY (guild_id, owner_id, playlist_name, position),
    CONSTRAINT saved_playlist_tracks_playlist_fkey
        FOREIGN KEY (guild_id, owner_id, playlist_name)
        REFERENCES saved_playlists (guild_id, owner_id, name)
        ON DELETE CASCADE
);
