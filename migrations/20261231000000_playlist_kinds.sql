-- Saved playlists: linked playlists.
--
-- A saved playlist can now be a *link* to a playlist on YouTube/Spotify:
-- `source_url` holds the playlist URL and the playlist has no track rows of
-- its own. Playing a linked playlist resolves the URL through the normal
-- `!play <url>` lookup path, so edits made on YouTube/Spotify are picked up on
-- the next play, and the tracks are downloaded into the local media cache in
-- the background when the playlist is saved.
--
-- Rows saved before this migration are snapshots of the queue: their
-- `source_url` is NULL and they keep playing from their stored track rows.
ALTER TABLE saved_playlists
    ADD COLUMN source_url text;
