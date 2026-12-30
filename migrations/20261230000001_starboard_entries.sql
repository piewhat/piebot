-- Persist starboard entries so they survive a bot restart.
--
-- The original message ID is a snowflake (globally unique) and is the key
-- reaction events carry, so it is the primary key; guild_id is kept for
-- bookkeeping and per-guild cleanup. The original channel, starboard channel
-- and starboard message IDs are stored so the entry can be edited or deleted
-- without re-resolving the starboard channel.
CREATE TABLE starboard_entries (
    original_message_id int8 NOT NULL,
    guild_id int8 NOT NULL,
    original_channel_id int8 NOT NULL,
    starboard_channel_id int8 NOT NULL,
    starboard_message_id int8 NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT starboard_entries_pkey PRIMARY KEY (original_message_id)
);

CREATE INDEX starboard_entries_guild_idx ON starboard_entries (guild_id);
