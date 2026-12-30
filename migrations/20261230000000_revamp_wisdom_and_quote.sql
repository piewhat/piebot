-- Revamp the wisdom and quote tables so their keys match how the bot looks
-- entries up, and replace the nullable naive "time" column with a proper
-- timestamp.
--
--   * wisdom rows are unique per (guild_id, phrase) and quote rows per
--     (guild_id, name): a phrase/name identifies an entry within its guild,
--     which is what every lookup and delete already assumed;
--   * created_at is timestamptz NOT NULL DEFAULT now() (the application always
--     wrote UTC into the old naive timestamp);
--   * indexes for the per-user listing queries;
--   * conventional constraint names (wisdom_pkey / quote_pkey).

-- 1. wisdom: rename "time" -> created_at, reading the stored naive timestamps
--    as UTC (that is what the application wrote).
ALTER TABLE wisdom RENAME COLUMN "time" TO created_at;
ALTER TABLE wisdom
    ALTER COLUMN created_at TYPE timestamptz
    USING created_at AT TIME ZONE 'UTC';
UPDATE wisdom SET created_at = now() WHERE created_at IS NULL;
ALTER TABLE wisdom ALTER COLUMN created_at SET DEFAULT now();
ALTER TABLE wisdom ALTER COLUMN created_at SET NOT NULL;

-- 2. wisdom: the old key (user_id, guild_id, phrase) allowed two users to store
--    the same phrase in one guild, which made lookups ambiguous. Keep the
--    earliest row per (guild_id, phrase) — ties broken on user_id so the
--    survivor is deterministic — before the new key is created.
DELETE FROM wisdom
WHERE ctid IN (
    SELECT ctid
    FROM (
        SELECT
            ctid,
            row_number() OVER (
                PARTITION BY guild_id, phrase
                ORDER BY created_at ASC, user_id ASC
            ) AS rn
        FROM wisdom
    ) ranked
    WHERE rn > 1
);

ALTER TABLE wisdom DROP CONSTRAINT wisdom_pkey;
ALTER TABLE wisdom ADD CONSTRAINT wisdom_pkey PRIMARY KEY (guild_id, phrase);

-- 3. quote: same column revamp.
ALTER TABLE quote RENAME COLUMN "time" TO created_at;
ALTER TABLE quote
    ALTER COLUMN created_at TYPE timestamptz
    USING created_at AT TIME ZONE 'UTC';
UPDATE quote SET created_at = now() WHERE created_at IS NULL;
ALTER TABLE quote ALTER COLUMN created_at SET DEFAULT now();
ALTER TABLE quote ALTER COLUMN created_at SET NOT NULL;

-- quote's key was (name, guild_id); lead with guild_id so it serves the
-- guild-scoped lookups and use the conventional <table>_pkey name.
ALTER TABLE quote DROP CONSTRAINT quote_pk;
ALTER TABLE quote ADD CONSTRAINT quote_pkey PRIMARY KEY (guild_id, name);

-- 4. Per-user listing indexes: list-own filters on (guild_id, user_id) and
--    orders by phrase/name; including the text column makes the index cover
--    the ordered projection as well.
CREATE INDEX wisdom_guild_user_idx ON wisdom (guild_id, user_id, phrase);
CREATE INDEX quote_guild_user_idx ON quote (guild_id, user_id, name);
