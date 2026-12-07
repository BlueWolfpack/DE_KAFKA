-- WikiEdits database schema.
-- Run automatically by Docker on the first start of Postgres.
-- Run it by hand once against Supabase when deploying.

-- Part 3: every kept event from the `wikiedits` topic
CREATE TABLE IF NOT EXISTS edits (
    event_id     TEXT PRIMARY KEY,                 -- meta.id from Wikimedia (unique, stable on resend)
    event_time   TIMESTAMPTZ NOT NULL,             -- meta.dt
    wiki         TEXT        NOT NULL,             -- enwiki, eswiki, zhwiki, dewiki, frwiki
    change_type  TEXT        NOT NULL,             -- edit | new
    page_title   TEXT        NOT NULL,
    byte_change  INTEGER     NOT NULL,             -- length.new - length.old (full size for new pages)
    is_bot       BOOLEAN     NOT NULL,
    editor_hash  TEXT        NOT NULL,             -- hashed username, never the name itself
    page_url     TEXT,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now()  -- set by the database when the row is written
);

CREATE INDEX IF NOT EXISTS idx_edits_event_time ON edits (event_time);
CREATE INDEX IF NOT EXISTS idx_edits_wiki_time  ON edits (wiki, event_time);

-- Part 4: burst alerts from the `edit-bursts` topic
CREATE TABLE IF NOT EXISTS edit_bursts (
    alert_id          TEXT PRIMARY KEY,
    wiki              TEXT        NOT NULL,
    page_title        TEXT        NOT NULL,
    edit_count        INTEGER     NOT NULL,
    distinct_editors  INTEGER     NOT NULL,
    window_minutes    INTEGER     NOT NULL,
    first_edit_at     TIMESTAMPTZ NOT NULL,
    detected_at       TIMESTAMPTZ NOT NULL,
    page_url          TEXT
);

CREATE INDEX IF NOT EXISTS idx_bursts_detected_at ON edit_bursts (detected_at);
