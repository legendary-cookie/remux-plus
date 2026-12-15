CREATE TABLE IF NOT EXISTS remote_subtitles (
    id TEXT PRIMARY KEY NOT NULL,
    item_id TEXT NOT NULL REFERENCES media(id) ON DELETE CASCADE,
    url TEXT NOT NULL,
    language TEXT,
    format TEXT,
    name TEXT NOT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(item_id, url)
);
CREATE INDEX IF NOT EXISTS idx_remote_subtitles_item_id ON remote_subtitles(item_id);
