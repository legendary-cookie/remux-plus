CREATE TABLE IF NOT EXISTS client_companion_settings (
    client_kind TEXT NOT NULL,
    user_id     BLOB NOT NULL,
    profile     TEXT NOT NULL DEFAULT 'default',
    payload     TEXT NOT NULL,
    updated_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (client_kind, user_id, profile)
);
