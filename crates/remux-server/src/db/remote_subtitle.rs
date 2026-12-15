use anyhow::Result;
use sqlx::SqlitePool;
use uuid::Uuid;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct RemoteSubtitle {
    pub id: Uuid,
    pub item_id: Uuid,
    pub url: String,
    pub language: Option<String>,
    pub format: Option<String>,
    pub name: String,
}

impl RemoteSubtitle {
    pub async fn upsert(
        db: &SqlitePool,
        item_id: Uuid,
        url: &str,
        language: Option<&str>,
        format: Option<&str>,
        name: &str,
    ) -> Result<()> {
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO remote_subtitles (id, item_id, url, language, format, name)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT(item_id, url) DO UPDATE SET
                 language = COALESCE(excluded.language, remote_subtitles.language),
                 format = COALESCE(excluded.format, remote_subtitles.format),
                 name = excluded.name",
        )
        .bind(id)
        .bind(item_id)
        .bind(url)
        .bind(language)
        .bind(format)
        .bind(name)
        .execute(db)
        .await?;
        Ok(())
    }

    pub async fn list_for_item(db: &SqlitePool, item_id: Uuid) -> Result<Vec<Self>> {
        Ok(sqlx::query_as::<_, Self>(
            "SELECT id, item_id, url, language, format, name
             FROM remote_subtitles
             WHERE item_id = ?
             ORDER BY created_at ASC, id ASC",
        )
        .bind(item_id)
        .fetch_all(db)
        .await?)
    }

    pub fn to_subtitle_info(&self) -> crate::addons::SubtitleInfo {
        let descriptor =
            serde_json::from_str::<crate::stream::StreamDescriptor>(&self.url)
                .unwrap_or_else(|_| crate::stream::StreamDescriptor::Http {
                    url: self
                        .url
                        .clone(),
                    request_headers: Default::default(),
                    response_headers: Default::default(),
                });
        let filename = self
            .format
            .as_deref()
            .filter(|f| !f.is_empty())
            .map(|fmt| format!("{}.{}", self.name, fmt))
            .or_else(|| {
                Some(
                    self.name
                        .clone(),
                )
            });
        crate::addons::SubtitleInfo {
            id: self
                .name
                .clone(),
            url: Some(descriptor),
            lang: self
                .language
                .clone(),
            is_forced: false,
            is_hi: false,
            filename,
            from_trusted: Some(true),
            ai_translated: Some(false),
        }
    }
}
