//! Native companion compatibility layer for Moonfin, Streamyfin, and Wholphin
//! Jellyfin clients.
//!
//! Stores per-client, per-user, per-profile JSON settings in
//! `client_companion_settings` and backs recommendation feeds (`/Moonfin/MediaBar`,
//! `/streamyfin/v1/for-you`) with the V2 recommendation engine in `remux_plus`.
//!
//! Note: All route attributes are lowercase because `remux_macros` enforces
//! lowercase paths and `rewrite_request_uri` lowercases incoming request paths
//! before routing (so `/Moonfin/Ping` routes to `#[get("/moonfin/ping")]`).

use std::collections::HashMap;

use axum::{
    Json,
    body::Bytes,
    extract::{Path, State},
    response::{IntoResponse, Response},
};
use axum_anyhow::ApiResult as Result;
use axum_extra::extract::Query;
use http::StatusCode;
use remux_macros::{delete, get, post, put};
use remux_sdks::remux::MetadataLanguage;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sqlx::SqlitePool;
use uuid::Uuid;

use crate::{
    AppState, IntoApiError,
    api::{
        self,
        remux_plus::{
            compute_recommendations, ensure_self_or_admin, parse_optional_mood,
        },
    },
    db::{self, auth},
};

const MAX_SETTINGS_PAYLOAD_BYTES: usize = 128 * 1024;
const CLIENT_MOONFIN: &str = "moonfin";
const CLIENT_STREAMYFIN: &str = "streamyfin";
const CLIENT_WHOLPHIN: &str = "wholphin";
const DEFAULT_PROFILE: &str = "default";
const WHOLPHIN_HOME_PROFILE: &str = "home";
const DEFAULT_FEED_LIMIT: i64 = 20;
const MAX_FEED_LIMIT: i64 = 50;

// ---------------------------------------------------------------------------
// Validation & storage helpers
// ---------------------------------------------------------------------------

/// Validates a companion profile name: 1..=32 ASCII alphanumeric, `-`, or `_`.
pub(crate) fn validate_profile(profile: &str) -> Result<&str> {
    if profile.is_empty()
        || profile.len() > 32
        || !profile
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(anyhow::anyhow!("invalid profile name").context_bad_request(
            "profile must be 1..=32 characters using only letters, digits, '-' or '_'",
        ));
    }
    Ok(profile)
}

/// Enforces the 128 KiB payload cap (413) and validates JSON syntax (400).
enum PayloadCheck {
    Ok(String),
    TooLarge,
}

fn parse_settings_payload(body: &Bytes) -> Result<PayloadCheck> {
    if body.len() > MAX_SETTINGS_PAYLOAD_BYTES {
        return Ok(PayloadCheck::TooLarge);
    }
    let val: Value = serde_json::from_slice(body).map_err(|e| {
        anyhow::anyhow!("invalid JSON payload: {e}")
            .context_bad_request("invalid JSON payload")
    })?;
    let canonical = serde_json::to_string(&val)
        .map_err(|e| anyhow::anyhow!("failed to serialize JSON payload: {e}"))?;
    Ok(PayloadCheck::Ok(canonical))
}

fn payload_too_large_response() -> Response {
    (
        StatusCode::PAYLOAD_TOO_LARGE,
        format!("Settings payload exceeds maximum size of {MAX_SETTINGS_PAYLOAD_BYTES} bytes"),
    )
        .into_response()
}

fn authorize(session: &auth::AuthSession, target_user_id: Uuid) -> Result<()> {
    ensure_self_or_admin(
        session
            .user
            .id,
        session
            .user
            .is_admin,
        target_user_id,
    )
}

async fn load_settings(
    db: &SqlitePool,
    client_kind: &str,
    user_id: Uuid,
    profile: &str,
) -> std::result::Result<Option<Value>, sqlx::Error> {
    let raw: Option<String> = sqlx::query_scalar(
        "SELECT payload FROM client_companion_settings \
         WHERE client_kind = ?1 AND user_id = ?2 AND profile = ?3",
    )
    .bind(client_kind)
    .bind(user_id)
    .bind(profile)
    .fetch_optional(db)
    .await?;

    Ok(raw.and_then(|s| serde_json::from_str::<Value>(&s).ok()))
}

async fn save_settings(
    db: &SqlitePool,
    client_kind: &str,
    user_id: Uuid,
    profile: &str,
    payload: &str,
) -> std::result::Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO client_companion_settings (client_kind, user_id, profile, payload, updated_at) \
         VALUES (?1, ?2, ?3, ?4, CURRENT_TIMESTAMP) \
         ON CONFLICT (client_kind, user_id, profile) \
         DO UPDATE SET payload = excluded.payload, updated_at = CURRENT_TIMESTAMP",
    )
    .bind(client_kind)
    .bind(user_id)
    .bind(profile)
    .bind(payload)
    .execute(db)
    .await?;
    Ok(())
}

async fn delete_settings(
    db: &SqlitePool,
    client_kind: &str,
    user_id: Uuid,
    profile: &str,
) -> std::result::Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM client_companion_settings \
         WHERE client_kind = ?1 AND user_id = ?2 AND profile = ?3",
    )
    .bind(client_kind)
    .bind(user_id)
    .bind(profile)
    .execute(db)
    .await?;
    Ok(())
}

/// Shallow-recursive JSON object merge: `overlay` keys override `base` keys.
fn merge_json(base: Value, overlay: Value) -> Value {
    match (base, overlay) {
        (Value::Object(mut base_map), Value::Object(overlay_map)) => {
            for (k, v) in overlay_map {
                let merged = match base_map.remove(&k) {
                    Some(existing) => merge_json(existing, v),
                    None => v,
                };
                base_map.insert(k, merged);
            }
            Value::Object(base_map)
        }
        (_, other) => other,
    }
}

fn moonfin_defaults_value() -> Value {
    json!({
        "theme": "default",
        "enableMediaBar": true,
        "enableHomeSections": true,
        "showRatings": true,
        "mediaBarLimit": 12,
        "nativeCompanion": true
    })
}

fn wholphin_home_defaults_value() -> Value {
    json!({
        "sections": [
            "continueWatching",
            "nextUp",
            "recentlyAdded",
            "recommendations"
        ],
        "enableRecommendations": true,
        "nativeCompanion": true
    })
}

async fn load_library_genres(
    db: &SqlitePool,
) -> std::result::Result<Vec<String>, sqlx::Error> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT TRIM(mt.tag) AS tag \
         FROM media_tags mt \
         JOIN media m ON m.id = mt.media_id \
         WHERE m.kind IN ('movie', 'series') AND m.enabled = 1 \
           AND TRIM(mt.tag) != '' \
           AND LOWER(TRIM(mt.tag)) NOT LIKE 'provider:%' \
           AND LOWER(TRIM(mt.tag)) NOT LIKE 'addon:%' \
           AND LOWER(TRIM(mt.tag)) NOT LIKE 'catalog:%' \
         ORDER BY LOWER(TRIM(mt.tag)) ASC",
    )
    .fetch_all(db)
    .await?;

    let mut seen = std::collections::HashSet::new();
    let mut genres = Vec::with_capacity(rows.len());
    for g in rows {
        if seen.insert(g.to_ascii_lowercase()) {
            genres.push(g);
        }
    }
    Ok(genres)
}

#[derive(Debug, Deserialize)]
pub struct CompatFeedQuery {
    pub limit: Option<i64>,
    pub mood: Option<String>,
}

async fn load_v2_recommendation_dtos(
    db: &SqlitePool,
    user_id: Uuid,
    limit: usize,
    mood: Option<api::remux_plus::RecommendationMood>,
    metadata_language: Option<&MetadataLanguage>,
) -> Result<Vec<api::BaseItemDto>> {
    let recs = compute_recommendations(db, user_id, limit, mood).await?;
    let ids: Vec<Uuid> = recs
        .items
        .iter()
        .map(|i| i.id)
        .collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let loaded = db::Media::get_by_ids(db, &ids).await?;
    let translations = db::Translations::load(db, metadata_language, &loaded).await;
    let by_id: HashMap<Uuid, db::Media> = loaded
        .into_iter()
        .map(|m| (m.id, m))
        .collect();

    Ok(ids
        .into_iter()
        .filter_map(|id| {
            by_id
                .get(&id)
                .cloned()
        })
        .map(|m| api::db_media_to_item(m, false, &translations))
        .collect())
}

// ---------------------------------------------------------------------------
// Moonfin (/Moonfin/*)
// ---------------------------------------------------------------------------

#[get("/moonfin/ping")]
pub async fn moonfin_ping() -> Result<impl IntoResponse> {
    Ok(Json(json!({
        "ok": true,
        "plugin": "Moonfin",
        "native": true,
        "version": env!("CARGO_PKG_VERSION"),
    })))
}

#[get("/moonfin/settings")]
pub async fn moonfin_get_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let saved = load_settings(
        &state
            .ctx
            .db,
        CLIENT_MOONFIN,
        session
            .user
            .id,
        DEFAULT_PROFILE,
    )
    .await?
    .unwrap_or_else(|| Value::Object(Map::new()));
    Ok(Json(saved))
}

#[post("/moonfin/settings")]
pub async fn moonfin_post_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
    body: Bytes,
) -> Result<Response> {
    let payload = match parse_settings_payload(&body)? {
        PayloadCheck::Ok(p) => p,
        PayloadCheck::TooLarge => return Ok(payload_too_large_response()),
    };
    save_settings(
        &state
            .ctx
            .db,
        CLIENT_MOONFIN,
        session
            .user
            .id,
        DEFAULT_PROFILE,
        &payload,
    )
    .await?;
    let val: Value = serde_json::from_str(&payload).unwrap_or_else(|_| json!({}));
    Ok(Json(val).into_response())
}

#[delete("/moonfin/settings")]
pub async fn moonfin_delete_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    delete_settings(
        &state
            .ctx
            .db,
        CLIENT_MOONFIN,
        session
            .user
            .id,
        DEFAULT_PROFILE,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[get("/moonfin/settings/{user_id}")]
pub async fn moonfin_get_user_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    authorize(&session, user_id)?;
    let saved = load_settings(
        &state
            .ctx
            .db,
        CLIENT_MOONFIN,
        user_id,
        DEFAULT_PROFILE,
    )
    .await?
    .unwrap_or_else(|| Value::Object(Map::new()));
    Ok(Json(saved))
}

#[post("/moonfin/settings/{user_id}")]
pub async fn moonfin_post_user_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    body: Bytes,
) -> Result<Response> {
    authorize(&session, user_id)?;
    let payload = match parse_settings_payload(&body)? {
        PayloadCheck::Ok(p) => p,
        PayloadCheck::TooLarge => return Ok(payload_too_large_response()),
    };
    save_settings(
        &state
            .ctx
            .db,
        CLIENT_MOONFIN,
        user_id,
        DEFAULT_PROFILE,
        &payload,
    )
    .await?;
    let val: Value = serde_json::from_str(&payload).unwrap_or_else(|_| json!({}));
    Ok(Json(val).into_response())
}

async fn resolve_moonfin_profile(
    db: &SqlitePool,
    user_id: Uuid,
    profile: &str,
) -> Result<Value> {
    let profile = validate_profile(profile)?;
    let base_defaults = moonfin_defaults_value();
    let user_default = load_settings(db, CLIENT_MOONFIN, user_id, DEFAULT_PROFILE)
        .await?
        .unwrap_or_else(|| Value::Object(Map::new()));
    let merged = merge_json(base_defaults, user_default);
    if profile == DEFAULT_PROFILE {
        return Ok(merged);
    }
    let profile_override = load_settings(db, CLIENT_MOONFIN, user_id, profile)
        .await?
        .unwrap_or_else(|| Value::Object(Map::new()));
    Ok(merge_json(merged, profile_override))
}

#[get("/moonfin/settings/resolved/{profile}")]
pub async fn moonfin_get_resolved_profile(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(profile): Path<String>,
) -> Result<impl IntoResponse> {
    let resolved = resolve_moonfin_profile(
        &state
            .ctx
            .db,
        session
            .user
            .id,
        &profile,
    )
    .await?;
    Ok(Json(resolved))
}

#[post("/moonfin/settings/profile/{profile}")]
pub async fn moonfin_post_profile(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(profile): Path<String>,
    body: Bytes,
) -> Result<Response> {
    let profile = validate_profile(&profile)?;
    let payload = match parse_settings_payload(&body)? {
        PayloadCheck::Ok(p) => p,
        PayloadCheck::TooLarge => return Ok(payload_too_large_response()),
    };
    save_settings(
        &state
            .ctx
            .db,
        CLIENT_MOONFIN,
        session
            .user
            .id,
        profile,
        &payload,
    )
    .await?;
    let val: Value = serde_json::from_str(&payload).unwrap_or_else(|_| json!({}));
    Ok(Json(val).into_response())
}

#[delete("/moonfin/settings/profile/{profile}")]
pub async fn moonfin_delete_profile(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(profile): Path<String>,
) -> Result<impl IntoResponse> {
    let profile = validate_profile(&profile)?;
    delete_settings(
        &state
            .ctx
            .db,
        CLIENT_MOONFIN,
        session
            .user
            .id,
        profile,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[get("/moonfin/defaults")]
pub async fn moonfin_defaults(
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    Ok(Json(moonfin_defaults_value()))
}

#[get("/moonfin/genres")]
pub async fn moonfin_genres(
    State(state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let genres = load_library_genres(
        &state
            .ctx
            .db,
    )
    .await?;
    Ok(Json(genres))
}

#[get("/moonfin/mediabar")]
pub async fn moonfin_mediabar(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Query(q): Query<CompatFeedQuery>,
) -> Result<impl IntoResponse> {
    let mood = parse_optional_mood(
        q.mood
            .as_deref(),
    )?;
    let limit = q
        .limit
        .unwrap_or(DEFAULT_FEED_LIMIT)
        .clamp(1, MAX_FEED_LIMIT) as usize;
    let lang = session
        .user
        .metadata_language(
            &state
                .ctx
                .db,
        )
        .await;
    let items = load_v2_recommendation_dtos(
        &state
            .ctx
            .db,
        session
            .user
            .id,
        limit,
        mood,
        lang.as_ref(),
    )
    .await?;
    Ok(Json(items))
}

// ---------------------------------------------------------------------------
// Streamyfin (/streamyfin/*)
// ---------------------------------------------------------------------------

#[get("/streamyfin/v1/config", "/streamyfin/config")]
pub async fn streamyfin_config(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let user_settings = load_settings(
        &state
            .ctx
            .db,
        CLIENT_STREAMYFIN,
        session
            .user
            .id,
        DEFAULT_PROFILE,
    )
    .await?
    .unwrap_or_else(|| Value::Object(Map::new()));
    Ok(Json(json!({
        "plugin": "Streamyfin",
        "native": true,
        "version": env!("CARGO_PKG_VERSION"),
        "settings": user_settings,
        "features": {
            "forYou": true,
            "recommendationsV2": true,
        }
    })))
}

#[get("/streamyfin/v1/users/{user_id}/settings")]
pub async fn streamyfin_get_user_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    authorize(&session, user_id)?;
    let saved = load_settings(
        &state
            .ctx
            .db,
        CLIENT_STREAMYFIN,
        user_id,
        DEFAULT_PROFILE,
    )
    .await?
    .unwrap_or_else(|| Value::Object(Map::new()));
    Ok(Json(saved))
}

#[put("/streamyfin/v1/users/{user_id}/settings")]
pub async fn streamyfin_put_user_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    body: Bytes,
) -> Result<Response> {
    authorize(&session, user_id)?;
    let payload = match parse_settings_payload(&body)? {
        PayloadCheck::Ok(p) => p,
        PayloadCheck::TooLarge => return Ok(payload_too_large_response()),
    };
    save_settings(
        &state
            .ctx
            .db,
        CLIENT_STREAMYFIN,
        user_id,
        DEFAULT_PROFILE,
        &payload,
    )
    .await?;
    let val: Value = serde_json::from_str(&payload).unwrap_or_else(|_| json!({}));
    Ok(Json(val).into_response())
}

#[get("/streamyfin/v1/for-you")]
pub async fn streamyfin_for_you(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Query(q): Query<CompatFeedQuery>,
) -> Result<impl IntoResponse> {
    let mood = parse_optional_mood(
        q.mood
            .as_deref(),
    )?;
    let limit = q
        .limit
        .unwrap_or(DEFAULT_FEED_LIMIT)
        .clamp(1, MAX_FEED_LIMIT) as usize;
    let lang = session
        .user
        .metadata_language(
            &state
                .ctx
                .db,
        )
        .await;
    let items = load_v2_recommendation_dtos(
        &state
            .ctx
            .db,
        session
            .user
            .id,
        limit,
        mood,
        lang.as_ref(),
    )
    .await?;
    let total = items.len() as i64;
    Ok(Json(api::BaseItemDtoQueryResult {
        items,
        total_record_count: total,
        start_index: 0,
        ..Default::default()
    }))
}

// ---------------------------------------------------------------------------
// Wholphin (/wholphin/*)
// ---------------------------------------------------------------------------

#[get("/wholphin/public")]
pub async fn wholphin_public() -> Result<impl IntoResponse> {
    Ok(Json(json!({
        "plugin": "Wholphin",
        "native": true,
        "version": env!("CARGO_PKG_VERSION"),
        "supportsHomeSettings": true,
    })))
}

#[get("/wholphin/config")]
pub async fn wholphin_config(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let home = load_settings(
        &state
            .ctx
            .db,
        CLIENT_WHOLPHIN,
        session
            .user
            .id,
        WHOLPHIN_HOME_PROFILE,
    )
    .await?
    .unwrap_or_else(wholphin_home_defaults_value);

    Ok(Json(json!({
        "plugin": "Wholphin",
        "native": true,
        "version": env!("CARGO_PKG_VERSION"),
        "home": home,
    })))
}

#[get("/wholphin/homesettings", "/wholphin/config/home")]
pub async fn wholphin_get_home_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let saved = load_settings(
        &state
            .ctx
            .db,
        CLIENT_WHOLPHIN,
        session
            .user
            .id,
        WHOLPHIN_HOME_PROFILE,
    )
    .await?
    .unwrap_or_else(wholphin_home_defaults_value);
    Ok(Json(saved))
}

#[post("/wholphin/config/home")]
pub async fn wholphin_post_home_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
    body: Bytes,
) -> Result<Response> {
    let payload = match parse_settings_payload(&body)? {
        PayloadCheck::Ok(p) => p,
        PayloadCheck::TooLarge => return Ok(payload_too_large_response()),
    };
    save_settings(
        &state
            .ctx
            .db,
        CLIENT_WHOLPHIN,
        session
            .user
            .id,
        WHOLPHIN_HOME_PROFILE,
        &payload,
    )
    .await?;
    let val: Value = serde_json::from_str(&payload).unwrap_or_else(|_| json!({}));
    Ok(Json(val).into_response())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    async fn test_db() -> SqlitePool {
        let db = db::connect("sqlite::memory:", 10_000)
            .await
            .unwrap();
        db::migrate(&db)
            .await
            .unwrap();
        db
    }

    #[test]
    fn profile_validation_accepts_valid_and_rejects_invalid() {
        assert_eq!(validate_profile("default").unwrap(), "default");
        assert_eq!(
            validate_profile("living-room_TV1").unwrap(),
            "living-room_TV1"
        );
        assert_eq!(validate_profile("a").unwrap(), "a");
        assert_eq!(
            validate_profile(&"x".repeat(32))
                .unwrap()
                .len(),
            32
        );

        for bad in ["", "a/b", "../etc", "has space", "bad.dot", &"x".repeat(33)] {
            let err = validate_profile(bad).unwrap_err();
            assert_eq!(
                err.into_response()
                    .status(),
                StatusCode::BAD_REQUEST,
                "profile={bad:?}"
            );
        }
    }

    #[test]
    fn payload_cap_enforces_128_kib_and_valid_json() {
        // Exactly 128 KiB valid JSON passes
        let pad_len = MAX_SETTINGS_PAYLOAD_BYTES - r#"{"a":""}"#.len();
        let exact = Bytes::from(format!(r#"{{"a":"{}"}}"#, "x".repeat(pad_len)));
        assert_eq!(exact.len(), MAX_SETTINGS_PAYLOAD_BYTES);
        assert!(matches!(
            parse_settings_payload(&exact).unwrap(),
            PayloadCheck::Ok(_)
        ));

        // 128 KiB + 1 byte returns TooLarge -> 413
        let over = Bytes::from(format!(r#"{{"a":"{}"}}"#, "x".repeat(pad_len + 1)));
        assert_eq!(over.len(), MAX_SETTINGS_PAYLOAD_BYTES + 1);
        assert!(matches!(
            parse_settings_payload(&over).unwrap(),
            PayloadCheck::TooLarge
        ));
        assert_eq!(
            payload_too_large_response().status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );

        // Invalid JSON returns 400
        let bad = Bytes::from_static(b"{not-json");
        let err = parse_settings_payload(&bad)
            .err()
            .unwrap();
        assert_eq!(
            err.into_response()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn authz_enforces_self_or_admin() {
        let (me, other) = (Uuid::new_v4(), Uuid::new_v4());
        assert!(ensure_self_or_admin(me, false, me).is_ok());
        assert!(ensure_self_or_admin(me, true, other).is_ok());
        let err = ensure_self_or_admin(me, false, other).unwrap_err();
        assert_eq!(
            err.into_response()
                .status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn moonfin_settings_profiles_merge_and_delete_round_trip() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        let other = Uuid::new_v4();

        // Save default Moonfin settings
        save_settings(
            &db,
            CLIENT_MOONFIN,
            user,
            DEFAULT_PROFILE,
            r#"{"theme":"midnight","nested":{"a":1,"b":2}}"#,
        )
        .await
        .unwrap();

        // Save TV profile override
        save_settings(
            &db,
            CLIENT_MOONFIN,
            user,
            "tv-room",
            r#"{"theme":"oled","nested":{"b":99}}"#,
        )
        .await
        .unwrap();

        // Resolved profile merges defaults -> user default -> tv-room override
        let resolved = resolve_moonfin_profile(&db, user, "tv-room")
            .await
            .unwrap();
        assert_eq!(resolved["theme"], "oled");
        assert_eq!(resolved["nested"]["a"], 1);
        assert_eq!(resolved["nested"]["b"], 99);
        assert_eq!(resolved["enableMediaBar"], true);

        // Other user is isolated
        let other_saved = load_settings(&db, CLIENT_MOONFIN, other, DEFAULT_PROFILE)
            .await
            .unwrap();
        assert!(other_saved.is_none());

        // Delete profile override -> falls back to user default
        delete_settings(&db, CLIENT_MOONFIN, user, "tv-room")
            .await
            .unwrap();
        let resolved_after = resolve_moonfin_profile(&db, user, "tv-room")
            .await
            .unwrap();
        assert_eq!(resolved_after["theme"], "midnight");
        assert_eq!(resolved_after["nested"]["b"], 2);
    }

    #[tokio::test]
    async fn streamyfin_and_wholphin_settings_are_isolated_by_client_kind() {
        let db = test_db().await;
        let user = Uuid::new_v4();

        save_settings(
            &db,
            CLIENT_STREAMYFIN,
            user,
            DEFAULT_PROFILE,
            r#"{"quality":"1080p"}"#,
        )
        .await
        .unwrap();
        save_settings(
            &db,
            CLIENT_WHOLPHIN,
            user,
            WHOLPHIN_HOME_PROFILE,
            r#"{"sections":["continueWatching"]}"#,
        )
        .await
        .unwrap();

        let sf = load_settings(&db, CLIENT_STREAMYFIN, user, DEFAULT_PROFILE)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sf["quality"], "1080p");

        let wh = load_settings(&db, CLIENT_WHOLPHIN, user, WHOLPHIN_HOME_PROFILE)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(wh["sections"], json!(["continueWatching"]));

        // Moonfin default is unaffected
        assert!(
            load_settings(&db, CLIENT_MOONFIN, user, DEFAULT_PROFILE)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn moonfin_genres_and_v2_feed_dtos_work_with_sqlite() {
        let db = test_db().await;
        let user = Uuid::new_v4();

        let seed_id = Uuid::new_v4();
        let cand_id = Uuid::new_v4();
        for (id, title, rating) in
            [(seed_id, "Blade Runner", 8.2), (cand_id, "Ex Machina", 7.9)]
        {
            sqlx::query(
                "INSERT INTO media (id, title, kind, rating_audience, external_ids, locked_fields, enabled, created_at, updated_at) \
                 VALUES (?, ?, 'movie', ?, '{}', '[]', 1, '2026-01-01 00:00:00', '2026-01-01 00:00:00')",
            )
            .bind(id)
            .bind(title)
            .bind(rating)
            .execute(&db)
            .await
            .unwrap();
        }
        for (id, tag) in [
            (seed_id, "Sci-Fi"),
            (seed_id, "provider:tmdb"),
            (cand_id, "sci-fi"),
            (cand_id, "Thriller"),
            (cand_id, "addon:cinemeta"),
        ] {
            sqlx::query("INSERT INTO media_tags (media_id, tag) VALUES (?, ?)")
                .bind(id)
                .bind(tag)
                .execute(&db)
                .await
                .unwrap();
        }
        sqlx::query(
            "INSERT INTO user_media_state (user_id, media_id, favorite, play_count, playback_position, ignored) \
             VALUES (?, ?, 1, 1, 0, 0)",
        )
        .bind(user)
        .bind(seed_id)
        .execute(&db)
        .await
        .unwrap();

        let genres = load_library_genres(&db)
            .await
            .unwrap();
        assert_eq!(genres.len(), 2);
        assert!(
            genres
                .iter()
                .all(|g| !g.contains(':'))
        );

        let dtos = load_v2_recommendation_dtos(&db, user, 10, None, None)
            .await
            .unwrap();
        assert_eq!(dtos.len(), 1);
        assert_eq!(dtos[0].id, cand_id);
        assert_eq!(
            dtos[0]
                .name
                .as_deref(),
            Some("Ex Machina")
        );
    }
}
