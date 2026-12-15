use axum::{
    Json,
    extract::{Path, State},
    response::IntoResponse,
};
use axum_extra::extract::Query;
use http::StatusCode;
use remux_macros::{get, post};
use uuid::Uuid;

use crate::{AppState, IntoApiError, OptionExt, api, common, db, db::auth, sdks};
use axum_anyhow::ApiResult as Result;
use chrono::Datelike;

fn lang_three_letter(lang: &str) -> Option<String> {
    use std::str::FromStr;
    let lang = lang
        .trim()
        .to_lowercase();
    isolang::Language::from_639_1(&lang)
        .or_else(|| isolang::Language::from_639_3(&lang))
        .or_else(|| isolang::Language::from_str(&lang).ok())
        .map(|l| {
            l.to_639_3()
                .to_string()
        })
}

fn subtitle_format_from_url(url: &str) -> Option<String> {
    url.rsplit('.')
        .next()
        .and_then(|ext| {
            let low = ext.to_lowercase();
            matches!(low.as_str(), "srt" | "vtt" | "ass" | "ssa" | "sub")
                .then(|| low.to_uppercase())
        })
}

#[post("/items/remotesearch/movie")]
pub async fn remote_search_movie(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Json(query): Json<api::RemoteSearchQuery>,
) -> Result<impl IntoResponse> {
    let info = query
        .search_info
        .unwrap_or_default();
    let Some(client) = common::tmdb_client(
        &state
            .ctx
            .db,
        &state
            .ctx
            .config
            .tmdb_base_url,
    )
    .await
    else {
        return Ok(Json(Vec::<api::RemoteSearchResult>::new()).into_response());
    };
    let name = info
        .name
        .unwrap_or_default();
    if name.is_empty() {
        return Ok(Json(Vec::<api::RemoteSearchResult>::new()).into_response());
    }
    let resp = client
        .execute(sdks::tmdb::SearchMovieEndpoint {
            query: name,
            year: info.year,
            language: None,
        })
        .await
        .unwrap_or_default();
    let results: Vec<api::RemoteSearchResult> = resp
        .results
        .into_iter()
        .map(|r| {
            let mut provider_ids = std::collections::HashMap::new();
            provider_ids.insert("Tmdb".to_string(), r.id.to_string());
            api::RemoteSearchResult {
                name: Some(r.title),
                production_year: r
                    .release_date
                    .map(|d| d.year() as i64),
                image_url: r
                    .poster_path
                    .map(|p| format!("https://image.tmdb.org/t/p/w500{}", p)),
                search_provider_name: Some("TheMovieDb".to_string()),
                provider_ids,
                premiere_date: r
                    .release_date
                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                    .map(|ndt| {
                        ndt.and_utc()
                            .to_rfc3339()
                    }),
                ..Default::default()
            }
        })
        .collect();
    Ok(Json(results).into_response())
}

#[post("/items/remotesearch/series")]
pub async fn remote_search_series(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Json(query): Json<api::RemoteSearchQuery>,
) -> Result<impl IntoResponse> {
    let info = query
        .search_info
        .unwrap_or_default();
    let Some(client) = common::tmdb_client(
        &state
            .ctx
            .db,
        &state
            .ctx
            .config
            .tmdb_base_url,
    )
    .await
    else {
        return Ok(Json(Vec::<api::RemoteSearchResult>::new()).into_response());
    };
    let name = info
        .name
        .unwrap_or_default();
    if name.is_empty() {
        return Ok(Json(Vec::<api::RemoteSearchResult>::new()).into_response());
    }
    let resp = client
        .execute(sdks::tmdb::SearchTvEndpoint {
            query: name,
            language: None,
        })
        .await
        .unwrap_or_default();
    let results: Vec<api::RemoteSearchResult> = resp
        .results
        .into_iter()
        .map(|r| {
            let mut provider_ids = std::collections::HashMap::new();
            provider_ids.insert("Tmdb".to_string(), r.id.to_string());
            api::RemoteSearchResult {
                name: Some(r.name),
                production_year: r
                    .first_air_date
                    .map(|d| d.year() as i64),
                image_url: r
                    .poster_path
                    .map(|p| format!("https://image.tmdb.org/t/p/w500{}", p)),
                search_provider_name: Some("TheMovieDb".to_string()),
                provider_ids,
                premiere_date: r
                    .first_air_date
                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                    .map(|ndt| {
                        ndt.and_utc()
                            .to_rfc3339()
                    }),
                ..Default::default()
            }
        })
        .collect();
    Ok(Json(results).into_response())
}

macro_rules! stub_search {
    ($fn_name:ident, $path:literal) => {
        #[post($path)]
        pub async fn $fn_name(
            State(_state): State<AppState>,
            _session: auth::AuthSession,
            Json(_q): Json<api::RemoteSearchQuery>,
        ) -> Result<impl IntoResponse> {
            Ok(Json(Vec::<api::RemoteSearchResult>::new()))
        }
    };
}

stub_search!(remote_search_musicalbum, "/items/remotesearch/musicalbum");
stub_search!(remote_search_musicartist, "/items/remotesearch/musicartist");
stub_search!(remote_search_musicvideo, "/items/remotesearch/musicvideo");
stub_search!(remote_search_person, "/items/remotesearch/person");
stub_search!(remote_search_boxset, "/items/remotesearch/boxset");
stub_search!(remote_search_trailer, "/items/remotesearch/trailer");
stub_search!(remote_search_book, "/items/remotesearch/book");

#[post("/items/remotesearch/apply/{itemid}")]
pub async fn remote_search_apply(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Path(item_id): Path<Uuid>,
    Json(body): Json<api::ApplySearchResultRequest>,
) -> Result<impl IntoResponse> {
    let mut media = db::Media::get_by_id(
        &state
            .ctx
            .db,
        &item_id,
    )
    .await?
    .context_not_found("item not found")?;

    if let Some(ref pids) = body.provider_ids {
        if let Some(s) = pids.get("Tmdb") {
            if let Ok(n) = s.parse::<i64>() {
                media
                    .external_ids
                    .tmdb = Some(n);
            }
        }
        if let Some(s) = pids.get("Imdb") {
            media
                .external_ids
                .imdb = db::NonEmptyString::try_new(s.clone()).ok();
        }
        if let Some(s) = pids.get("Tvdb") {
            if let Ok(n) = s.parse::<i64>() {
                media
                    .external_ids
                    .tvdb = Some(n);
            }
        }
    }

    media
        .save(
            &state
                .ctx
                .db,
        )
        .await
        .map_err(|e| e.context_internal("failed to save item"))?;

    state
        .ctx
        .addons
        .process_meta_batch(vec![media], &state.ctx, true, None)
        .await
        .map_err(|e| e.context_internal("metadata refresh failed"))?;

    Ok(StatusCode::NO_CONTENT)
}

#[remux_macros::query]
#[derive(Debug, Default)]
pub struct SubtitleSearchQuery {
    pub is_perfect_match: Option<bool>,
}

#[derive(Debug, Clone)]
pub(crate) struct CachedRemoteSubtitle {
    pub item_id: Uuid,
    pub user_id: Uuid,
    pub url: String,
    pub language: Option<String>,
    pub format: Option<String>,
    pub name: String,
}

fn extract_http_subtitle_url(raw: &str) -> std::result::Result<String, &'static str> {
    if let Ok(desc) = serde_json::from_str::<crate::stream::StreamDescriptor>(raw) {
        match desc {
            crate::stream::StreamDescriptor::Http { url, .. } => Ok(url),
            _ => Err("only http/https remote subtitles are allowed"),
        }
    } else {
        Ok(raw.to_string())
    }
}

#[get("/items/{itemid}/remotesearch/subtitles/{param}")]
pub async fn search_remote_subtitles(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path((item_id, language)): Path<(Uuid, String)>,
    Query(_q): Query<SubtitleSearchQuery>,
) -> Result<impl IntoResponse> {
    let mut media = db::Media::get_by_id(
        &state
            .ctx
            .db,
        &item_id,
    )
    .await?
    .context_not_found("item not found")?;

    if media
        .is_hidden_by_policy(
            &state
                .ctx
                .db,
            &session.user,
        )
        .await?
    {
        return Err(
            anyhow::anyhow!("item not found").context_not_found("item not found")
        );
    }

    let subs = state
        .ctx
        .addons
        .fetch_subtitles(
            &mut media,
            &crate::addons::SubtitleQuery::default(),
            &state.ctx,
            false,
            Some(
                session
                    .user
                    .id,
            ),
        )
        .await;

    let lang_two = crate::api::subtitles::lang_to_two_letter(&language)
        .unwrap_or_else(|| language.to_lowercase());

    let results: Vec<api::RemoteSubtitleInfo> = subs
        .into_iter()
        .filter(|s| {
            s.lang
                .as_deref()
                .and_then(crate::api::subtitles::lang_to_two_letter)
                .map_or(false, |two| two.eq_ignore_ascii_case(&lang_two))
        })
        .map(|s| {
            let id = Uuid::new_v4().to_string();
            let url_str = crate::api::subtitles::descriptor_to_subtitle_url(&s);
            let three_letter = lang_three_letter(
                s.lang
                    .as_deref()
                    .unwrap_or(""),
            );
            let hint = crate::api::subtitles::subtitle_path_hint(&s);
            let format = subtitle_format_from_url(hint);
            state
                .ctx
                .store
                .save(
                    crate::store_keys::remote_subtitle(&id),
                    CachedRemoteSubtitle {
                        item_id,
                        user_id: session
                            .user
                            .id,
                        url: url_str,
                        language: s
                            .lang
                            .clone()
                            .or_else(|| three_letter.clone()),
                        format: format.clone(),
                        name: s
                            .id
                            .clone(),
                    },
                    std::time::Duration::from_secs(3600),
                );
            api::RemoteSubtitleInfo {
                id,
                name: Some(s.id.clone()),
                provider_name: Some("Stremio".to_string()),
                three_letter_iso_language_name: three_letter,
                format,
                is_hash_match: Some(false),
                ai_translated: Some(false),
                machine_translated: Some(false),
            }
        })
        .collect();

    Ok(Json(results))
}

#[post("/items/{itemid}/remotesearch/subtitles/{param}")]
pub async fn download_remote_subtitle(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path((item_id, subtitle_id)): Path<(Uuid, String)>,
) -> Result<impl IntoResponse> {
    let media = db::Media::get_by_id(
        &state
            .ctx
            .db,
        &item_id,
    )
    .await?
    .context_not_found("item not found")?;

    if media
        .is_hidden_by_policy(
            &state
                .ctx
                .db,
            &session.user,
        )
        .await?
    {
        return Err(
            anyhow::anyhow!("item not found").context_not_found("item not found")
        );
    }

    let cached = state
        .ctx
        .store
        .get::<CachedRemoteSubtitle>(crate::store_keys::remote_subtitle(&subtitle_id))
        .filter(|entry| {
            entry.item_id == item_id
                && entry.user_id
                    == session
                        .user
                        .id
        })
        .context_not_found("remote subtitle not found")?;

    let http_url = extract_http_subtitle_url(&cached.url)
        .map_err(|reason| anyhow::anyhow!("{reason}").context_bad_request(reason))?;
    let allow_loopback =
        crate::api::subtitles::allow_loopback_remote_subtitles(&state.ctx);
    crate::api::subtitles::validate_remote_subtitle_url_with_dns(
        &http_url,
        allow_loopback,
    )
    .await
    .map_err(|reason| anyhow::anyhow!("{reason}").context_bad_request(reason))?;

    db::RemoteSubtitle::upsert(
        &state
            .ctx
            .db,
        item_id,
        &cached.url,
        cached
            .language
            .as_deref(),
        cached
            .format
            .as_deref(),
        &cached.name,
    )
    .await?;

    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use http::{StatusCode, header::HeaderValue};
    use serde_json::json;

    use crate::{
        db,
        integration_test::{auth_header_with_token, authenticated_server},
    };

    #[tokio::test]
    async fn test_remote_search_movie_returns_json_array() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        let resp = server
            .post("/items/remotesearch/movie")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "SearchInfo": { "Name": "Inception", "Year": 2010 }
            }))
            .await;

        resp.assert_status_ok();
        let _body: Vec<serde_json::Value> = resp.json();
    }

    #[tokio::test]
    async fn test_remote_search_series_returns_json_array() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        let resp = server
            .post("/items/remotesearch/series")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({ "SearchInfo": { "Name": "Breaking Bad" } }))
            .await;

        resp.assert_status_ok();
        let _body: Vec<serde_json::Value> = resp.json();
    }

    #[tokio::test]
    async fn test_remote_search_stub_routes_return_empty() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let routes = [
            "/items/remotesearch/musicalbum",
            "/items/remotesearch/musicartist",
            "/items/remotesearch/musicvideo",
            "/items/remotesearch/person",
            "/items/remotesearch/boxset",
            "/items/remotesearch/trailer",
            "/items/remotesearch/book",
        ];
        for route in routes {
            let resp = server
                .post(route)
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&auth).unwrap(),
                )
                .json(&json!({ "SearchInfo": { "Name": "Test" } }))
                .await;
            resp.assert_status_ok();
            let body: Vec<serde_json::Value> = resp.json();
            assert!(body.is_empty(), "route {} must return empty array", route);
        }
    }

    #[tokio::test]
    async fn test_remote_search_apply_not_found_returns_404() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let fake_id = uuid::Uuid::new_v4();

        server
            .post(&format!("/items/remotesearch/apply/{}", fake_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .expect_failure()
            .json(&json!({
                "Name": "Inception",
                "ProviderIds": { "Tmdb": "27205" }
            }))
            .await
            .assert_status(StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_remote_search_apply_updates_external_ids() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let now = Utc::now().naive_utc();

        let mut media = db::Media {
            title: "Inception".to_string(),
            kind: db::MediaKind::Stream,
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        media
            .save(
                &guard
                    .0
                    .db,
            )
            .await
            .unwrap();
        let media_id = media.id;

        let resp = server
            .post(&format!("/items/remotesearch/apply/{}", media_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "Name": "Inception",
                "ProviderIds": { "Tmdb": "27205", "Imdb": "tt1375666" }
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);

        let updated = db::Media::get_by_id(
            &guard
                .0
                .db,
            &media_id,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            updated
                .external_ids
                .tmdb,
            Some(27205)
        );
        assert_eq!(
            updated
                .external_ids
                .imdb
                .as_ref()
                .map(|s| s.as_str()),
            Some("tt1375666")
        );
    }

    #[tokio::test]
    async fn test_subtitle_search_item_not_found() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let fake_id = uuid::Uuid::new_v4();

        server
            .get(&format!("/items/{}/remotesearch/subtitles/en", fake_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_subtitle_search_no_addons_returns_empty() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let now = Utc::now().naive_utc();

        let mut media = db::Media {
            title: "Test Movie".to_string(),
            kind: db::MediaKind::Stream,
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        media
            .save(
                &guard
                    .0
                    .db,
            )
            .await
            .unwrap();

        let resp = server
            .get(&format!("/items/{}/remotesearch/subtitles/en", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status_ok();
        let body: Vec<serde_json::Value> = resp.json();
        assert!(
            body.is_empty(),
            "no addons configured → must return empty array"
        );
    }

    #[test]
    fn validate_remote_subtitle_url_rejects_ssrf_and_allows_public() {
        use crate::api::subtitles::validate_remote_subtitle_url;

        for bad in [
            "file:///etc/passwd",
            "data:text/plain,hello",
            "ftp://subs.example.com/en.srt",
            "http://user:pass@subs.example.com/en.srt",
            "http://127.0.0.1/en.srt",
            "http://169.254.169.254/latest/meta-data",
            "http://10.0.0.1/en.srt",
            "http://192.168.1.10/en.srt",
            "http://172.16.0.5/en.srt",
            "http://[::1]/en.srt",
            "http://[::ffff:127.0.0.1]/en.srt",
            "http://localhost/en.srt",
        ] {
            assert!(
                validate_remote_subtitle_url(bad).is_err(),
                "expected URL to be rejected: {bad}"
            );
        }

        assert!(
            validate_remote_subtitle_url("https://subs.example.com/en.srt").is_ok()
        );
    }

    #[tokio::test]
    async fn test_subtitle_download_unknown_wrong_item_or_other_user_returns_404() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;
        let now = Utc::now().naive_utc();
        let owner_id: uuid::Uuid = sqlx::query_scalar("SELECT id FROM users LIMIT 1")
            .fetch_one(&ctx.db)
            .await
            .unwrap();

        let mut movie_a = db::Media {
            title: "Sub Movie A".to_string(),
            kind: db::MediaKind::Movie,
            external_ids: db::ExternalIds {
                imdb: Some(db::NonEmptyString::try_new("tt1110001").unwrap()),
                ..Default::default()
            },
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        movie_a
            .save(&ctx.db)
            .await
            .unwrap();
        let mut movie_b = db::Media {
            title: "Sub Movie B".to_string(),
            kind: db::MediaKind::Movie,
            external_ids: db::ExternalIds {
                imdb: Some(db::NonEmptyString::try_new("tt1110002").unwrap()),
                ..Default::default()
            },
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        movie_b
            .save(&ctx.db)
            .await
            .unwrap();
        let unknown_sub_id = uuid::Uuid::new_v4();

        server
            .post(&format!(
                "/items/{}/remotesearch/subtitles/{unknown_sub_id}",
                movie_a.id
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);

        let sub_id = uuid::Uuid::new_v4().to_string();
        ctx.store
            .save(
                crate::store_keys::remote_subtitle(&sub_id),
                super::CachedRemoteSubtitle {
                    item_id: movie_a.id,
                    user_id: owner_id,
                    url: "https://subs.example.com/en.srt".to_string(),
                    language: Some("eng".to_string()),
                    format: Some("srt".to_string()),
                    name: "English Sub".to_string(),
                },
                std::time::Duration::from_secs(3600),
            );

        // Cross-item attachment must be rejected with 404.
        server
            .post(&format!(
                "/items/{}/remotesearch/subtitles/{sub_id}",
                movie_b.id
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);

        // A second user cannot replay the first user's cached subtitle ID.
        let other_sub_id = uuid::Uuid::new_v4().to_string();
        ctx.store
            .save(
                crate::store_keys::remote_subtitle(&other_sub_id),
                super::CachedRemoteSubtitle {
                    item_id: movie_a.id,
                    user_id: uuid::Uuid::new_v4(),
                    url: "https://subs.example.com/other.srt".to_string(),
                    language: Some("eng".to_string()),
                    format: Some("srt".to_string()),
                    name: "Other User Sub".to_string(),
                },
                std::time::Duration::from_secs(3600),
            );
        server
            .post(&format!(
                "/items/{}/remotesearch/subtitles/{other_sub_id}",
                movie_a.id
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);

        // Disallowed loopback URL must be rejected with 400.
        let ssrf_sub_id = uuid::Uuid::new_v4().to_string();
        ctx.store
            .save(
                crate::store_keys::remote_subtitle(&ssrf_sub_id),
                super::CachedRemoteSubtitle {
                    item_id: movie_a.id,
                    user_id: owner_id,
                    url: "http://127.0.0.1/secret.srt".to_string(),
                    language: Some("eng".to_string()),
                    format: Some("srt".to_string()),
                    name: "SSRF Sub".to_string(),
                },
                std::time::Duration::from_secs(3600),
            );
        server
            .post(&format!(
                "/items/{}/remotesearch/subtitles/{ssrf_sub_id}",
                movie_a.id
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .expect_failure()
            .await
            .assert_status(StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_subtitle_download_persists_deduplicates_and_appears_in_playback_info()
    {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;
        let now = Utc::now().naive_utc();

        let mock_sub_server = httpmock::MockServer::start();
        let srt_body = "1\n00:00:01,000 --> 00:00:03,000\nHello Remux\n";
        let sub_mock = mock_sub_server.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/subs/movie-en.srt");
            then.status(200)
                .header("content-type", "text/plain")
                .body(srt_body);
        });
        let sub_url = mock_sub_server.url("/subs/movie-en.srt");

        let mut movie = db::Media {
            title: "Subtitle Test Movie".to_string(),
            kind: db::MediaKind::Movie,
            external_ids: db::ExternalIds {
                imdb: Some(db::NonEmptyString::try_new("tt9988776").unwrap()),
                ..Default::default()
            },
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        movie
            .save(&ctx.db)
            .await
            .unwrap();
        sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
            .bind(now)
            .bind(movie.id)
            .execute(&ctx.db)
            .await
            .unwrap();

        let mut stream = db::Media {
            title: "SubtitleTestMovie.2026.1080p.mkv".to_string(),
            kind: db::MediaKind::Stream,
            parent_id: Some(movie.id),
            idx: Some(0),
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    "SubtitleTestMovie.2026.1080p.mkv".into(),
                ),
                filename: Some("SubtitleTestMovie.2026.1080p.mkv".to_string()),
                ..Default::default()
            }),
            probe_data: Some(crate::api::MediaSourceInfo {
                container: Some(remux_sdks::remux::VideoContainer::Mkv),
                bitrate: Some(5_000_000),
                run_time_ticks: Some(600_000_000),
                media_streams: vec![crate::api::MediaStream {
                    codec: Some("h264".to_string()),
                    type_: crate::api::MediaStreamType::Video,
                    index: 0,
                    width: Some(1920),
                    height: Some(1080),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        stream
            .save(&ctx.db)
            .await
            .unwrap();

        let user_id: uuid::Uuid = sqlx::query_scalar("SELECT id FROM users LIMIT 1")
            .fetch_one(&ctx.db)
            .await
            .unwrap();
        ctx.store
            .save(
                crate::api::subtitles::TEST_ALLOW_LOOPBACK_SUBTITLES_KEY,
                true,
                std::time::Duration::from_secs(3600),
            );

        let sub_id = uuid::Uuid::new_v4().to_string();
        let descriptor_json =
            serde_json::to_string(&crate::stream::StreamDescriptor::Http {
                url: sub_url,
                request_headers: Default::default(),
                response_headers: Default::default(),
            })
            .unwrap();
        ctx.store
            .save(
                crate::store_keys::remote_subtitle(&sub_id),
                super::CachedRemoteSubtitle {
                    item_id: movie.id,
                    user_id,
                    url: descriptor_json,
                    language: Some("eng".to_string()),
                    format: Some("srt".to_string()),
                    name: "English Remote".to_string(),
                },
                std::time::Duration::from_secs(3600),
            );

        // Download twice — second call must deduplicate cleanly.
        for _ in 0..2 {
            server
                .post(&format!(
                    "/items/{}/remotesearch/subtitles/{}",
                    movie.id, sub_id
                ))
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&auth).unwrap(),
                )
                .await
                .assert_status(StatusCode::NO_CONTENT);
        }

        let persisted = db::RemoteSubtitle::list_for_item(&ctx.db, movie.id)
            .await
            .unwrap();
        assert_eq!(persisted.len(), 1, "duplicate download must deduplicate");

        let playback: serde_json::Value = server
            .post(&format!("/items/{}/playbackinfo", movie.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await
            .json();

        let streams = playback["MediaSources"][0]["MediaStreams"]
            .as_array()
            .expect("MediaStreams array");
        let ext_subs: Vec<&serde_json::Value> = streams
            .iter()
            .filter(|s| s["Type"] == "Subtitle" && s["IsExternal"] == true)
            .collect();
        assert_eq!(
            ext_subs.len(),
            1,
            "expected exactly 1 persisted external subtitle: {streams:?}"
        );
        assert_eq!(ext_subs[0]["Language"], "eng");
        assert_eq!(ext_subs[0]["Codec"], "subrip");
        let delivery_url = ext_subs[0]["DeliveryUrl"]
            .as_str()
            .expect("DeliveryUrl must be set");

        let sub_resp = server
            .get(delivery_url)
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;
        sub_resp.assert_status_ok();
        let vtt = sub_resp.text();
        assert!(vtt.contains("WEBVTT"), "expected WEBVTT output: {vtt}");
        assert!(vtt.contains("Hello Remux"), "expected subtitle text: {vtt}");
        sub_mock.assert();
    }
}
