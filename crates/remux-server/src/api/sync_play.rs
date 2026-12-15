use axum::{Json, extract::State, response::IntoResponse};
use axum_anyhow::ApiResult as Result;
use chrono::{DateTime, Utc};
use http::StatusCode;
use remux_macros::{get, post};
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    AppState, IntoApiError,
    db::auth,
    services::sync_play::{SyncPlayCommandKind, SyncPlayError, session_key},
};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct NewGroupRequest {
    #[serde(alias = "groupName")]
    pub group_name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct JoinGroupRequest {
    #[serde(alias = "groupId", with = "remux_utils::uuid_serde")]
    pub group_id: Uuid,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ReadyRequest {
    #[serde(default, alias = "when")]
    pub when: Option<DateTime<Utc>>,
    #[serde(default, alias = "positionTicks")]
    pub position_ticks: i64,
    #[serde(default, alias = "isPlaying")]
    pub is_playing: bool,
    #[serde(
        default,
        alias = "playlistItemId",
        with = "remux_utils::uuid_serde::opt"
    )]
    pub playlist_item_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct SeekRequest {
    #[serde(alias = "positionTicks")]
    pub position_ticks: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct SetNewQueueRequest {
    #[serde(default, alias = "playingQueue", with = "remux_utils::uuid_serde::vec")]
    pub playing_queue: Vec<Uuid>,
    #[serde(default, alias = "playingItemPosition")]
    pub playing_item_position: usize,
    #[serde(default, alias = "startPositionTicks")]
    pub start_position_ticks: i64,
}

fn map_sync_play_err(err: SyncPlayError) -> axum_anyhow::ApiError {
    match err {
        SyncPlayError::InvalidGroupName => anyhow::anyhow!("invalid group name")
            .context_bad_request("invalid group name"),
        SyncPlayError::GroupNotFound => {
            anyhow::anyhow!("group not found").context_not_found("group not found")
        }
        SyncPlayError::NotInGroup => anyhow::anyhow!("user is not in a SyncPlay group")
            .context_not_found("user is not in a SyncPlay group"),
    }
}

fn caller_session_key(session: &auth::AuthSession) -> String {
    session_key(
        session
            .user
            .id,
        &session
            .device
            .id,
    )
}

#[get("/syncplay/list")]
pub async fn syncplay_list(
    State(state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let groups = state
        .ctx
        .sync_play
        .list_groups(Some(
            &state
                .ctx
                .ws_tx,
        ));
    Ok(Json(groups))
}

#[post("/syncplay/new")]
pub async fn syncplay_new(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(body): Json<NewGroupRequest>,
) -> Result<impl IntoResponse> {
    let key = caller_session_key(&session);
    let group = state
        .ctx
        .sync_play
        .create_group(
            key,
            session
                .user
                .id,
            session
                .user
                .username
                .clone(),
            &body.group_name,
            Some(
                &state
                    .ctx
                    .ws_tx,
            ),
        )
        .map_err(map_sync_play_err)?;

    Ok(Json(group))
}

#[post("/syncplay/join")]
pub async fn syncplay_join(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(body): Json<JoinGroupRequest>,
) -> Result<impl IntoResponse> {
    let key = caller_session_key(&session);
    state
        .ctx
        .sync_play
        .join_group(
            key,
            session
                .user
                .id,
            session
                .user
                .username
                .clone(),
            body.group_id,
            Some(
                &state
                    .ctx
                    .ws_tx,
            ),
        )
        .map_err(map_sync_play_err)?;

    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/leave")]
pub async fn syncplay_leave(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let key = caller_session_key(&session);
    state
        .ctx
        .sync_play
        .leave_group(
            &key,
            Some(
                &state
                    .ctx
                    .ws_tx,
            ),
        );
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/setnewqueue")]
pub async fn syncplay_set_new_queue(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(body): Json<SetNewQueueRequest>,
) -> Result<impl IntoResponse> {
    let key = caller_session_key(&session);
    state
        .ctx
        .sync_play
        .set_new_queue(
            &key,
            body.playing_queue,
            body.playing_item_position,
            body.start_position_ticks,
            Some(
                &state
                    .ctx
                    .ws_tx,
            ),
        )
        .map_err(map_sync_play_err)?;
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/ready")]
pub async fn syncplay_ready(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(body): Json<ReadyRequest>,
) -> Result<impl IntoResponse> {
    let _ = (
        body.when,
        body.position_ticks,
        body.is_playing,
        body.playlist_item_id,
    );
    let key = caller_session_key(&session);
    state
        .ctx
        .sync_play
        .set_ready(
            &key,
            Some(
                &state
                    .ctx
                    .ws_tx,
            ),
        );
    Ok(StatusCode::NO_CONTENT)
}

async fn handle_command(
    state: &AppState,
    session: &auth::AuthSession,
    cmd: SyncPlayCommandKind,
) -> Result<StatusCode> {
    let key = caller_session_key(session);
    state
        .ctx
        .sync_play
        .command(
            &key,
            cmd,
            Some(
                &state
                    .ctx
                    .ws_tx,
            ),
        )
        .map_err(map_sync_play_err)?;
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/unpause")]
pub async fn syncplay_unpause(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    handle_command(&state, &session, SyncPlayCommandKind::Unpause).await
}

#[post("/syncplay/pause")]
pub async fn syncplay_pause(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    handle_command(&state, &session, SyncPlayCommandKind::Pause).await
}

#[post("/syncplay/seek")]
pub async fn syncplay_seek(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(body): Json<SeekRequest>,
) -> Result<impl IntoResponse> {
    handle_command(
        &state,
        &session,
        SyncPlayCommandKind::Seek {
            position_ticks: body.position_ticks,
        },
    )
    .await
}

#[post("/syncplay/stop")]
pub async fn syncplay_stop(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    handle_command(&state, &session, SyncPlayCommandKind::Stop).await
}

#[cfg(test)]
mod tests {
    use http::{StatusCode, header::HeaderValue};
    use serde_json::json;
    use uuid::Uuid;

    use crate::integration_test::{auth_header_with_token, authenticated_server};

    #[tokio::test]
    async fn syncplay_full_room_flow() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();

        // New
        let created: serde_json::Value = server
            .post("/syncplay/new")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({ "GroupName": "Watch Party" }))
            .await
            .json();
        assert_eq!(created["GroupName"], "Watch Party");
        assert_eq!(created["State"], "Idle");
        let group_id = created["GroupId"]
            .as_str()
            .expect("GroupId string")
            .to_string();

        // List
        let listed: Vec<serde_json::Value> = server
            .get("/syncplay/list")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .await
            .json();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0]["GroupId"], group_id);

        // SetNewQueue (also verifies camelCase alias support)
        let queue_item = Uuid::new_v4()
            .simple()
            .to_string();
        server
            .post("/syncplay/setnewqueue")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({
                "playingQueue": [queue_item],
                "playingItemPosition": 0,
                "startPositionTicks": 50_000_000,
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // Join
        server
            .post("/syncplay/join")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({ "groupId": group_id }))
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // Ready (with Uuid::nil() must not clobber authoritative queue)
        server
            .post("/syncplay/ready")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({
                "positionTicks": 0,
                "isPlaying": false,
                "playlistItemId": Uuid::nil().simple().to_string(),
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // Pause
        server
            .post("/syncplay/pause")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // Unpause
        server
            .post("/syncplay/unpause")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // Seek (camelCase alias)
        server
            .post("/syncplay/seek")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({ "positionTicks": 123_000_000 }))
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // Leave
        server
            .post("/syncplay/leave")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // List empty
        let empty: Vec<serde_json::Value> = server
            .get("/syncplay/list")
            .add_header(http::header::AUTHORIZATION, auth)
            .await
            .json();
        assert!(empty.is_empty());
    }

    #[tokio::test]
    async fn syncplay_error_cases() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();

        // Invalid group name -> 400
        server
            .post("/syncplay/new")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({ "GroupName": "   " }))
            .expect_failure()
            .await
            .assert_status(StatusCode::BAD_REQUEST);

        server
            .post("/syncplay/new")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({ "groupName": "bad\x07name" }))
            .expect_failure()
            .await
            .assert_status(StatusCode::BAD_REQUEST);

        // Unknown group -> 404
        server
            .post("/syncplay/join")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({ "GroupId": Uuid::new_v4().simple().to_string() }))
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);

        // Non-member commands -> 404
        server
            .post("/syncplay/pause")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);

        server
            .post("/syncplay/unpause")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);

        server
            .post("/syncplay/seek")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({ "PositionTicks": 1000 }))
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);

        server
            .post("/syncplay/setnewqueue")
            .add_header(http::header::AUTHORIZATION, auth)
            .json(&json!({ "PlayingQueue": [Uuid::new_v4().simple().to_string()] }))
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);
    }
}
