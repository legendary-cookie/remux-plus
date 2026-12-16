//! Remux Plus: per-user watch history, viewing stats and personalised
//! recommendations, all computed from `user_media_state`, `media` and
//! `media_tags`.
//!
//! Every endpoint takes the target user in the path and only serves the
//! session user themselves or an admin (`ensure_self_or_admin`), so one user
//! can never read another's viewing data.
//!
//! Storage notes: `user_media_state.user_id` / `media_id`, `media.id` and
//! `media_tags.media_id` all hold 16-byte UUID BLOBs (that is what sqlx writes
//! for a bound `Uuid`), so ids are always bound as `Uuid` and joined directly.
//! `playback_position` and `media.runtime` are both in seconds.

use std::collections::{HashMap, HashSet};

use axum::{
    Json,
    extract::{Path, State},
    response::IntoResponse,
};
use axum_extra::extract::Query;
use chrono::{Duration, NaiveDate, Utc};
use remux_macros::get;
use serde::{Deserialize, Serialize};
use sqlx::{QueryBuilder, Sqlite, SqlitePool};
use strum_macros::{Display, EnumString};
use uuid::Uuid;

use crate::{
    AppState, IntoApiError,
    db::{self, auth},
};
use axum_anyhow::ApiResult as Result;

type DbResult<T> = std::result::Result<T, sqlx::Error>;

const HISTORY_DEFAULT_LIMIT: i64 = 50;
const HISTORY_MAX_LIMIT: i64 = 200;
const RECOMMENDATIONS_DEFAULT_LIMIT: i64 = 20;
const RECOMMENDATIONS_MAX_LIMIT: i64 = 50;
/// Upper bound for `days` so `datetime('now', '-N days')` stays a valid date.
const STATS_MAX_DAYS: u32 = 36_500;
const TOP_GENRES: usize = 8;
const TOP_SHOWS: usize = 6;
const ACTIVITY_DAYS: i64 = 14;
const PROFILE_GENRES: usize = 8;
/// How many unwatched candidates are scored per request.
const CANDIDATE_POOL: i64 = 1000;
/// Tag prefixes that are bookkeeping, not genres.
const INTERNAL_TAG_PREFIXES: [&str; 3] = ["provider:", "addon:", "catalog:"];

/// A row counts as "watched" once the user has any play signal on it.
const WATCHED_PREDICATE: &str = "(ums.play_count > 0 OR ums.playback_position > 0 \
     OR ums.last_played_at IS NOT NULL OR ums.played_at IS NOT NULL)";
/// Kinds a user can actually play and so appear in history and stats.
const PLAYABLE_KINDS: &str = "('movie', 'episode', 'track')";

// ---------------------------------------------------------------------------
// Auth
// ---------------------------------------------------------------------------

/// Allows the session user to read `path_user_id`'s data only when it is
/// their own or they are an admin. Anything else is a 403.
pub(crate) fn ensure_self_or_admin(
    session_user_id: Uuid,
    session_is_admin: bool,
    path_user_id: Uuid,
) -> Result<()> {
    if session_user_id == path_user_id || session_is_admin {
        Ok(())
    } else {
        Err(anyhow::anyhow!("Forbidden")
            .context_forbidden("you can only access your own viewing data"))
    }
}

fn authorize(session: &auth::AuthSession, path_user_id: Uuid) -> Result<()> {
    ensure_self_or_admin(
        session
            .user
            .id,
        session
            .user
            .is_admin,
        path_user_id,
    )
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

/// Genre-ish tags only: provider/addon/catalog bookkeeping tags are dropped.
fn is_internal_tag(tag: &str) -> bool {
    let tag = tag.trim();
    tag.is_empty()
        || INTERNAL_TAG_PREFIXES
            .iter()
            .any(|p| {
                tag.get(..p.len())
                    .is_some_and(|head| head.eq_ignore_ascii_case(p))
            })
}

/// Seconds of watching one item represents: every completed play counts its
/// full runtime, plus the in-progress position clamped to the runtime. NULL
/// or negative inputs count as zero.
fn item_watch_seconds(play_count: i64, position: i64, runtime: Option<i64>) -> u64 {
    let runtime = runtime
        .unwrap_or(0)
        .max(0) as u64;
    let plays = play_count.max(0) as u64;
    let position = (position.max(0) as u64).min(runtime);
    plays
        .saturating_mul(runtime)
        .saturating_add(position)
}

/// Current and longest run of consecutive days.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Streaks {
    pub current: u32,
    pub longest: u32,
}

/// Streaks over a set of activity days. `days` may be unsorted and contain
/// duplicates; days after `today` are ignored. The current streak is the run
/// ending today, or yesterday (the day is not over yet), else 0.
pub(crate) fn compute_streaks(days: &[NaiveDate], today: NaiveDate) -> Streaks {
    let mut days: Vec<NaiveDate> = days
        .iter()
        .copied()
        .filter(|d| *d <= today)
        .collect();
    days.sort_unstable();
    days.dedup();

    let mut longest = 0u32;
    let mut run = 0u32;
    let mut prev: Option<NaiveDate> = None;
    for day in &days {
        run = match prev {
            Some(p) if p.succ_opt() == Some(*day) => run + 1,
            _ => 1,
        };
        longest = longest.max(run);
        prev = Some(*day);
    }

    let current = match days.last() {
        Some(last) if *last == today || last.succ_opt() == Some(today) => run,
        _ => 0,
    };
    Streaks { current, longest }
}

fn clamp_limit(requested: Option<i64>, default: i64, max: i64) -> i64 {
    requested
        .unwrap_or(default)
        .clamp(1, max)
}

// ---------------------------------------------------------------------------
// History
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Display, EnumString)]
#[serde(rename_all = "lowercase")]
#[strum(serialize_all = "lowercase")]
pub enum HistoryKind {
    Movie,
    Episode,
    Track,
    All,
}

impl HistoryKind {
    /// The single `media.kind` to filter on, or `None` for every playable kind.
    fn media_kind(self) -> Option<db::MediaKind> {
        match self {
            Self::Movie => Some(db::MediaKind::Movie),
            Self::Episode => Some(db::MediaKind::Episode),
            Self::Track => Some(db::MediaKind::Track),
            Self::All => None,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct HistoryQuery {
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    pub kind: Option<HistoryKind>,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
#[serde(rename_all = "PascalCase")]
pub struct HistoryItem {
    pub id: Uuid,
    pub title: String,
    pub kind: db::MediaKind,
    pub series_id: Option<Uuid>,
    pub series_name: Option<String>,
    pub season_number: Option<i64>,
    pub episode_number: Option<i64>,
    pub year: Option<i64>,
    pub runtime_seconds: Option<i64>,
    pub playback_position_seconds: i64,
    #[sqlx(skip)]
    pub progress_percent: f64,
    pub play_count: i64,
    #[sqlx(skip)]
    pub completed: bool,
    pub favorite: bool,
    pub last_played_at: Option<String>,
}

impl HistoryItem {
    /// Fills the fields derived from the stored position / play count.
    /// Completed means watched through at least once and not part-way into a
    /// rewatch; progress is then 100.
    fn finish(mut self) -> Self {
        self.completed = self.play_count > 0 && self.playback_position_seconds <= 0;
        self.progress_percent = if self.completed {
            100.0
        } else {
            match self.runtime_seconds {
                Some(rt) if rt > 0 => {
                    let pct = self
                        .playback_position_seconds
                        .max(0) as f64
                        / rt as f64
                        * 100.0;
                    (pct.clamp(0.0, 100.0) * 10.0).round() / 10.0
                }
                _ => 0.0,
            }
        };
        self
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct HistoryResponse {
    pub total_count: i64,
    pub items: Vec<HistoryItem>,
}

async fn query_history(
    db: &SqlitePool,
    user_id: Uuid,
    kind: Option<HistoryKind>,
    limit: i64,
    offset: i64,
) -> DbResult<HistoryResponse> {
    let kind_filter = kind
        .and_then(HistoryKind::media_kind)
        .map(|k| k.to_string());

    let from_where = format!(
        "FROM user_media_state ums \
         JOIN media m ON m.id = ums.media_id \
         LEFT JOIN media s ON s.id = m.grandparent_id AND m.kind = 'episode' \
         WHERE ums.user_id = ?1 AND m.kind IN {PLAYABLE_KINDS} \
         AND (?2 IS NULL OR m.kind = ?2) AND {WATCHED_PREDICATE}"
    );

    let total_count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) {from_where}"))
        .bind(user_id)
        .bind(&kind_filter)
        .fetch_one(db)
        .await?;

    let items: Vec<HistoryItem> = sqlx::query_as(&format!(
        "SELECT m.id AS id, m.title AS title, m.kind AS kind, \
                CASE WHEN m.kind = 'episode' THEN m.grandparent_id END AS series_id, \
                s.title AS series_name, \
                CASE WHEN m.kind = 'episode' THEN m.parent_idx END AS season_number, \
                CASE WHEN m.kind = 'episode' THEN m.idx END AS episode_number, \
                CAST(strftime('%Y', m.released_at) AS INTEGER) AS year, \
                m.runtime AS runtime_seconds, \
                ums.playback_position AS playback_position_seconds, \
                ums.play_count AS play_count, \
                ums.favorite AS favorite, \
                strftime('%Y-%m-%dT%H:%M:%SZ', COALESCE(ums.last_played_at, ums.played_at)) \
                    AS last_played_at \
         {from_where} \
         ORDER BY COALESCE(ums.last_played_at, ums.played_at) DESC, m.id \
         LIMIT ?3 OFFSET ?4"
    ))
    .bind(user_id)
    .bind(&kind_filter)
    .bind(limit)
    .bind(offset)
    .fetch_all(db)
    .await?;

    Ok(HistoryResponse {
        total_count,
        items: items
            .into_iter()
            .map(HistoryItem::finish)
            .collect(),
    })
}

/// The user's watch history, most recently played first.
#[get("/remux/users/{user_id}/history")]
pub async fn remux_user_history(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    Query(q): Query<HistoryQuery>,
) -> Result<impl IntoResponse> {
    authorize(&session, user_id)?;
    let limit = clamp_limit(q.limit, HISTORY_DEFAULT_LIMIT, HISTORY_MAX_LIMIT);
    let offset = q
        .offset
        .unwrap_or(0)
        .max(0);
    let resp = query_history(
        &state
            .ctx
            .db,
        user_id,
        q.kind,
        limit,
        offset,
    )
    .await?;
    Ok(Json(resp))
}

// ---------------------------------------------------------------------------
// Stats
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct StatsQuery {
    /// `0` or absent: all time; otherwise only items last played within the
    /// last `days` days.
    pub days: Option<u32>,
}

#[derive(Debug, Serialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct GenreStat {
    pub name: String,
    pub count: i64,
    pub watch_seconds: u64,
}

#[derive(Debug, Serialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct ShowStat {
    pub id: Uuid,
    pub title: String,
    pub episodes_watched: i64,
    pub watch_seconds: u64,
}

#[derive(Debug, Serialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct DayActivity {
    pub date: String,
    pub items_count: i64,
    pub watch_minutes: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct StatsResponse {
    pub total_watch_seconds: u64,
    pub movies_watched: i64,
    pub episodes_watched: i64,
    pub tracks_played: i64,
    pub total_plays: i64,
    pub in_progress_count: i64,
    pub favorites_count: i64,
    pub current_streak_days: u32,
    pub longest_streak_days: u32,
    pub top_genres: Vec<GenreStat>,
    pub most_watched_shows: Vec<ShowStat>,
    pub activity_by_day: Vec<DayActivity>,
}

#[derive(Debug, sqlx::FromRow)]
struct StatRow {
    kind: db::MediaKind,
    runtime: Option<i64>,
    play_count: i64,
    playback_position: i64,
    series_id: Option<Uuid>,
    series_title: Option<String>,
    day: Option<String>,
}

#[derive(Debug, sqlx::FromRow)]
struct TagRow {
    tag: String,
    media_id: Uuid,
    runtime: Option<i64>,
    play_count: i64,
    playback_position: i64,
}

/// `datetime('now', ?2)` modifier for the window, `None` for all time.
fn window_modifier(days: Option<u32>) -> Option<String> {
    days.filter(|d| *d > 0)
        .map(|d| format!("-{} days", d.min(STATS_MAX_DAYS)))
}

const STATS_WINDOW: &str = "(?2 IS NULL OR COALESCE(ums.last_played_at, ums.played_at) \
     >= datetime('now', ?2))";

async fn compute_stats(
    db: &SqlitePool,
    user_id: Uuid,
    days: Option<u32>,
    today: NaiveDate,
) -> DbResult<StatsResponse> {
    let modifier = window_modifier(days);
    let where_clause = format!(
        "WHERE ums.user_id = ?1 AND m.kind IN {PLAYABLE_KINDS} \
         AND {WATCHED_PREDICATE} AND {STATS_WINDOW}"
    );

    let rows: Vec<StatRow> = sqlx::query_as(&format!(
        "SELECT m.kind AS kind, m.runtime AS runtime, \
                ums.play_count AS play_count, \
                ums.playback_position AS playback_position, \
                CASE WHEN m.kind = 'episode' THEN m.grandparent_id END AS series_id, \
                s.title AS series_title, \
                date(COALESCE(ums.last_played_at, ums.played_at)) AS day \
         FROM user_media_state ums \
         JOIN media m ON m.id = ums.media_id \
         LEFT JOIN media s ON s.id = m.grandparent_id AND m.kind = 'episode' \
         {where_clause}"
    ))
    .bind(user_id)
    .bind(&modifier)
    .fetch_all(db)
    .await?;

    // Genre tags live on the item itself or, for episodes, on the series.
    let tag_rows: Vec<TagRow> = sqlx::query_as(&format!(
        "SELECT mt.tag AS tag, m.id AS media_id, m.runtime AS runtime, \
                ums.play_count AS play_count, \
                ums.playback_position AS playback_position \
         FROM user_media_state ums \
         JOIN media m ON m.id = ums.media_id \
         JOIN media_tags mt ON (mt.media_id = m.id \
              OR (m.kind = 'episode' AND mt.media_id = m.grandparent_id)) \
         {where_clause}"
    ))
    .bind(user_id)
    .bind(&modifier)
    .fetch_all(db)
    .await?;

    let favorites_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM user_media_state ums \
         JOIN media m ON m.id = ums.media_id \
         WHERE ums.user_id = ?1 AND ums.favorite = 1",
    )
    .bind(user_id)
    .fetch_one(db)
    .await?;

    Ok(build_stats(&rows, &tag_rows, favorites_count, today))
}

fn build_stats(
    rows: &[StatRow],
    tag_rows: &[TagRow],
    favorites_count: i64,
    today: NaiveDate,
) -> StatsResponse {
    let mut total_watch_seconds = 0u64;
    let (mut movies, mut episodes, mut tracks) = (0i64, 0i64, 0i64);
    let mut total_plays = 0i64;
    let mut in_progress = 0i64;
    let mut shows: HashMap<Uuid, ShowStat> = HashMap::new();
    let mut by_day: HashMap<NaiveDate, (i64, u64)> = HashMap::new();
    let mut active_days: Vec<NaiveDate> = Vec::new();

    for row in rows {
        let seconds =
            item_watch_seconds(row.play_count, row.playback_position, row.runtime);
        total_watch_seconds = total_watch_seconds.saturating_add(seconds);
        let played = row.play_count > 0;
        total_plays = total_plays.saturating_add(
            row.play_count
                .max(0),
        );

        match row.kind {
            db::MediaKind::Movie => movies += i64::from(played),
            db::MediaKind::Episode => episodes += i64::from(played),
            db::MediaKind::Track => tracks += i64::from(played),
            _ => {}
        }
        if row.playback_position > 0
            && matches!(row.kind, db::MediaKind::Movie | db::MediaKind::Episode)
        {
            in_progress += 1;
        }

        if let (db::MediaKind::Episode, Some(series_id)) = (&row.kind, row.series_id) {
            let show = shows
                .entry(series_id)
                .or_insert_with(|| ShowStat {
                    id: series_id,
                    title: row
                        .series_title
                        .clone()
                        .unwrap_or_else(|| "Unknown series".to_string()),
                    episodes_watched: 0,
                    watch_seconds: 0,
                });
            show.episodes_watched += i64::from(played);
            show.watch_seconds = show
                .watch_seconds
                .saturating_add(seconds);
        }

        if let Some(day) = row
            .day
            .as_deref()
            .and_then(|d| NaiveDate::parse_from_str(d, "%Y-%m-%d").ok())
        {
            active_days.push(day);
            let entry = by_day
                .entry(day)
                .or_insert((0, 0));
            entry.0 += 1;
            entry.1 = entry
                .1
                .saturating_add(seconds);
        }
    }

    let streaks = compute_streaks(&active_days, today);

    // Genres: each item counts once per tag, however many times the tag
    // reaches it (own tag and series tag, or case variants).
    struct GenreAgg {
        name: String,
        items: HashSet<Uuid>,
        seconds: u64,
    }
    let mut genres: HashMap<String, GenreAgg> = HashMap::new();
    for t in tag_rows {
        if is_internal_tag(&t.tag) {
            continue;
        }
        let name = t
            .tag
            .trim();
        let agg = genres
            .entry(name.to_lowercase())
            .or_insert_with(|| GenreAgg {
                name: name.to_string(),
                items: HashSet::new(),
                seconds: 0,
            });
        if agg
            .items
            .insert(t.media_id)
        {
            agg.seconds = agg
                .seconds
                .saturating_add(item_watch_seconds(
                    t.play_count,
                    t.playback_position,
                    t.runtime,
                ));
        }
    }
    let mut top_genres: Vec<GenreStat> = genres
        .into_values()
        .map(|g| GenreStat {
            name: g.name,
            count: g
                .items
                .len() as i64,
            watch_seconds: g.seconds,
        })
        .collect();
    top_genres.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then(
                b.watch_seconds
                    .cmp(&a.watch_seconds),
            )
            .then_with(|| {
                a.name
                    .to_lowercase()
                    .cmp(
                        &b.name
                            .to_lowercase(),
                    )
            })
    });
    top_genres.truncate(TOP_GENRES);

    let mut most_watched_shows: Vec<ShowStat> = shows
        .into_values()
        .filter(|s| s.episodes_watched > 0)
        .collect();
    most_watched_shows.sort_by(|a, b| {
        b.episodes_watched
            .cmp(&a.episodes_watched)
            .then(
                b.watch_seconds
                    .cmp(&a.watch_seconds),
            )
            .then_with(|| {
                a.title
                    .cmp(&b.title)
            })
    });
    most_watched_shows.truncate(TOP_SHOWS);

    let activity_by_day = (0..ACTIVITY_DAYS)
        .rev()
        .map(|ago| {
            let date = today - Duration::days(ago);
            let (items_count, seconds) = by_day
                .get(&date)
                .copied()
                .unwrap_or((0, 0));
            DayActivity {
                date: date
                    .format("%Y-%m-%d")
                    .to_string(),
                items_count,
                watch_minutes: seconds / 60,
            }
        })
        .collect();

    StatsResponse {
        total_watch_seconds,
        movies_watched: movies,
        episodes_watched: episodes,
        tracks_played: tracks,
        total_plays,
        in_progress_count: in_progress,
        favorites_count,
        current_streak_days: streaks.current,
        longest_streak_days: streaks.longest,
        top_genres,
        most_watched_shows,
        activity_by_day,
    }
}

/// Viewing statistics. `days` limits them to items last played in that window;
/// favorites are always all-time and the 14-day activity strip only shows
/// what falls inside the window.
#[get("/remux/users/{user_id}/stats")]
pub async fn remux_user_stats(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    Query(q): Query<StatsQuery>,
) -> Result<impl IntoResponse> {
    authorize(&session, user_id)?;
    let resp = compute_stats(
        &state
            .ctx
            .db,
        user_id,
        q.days,
        Utc::now().date_naive(),
    )
    .await?;
    Ok(Json(resp))
}

// ---------------------------------------------------------------------------
// Recommendations (V2 Engine)
// ---------------------------------------------------------------------------

const SHELF_DEFAULT_LIMIT: i64 = 12;
const DIVERSITY_WINDOW: usize = 12;
const DIVERSITY_MAX_PER_GENRE: usize = 3;
const READY_TO_PLAY_BOOST: f64 = 4.0;
const DIRECTOR_ROLE_WEIGHT: f64 = 2.5;
const ACTOR_ROLE_WEIGHT: f64 = 1.2;
const MAX_TOP_SEEDS: usize = 20;
const HIDDEN_GEM_MIN_RATING: f64 = 7.2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecommendationMood {
    MindBending,
    Cozy,
    EdgeOfSeat,
    DarkGritty,
    FeelGood,
    EpicWorlds,
    LaughOutLoud,
    Tearjerker,
}

impl RecommendationMood {
    pub(crate) fn parse(slug: &str) -> Option<Self> {
        match slug
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "mind-bending" => Some(Self::MindBending),
            "cozy" => Some(Self::Cozy),
            "edge-of-seat" => Some(Self::EdgeOfSeat),
            "dark-gritty" => Some(Self::DarkGritty),
            "feel-good" => Some(Self::FeelGood),
            "epic-worlds" => Some(Self::EpicWorlds),
            "laugh-out-loud" => Some(Self::LaughOutLoud),
            "tearjerker" => Some(Self::Tearjerker),
            _ => None,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::MindBending => "Mind-Bending",
            Self::Cozy => "Cozy",
            Self::EdgeOfSeat => "Edge of Your Seat",
            Self::DarkGritty => "Dark & Gritty",
            Self::FeelGood => "Feel-Good",
            Self::EpicWorlds => "Epic Worlds",
            Self::LaughOutLoud => "Laugh Out Loud",
            Self::Tearjerker => "Tearjerker",
        }
    }

    fn genres(self) -> &'static [&'static str] {
        match self {
            Self::MindBending => &[
                "sci-fi",
                "science fiction",
                "mystery",
                "thriller",
                "psychological",
                "fantasy",
                "cyberpunk",
            ],
            Self::Cozy => &[
                "comedy",
                "family",
                "romance",
                "animation",
                "slice of life",
                "adventure",
            ],
            Self::EdgeOfSeat => &[
                "thriller", "action", "crime", "horror", "suspense", "mystery",
            ],
            Self::DarkGritty => &[
                "crime", "noir", "thriller", "horror", "drama", "war", "dark",
            ],
            Self::FeelGood => &[
                "comedy",
                "romance",
                "family",
                "music",
                "musical",
                "animation",
                "adventure",
            ],
            Self::EpicWorlds => &[
                "fantasy",
                "sci-fi",
                "science fiction",
                "adventure",
                "action",
                "history",
                "war",
            ],
            Self::LaughOutLoud => &["comedy", "animation", "satire", "parody"],
            Self::Tearjerker => {
                &["drama", "romance", "biography", "history", "war", "family"]
            }
        }
    }

    fn matches_genres(self, genres: &[String]) -> bool {
        let targets = self.genres();
        genres
            .iter()
            .any(|g| {
                let gl = g.to_ascii_lowercase();
                targets
                    .iter()
                    .any(|t| gl == *t)
            })
    }
}

pub(crate) fn parse_optional_mood(
    raw: Option<&str>,
) -> Result<Option<RecommendationMood>> {
    let Some(s) = raw
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(None);
    };
    RecommendationMood::parse(s)
        .map(Some)
        .ok_or_else(|| {
            anyhow::anyhow!("unknown mood '{s}'").context_bad_request(
                "unknown mood; expected one of: mind-bending, cozy, edge-of-seat, \
             dark-gritty, feel-good, epic-worlds, laugh-out-loud, tearjerker",
            )
        })
}

#[derive(Debug, Deserialize)]
pub struct RecommendationsQuery {
    pub limit: Option<i64>,
    pub mood: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct RecommendationShelvesQuery {
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct RecommendationItem {
    pub id: Uuid,
    pub title: String,
    pub kind: db::MediaKind,
    pub year: Option<i64>,
    pub rating: Option<f64>,
    pub genres: Vec<String>,
    pub match_reason: String,
    pub score: f64,
    #[serde(rename = "ReadyToPlay")]
    pub ready_to_play: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct RecommendationsResponse {
    pub reason: String,
    pub top_genres: Vec<String>,
    pub items: Vec<RecommendationItem>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct RecommendationShelf {
    pub key: String,
    pub title: String,
    pub subtitle: String,
    pub items: Vec<RecommendationItem>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct RecommendationShelvesResponse {
    pub shelves: Vec<RecommendationShelf>,
}

#[derive(Debug, Clone)]
pub(crate) struct MovieSeedRecommendation {
    pub seed_id: Uuid,
    pub seed_title: String,
    pub favorite: bool,
    pub item_ids: Vec<Uuid>,
}

#[derive(Debug, sqlx::FromRow)]
struct SeedStateRow {
    media_id: Uuid,
    title: String,
    kind: db::MediaKind,
    runtime: Option<i64>,
    play_count: i64,
    playback_position: i64,
    favorite: bool,
    ignored: bool,
    age_days: Option<f64>,
    last_played_age_days: Option<f64>,
}

#[derive(Debug, sqlx::FromRow)]
struct EpisodeSignalRow {
    series_id: Uuid,
    series_title: String,
    watched_episodes: i64,
    min_age_days: Option<f64>,
    abandoned_episodes: i64,
}

#[derive(Debug, sqlx::FromRow)]
struct MediaTagPair {
    media_id: Uuid,
    tag: String,
}

#[derive(Debug, sqlx::FromRow)]
struct TagDfRow {
    tag: String,
    df: i64,
}

#[derive(Debug, sqlx::FromRow)]
struct PersonRelRow {
    media_id: Uuid,
    person_id: Uuid,
    person_name: String,
    role: String,
}

#[derive(Debug, sqlx::FromRow)]
struct CandidateRow {
    id: Uuid,
    title: String,
    kind: db::MediaKind,
    rating: Option<f64>,
    year: Option<i64>,
    ready_to_play: bool,
    tag: Option<String>,
}

#[derive(Debug, Clone)]
struct SeedItem {
    id: Uuid,
    title: String,
    kind: db::MediaKind,
    signal: f64,
    favorite: bool,
    genres: Vec<String>,
    people: Vec<(Uuid, String, f64)>, // (person_id, person_name, role_weight)
}

#[derive(Debug, Clone)]
struct PersonAffinity {
    name: String,
    is_director: bool,
    weight: f64,
}

#[derive(Debug, Clone)]
struct CandidateData {
    id: Uuid,
    title: String,
    kind: db::MediaKind,
    rating: Option<f64>,
    year: Option<i64>,
    ready_to_play: bool,
    genres: Vec<String>,
    people: Vec<(Uuid, String, f64)>,
}

#[derive(Debug, Clone)]
struct ScoredCandidate {
    item: RecommendationItem,
    primary_genre: Option<String>,
}

/// Half-life recency decay (365-day half-life, 0.5 floor) for non-negative
/// viewing signals.
pub(crate) fn recency_decay(weight: f64, age_days: f64) -> f64 {
    if weight > 0.0 {
        weight * (0.5 + 0.5 * 0.5_f64.powf(age_days.max(0.0) / 365.0))
    } else {
        weight
    }
}

/// Signed signal (-1.0..=+1.0) for a movie interaction.
pub(crate) fn compute_movie_signal(
    play_count: i64,
    playback_position: i64,
    runtime: Option<i64>,
    favorite: bool,
    ignored: bool,
    age_days: Option<f64>,
    last_played_age_days: Option<f64>,
) -> f64 {
    if ignored {
        return -0.8;
    }
    let abandoned = !favorite
        && play_count == 0
        && playback_position > 0
        && runtime.is_some_and(|rt| rt > 0 && playback_position.saturating_mul(2) < rt)
        && last_played_age_days.is_some_and(|d| d > 14.0);

    let viewing = if play_count >= 2 {
        0.9
    } else if play_count == 1 {
        0.7
    } else if abandoned {
        -0.4
    } else {
        0.0
    };

    let decayed = recency_decay(viewing, age_days.unwrap_or(0.0));
    let with_fav = if favorite { decayed + 0.6 } else { decayed };
    with_fav.clamp(-1.0, 1.0)
}

/// Signed signal (-1.0..=+1.0) for a series interaction.
pub(crate) fn compute_series_signal(
    watched_episodes: i64,
    series_play_count: i64,
    favorite: bool,
    ignored: bool,
    abandoned: bool,
    age_days: Option<f64>,
) -> f64 {
    if ignored {
        return -0.8;
    }
    let viewing = if watched_episodes > 0 {
        (0.2 + 0.07 * watched_episodes as f64).min(0.9)
    } else if series_play_count >= 2 {
        0.9
    } else if series_play_count == 1 {
        0.7
    } else if abandoned && !favorite {
        -0.4
    } else {
        0.0
    };

    let decayed = recency_decay(viewing, age_days.unwrap_or(0.0));
    let with_fav = if favorite { decayed + 0.6 } else { decayed };
    with_fav.clamp(-1.0, 1.0)
}

/// Inverse document frequency for a genre/tag across the library.
pub(crate) fn tag_idf(total_docs: f64, df: f64) -> f64 {
    1.0 + (total_docs.max(1.0) / (1.0 + df.max(0.0))).ln()
}

/// Bayesian rating shrinkage towards a 6.4 prior (25 pseudo-votes vs 50 weight).
pub(crate) fn bayesian_rating(rating: Option<f64>) -> Option<f64> {
    rating
        .filter(|r| r.is_finite() && *r > 0.0)
        .map(|r| (r.clamp(0.0, 10.0) * 50.0 + 6.4 * 25.0) / 75.0)
}

fn role_weight(role: &str) -> Option<(f64, bool)> {
    match role
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "director" => Some((DIRECTOR_ROLE_WEIGHT, true)),
        "actor" | "cast" => Some((ACTOR_ROLE_WEIGHT, false)),
        _ => None,
    }
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

/// Diversity reranking: cap at most `DIVERSITY_MAX_PER_GENRE` (3) items sharing
/// the same primary genre within the top `DIVERSITY_WINDOW` (12) slots.
fn diversify_top_window(sorted: Vec<ScoredCandidate>) -> Vec<RecommendationItem> {
    let mut top: Vec<RecommendationItem> = Vec::with_capacity(sorted.len());
    let mut deferred: Vec<RecommendationItem> = Vec::new();
    let mut genre_counts: HashMap<String, usize> = HashMap::new();

    for sc in sorted {
        if top.len() < DIVERSITY_WINDOW {
            if let Some(ref pg) = sc.primary_genre {
                let key = pg.to_ascii_lowercase();
                let count = genre_counts
                    .entry(key)
                    .or_insert(0);
                if *count >= DIVERSITY_MAX_PER_GENRE {
                    deferred.push(sc.item);
                    continue;
                }
                *count += 1;
            }
            top.push(sc.item);
        } else {
            deferred.push(sc.item);
        }
    }
    top.extend(deferred);
    top
}

struct V2Context {
    seeds: Vec<SeedItem>,
    /// Lowercase tag -> (display_name, raw_signed_weight, idf_weighted_score)
    tag_profile: HashMap<String, (String, f64, f64)>,
    top_genres: Vec<String>,
    total_pos_genre_weight: f64,
    person_affinities: HashMap<Uuid, PersonAffinity>,
    candidates: Vec<CandidateData>,
}

async fn load_v2_context(
    db: &SqlitePool,
    user_id: Uuid,
    kind_filter: Option<db::MediaKind>,
) -> DbResult<V2Context> {
    // 1. Direct user_media_state rows for movies & series.
    let direct_rows: Vec<SeedStateRow> = sqlx::query_as(
        "SELECT m.id AS media_id, m.title AS title, m.kind AS kind, m.runtime AS runtime, \
                ums.play_count AS play_count, ums.playback_position AS playback_position, \
                ums.favorite AS favorite, ums.ignored AS ignored, \
                CAST(julianday('now') - julianday(COALESCE(ums.last_played_at, ums.played_at)) AS REAL) AS age_days, \
                CAST(julianday('now') - julianday(ums.last_played_at) AS REAL) AS last_played_age_days \
         FROM user_media_state ums \
         JOIN media m ON m.id = ums.media_id \
         WHERE ums.user_id = ?1 AND m.kind IN ('movie', 'series') \
           AND (ums.play_count > 0 OR ums.playback_position > 0 OR ums.favorite = 1 OR ums.ignored = 1)",
    )
    .bind(user_id)
    .fetch_all(db)
    .await?;

    // 2. Episode-level signals rolled up to their parent series.
    let ep_rows: Vec<EpisodeSignalRow> = sqlx::query_as(
        "SELECT s.id AS series_id, s.title AS series_title, \
                SUM(CASE WHEN ums.play_count > 0 THEN 1 ELSE 0 END) AS watched_episodes, \
                MIN(CASE WHEN COALESCE(ums.last_played_at, ums.played_at) IS NOT NULL \
                    THEN CAST(julianday('now') - julianday(COALESCE(ums.last_played_at, ums.played_at)) AS REAL) \
                    END) AS min_age_days, \
                SUM(CASE WHEN ums.play_count = 0 AND ums.playback_position > 0 \
                    AND e.runtime > 0 AND ums.playback_position * 2 < e.runtime \
                    AND ums.last_played_at IS NOT NULL \
                    AND (julianday('now') - julianday(ums.last_played_at)) > 14.0 \
                    THEN 1 ELSE 0 END) AS abandoned_episodes \
         FROM user_media_state ums \
         JOIN media e ON e.id = ums.media_id AND e.kind = 'episode' \
         JOIN media s ON s.id = e.grandparent_id AND s.kind = 'series' \
         WHERE ums.user_id = ?1 \
           AND (ums.play_count > 0 OR ums.playback_position > 0) \
         GROUP BY s.id, s.title",
    )
    .bind(user_id)
    .fetch_all(db)
    .await?;

    let mut ep_map: HashMap<Uuid, EpisodeSignalRow> = ep_rows
        .into_iter()
        .map(|r| (r.series_id, r))
        .collect();

    let mut seeds: Vec<SeedItem> = Vec::new();
    let mut seen_seed_ids: HashSet<Uuid> = HashSet::new();

    for r in direct_rows {
        seen_seed_ids.insert(r.media_id);
        let signal = match r.kind {
            db::MediaKind::Movie => compute_movie_signal(
                r.play_count,
                r.playback_position,
                r.runtime,
                r.favorite,
                r.ignored,
                r.age_days,
                r.last_played_age_days,
            ),
            db::MediaKind::Series => {
                let ep = ep_map.remove(&r.media_id);
                let watched_eps = ep
                    .as_ref()
                    .map_or(0, |e| e.watched_episodes);
                let ep_abandoned = ep
                    .as_ref()
                    .is_some_and(|e| e.abandoned_episodes > 0);
                let self_abandoned = r.play_count == 0
                    && r.playback_position > 0
                    && r.runtime
                        .is_some_and(|rt| {
                            rt > 0
                                && r.playback_position
                                    .saturating_mul(2)
                                    < rt
                        })
                    && r.last_played_age_days
                        .is_some_and(|d| d > 14.0);
                let age = match (r.age_days, ep.and_then(|e| e.min_age_days)) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                compute_series_signal(
                    watched_eps,
                    r.play_count,
                    r.favorite,
                    r.ignored,
                    ep_abandoned || self_abandoned,
                    age,
                )
            }
            _ => 0.0,
        };
        if signal.abs() > f64::EPSILON {
            seeds.push(SeedItem {
                id: r.media_id,
                title: r.title,
                kind: r.kind,
                signal,
                favorite: r.favorite,
                genres: Vec::new(),
                people: Vec::new(),
            });
        }
    }

    // Series that only have episode signals and no direct series user_media_state row.
    for (series_id, ep) in ep_map {
        if seen_seed_ids.contains(&series_id) {
            continue;
        }
        let signal = compute_series_signal(
            ep.watched_episodes,
            0,
            false,
            false,
            ep.abandoned_episodes > 0,
            ep.min_age_days,
        );
        if signal.abs() > f64::EPSILON {
            seeds.push(SeedItem {
                id: series_id,
                title: ep.series_title,
                kind: db::MediaKind::Series,
                signal,
                favorite: false,
                genres: Vec::new(),
                people: Vec::new(),
            });
        }
    }

    // 3. Load tags for all seeds.
    if !seeds.is_empty() {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "SELECT media_id, tag FROM media_tags WHERE media_id IN (",
        );
        {
            let mut sep = qb.separated(", ");
            for s in &seeds {
                sep.push_bind(s.id);
            }
        }
        qb.push(")");
        let seed_tags: Vec<MediaTagPair> = qb
            .build_query_as()
            .fetch_all(db)
            .await?;
        let seed_idx: HashMap<Uuid, usize> = seeds
            .iter()
            .enumerate()
            .map(|(i, s)| (s.id, i))
            .collect();
        for pair in seed_tags {
            let tag = pair
                .tag
                .trim();
            if is_internal_tag(tag) {
                continue;
            }
            if let Some(&i) = seed_idx.get(&pair.media_id) {
                if !seeds[i]
                    .genres
                    .iter()
                    .any(|g| g.eq_ignore_ascii_case(tag))
                {
                    seeds[i]
                        .genres
                        .push(tag.to_string());
                }
            }
        }
    }

    // 4. Library-wide IDF for tags across enabled movies & series.
    let total_docs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM media WHERE kind IN ('movie', 'series') AND enabled = 1",
    )
    .fetch_one(db)
    .await?;
    let total_docs_f = (total_docs.max(1)) as f64;

    let df_rows: Vec<TagDfRow> = sqlx::query_as(
        "SELECT LOWER(TRIM(mt.tag)) AS tag, COUNT(DISTINCT mt.media_id) AS df \
         FROM media_tags mt \
         JOIN media m ON m.id = mt.media_id \
         WHERE m.kind IN ('movie', 'series') AND m.enabled = 1 \
         GROUP BY LOWER(TRIM(mt.tag))",
    )
    .fetch_all(db)
    .await?;
    let df_map: HashMap<String, f64> = df_rows
        .into_iter()
        .map(|r| (r.tag, r.df as f64))
        .collect();

    // Build signed IDF-weighted tag profile.
    let mut raw_tags: HashMap<String, (String, f64)> = HashMap::new();
    for s in &seeds {
        for g in &s.genres {
            let key = g.to_ascii_lowercase();
            let entry = raw_tags
                .entry(key)
                .or_insert_with(|| (g.clone(), 0.0));
            entry.1 += s.signal;
        }
    }
    let mut tag_profile: HashMap<String, (String, f64, f64)> =
        HashMap::with_capacity(raw_tags.len());
    for (key, (display, raw_w)) in raw_tags {
        let df = df_map
            .get(&key)
            .copied()
            .unwrap_or(0.0);
        let idf = tag_idf(total_docs_f, df);
        tag_profile.insert(key, (display, raw_w, raw_w * idf));
    }

    let mut pos_genres: Vec<(String, f64, f64)> = tag_profile
        .values()
        .filter(|(_, raw_w, _)| *raw_w > 0.0)
        .cloned()
        .collect();
    pos_genres.sort_by(|a, b| {
        b.1.total_cmp(&a.1)
            .then_with(|| {
                b.2.total_cmp(&a.2)
            })
            .then_with(|| {
                a.0.to_lowercase()
                    .cmp(&b.0.to_lowercase())
            })
    });
    pos_genres.truncate(PROFILE_GENRES);
    let total_pos_genre_weight: f64 = pos_genres
        .iter()
        .map(|(_, _, idf_w)| *idf_w)
        .sum();
    let top_genres: Vec<String> = pos_genres
        .into_iter()
        .map(|(n, _, _)| n)
        .collect();

    // 5. Sort seeds strongest-positive first, then load directors & top cast for top positive seeds.
    seeds.sort_by(|a, b| {
        b.signal
            .total_cmp(&a.signal)
            .then_with(|| {
                a.title
                    .to_lowercase()
                    .cmp(
                        &b.title
                            .to_lowercase(),
                    )
            })
            .then(a.id.cmp(&b.id))
    });

    let top_pos_seed_ids: Vec<Uuid> = seeds
        .iter()
        .filter(|s| s.signal > 0.0)
        .take(MAX_TOP_SEEDS)
        .map(|s| s.id)
        .collect();

    let mut person_affinities: HashMap<Uuid, PersonAffinity> = HashMap::new();
    if !top_pos_seed_ids.is_empty() {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "SELECT mr.left_media_id AS media_id, mr.right_media_id AS person_id, \
                    p.title AS person_name, LOWER(COALESCE(mr.role, '')) AS role \
             FROM media_relations mr \
             JOIN media p ON p.id = mr.right_media_id \
             WHERE mr.left_media_id IN (",
        );
        {
            let mut sep = qb.separated(", ");
            for id in &top_pos_seed_ids {
                sep.push_bind(*id);
            }
        }
        qb.push(
            ") AND LOWER(COALESCE(mr.role, '')) IN ('director', 'actor', 'cast') \
             ORDER BY mr.left_media_id, COALESCE(mr.weight, 999) ASC",
        );
        let rel_rows: Vec<PersonRelRow> = qb
            .build_query_as()
            .fetch_all(db)
            .await?;

        let seed_idx: HashMap<Uuid, usize> = seeds
            .iter()
            .enumerate()
            .map(|(i, s)| (s.id, i))
            .collect();
        let mut actor_counts: HashMap<Uuid, usize> = HashMap::new();
        for r in rel_rows {
            let Some((rw, is_dir)) = role_weight(&r.role) else {
                continue;
            };
            if !is_dir {
                let count = actor_counts
                    .entry(r.media_id)
                    .or_insert(0);
                if *count >= 5 {
                    continue;
                }
                *count += 1;
            }
            if let Some(&idx) = seed_idx.get(&r.media_id) {
                let signal = seeds[idx].signal;
                seeds[idx]
                    .people
                    .push((
                        r.person_id,
                        r.person_name
                            .clone(),
                        rw,
                    ));
                let entry = person_affinities
                    .entry(r.person_id)
                    .or_insert_with(|| PersonAffinity {
                        name: r.person_name,
                        is_director: is_dir,
                        weight: 0.0,
                    });
                entry.is_director |= is_dir;
                entry.weight += signal * rw;
            }
        }
    }

    // 6. Query candidate pool (unwatched, not ignored, not favorited, enabled movies/series).
    let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
        "WITH cand AS (\
           SELECT m.id AS id, m.title AS title, m.kind AS kind, \
                  m.rating_audience AS rating, \
                  CAST(strftime('%Y', m.released_at) AS INTEGER) AS year, \
                  (m.streams_refreshed_at IS NOT NULL \
                   OR EXISTS (SELECT 1 FROM media s \
                              WHERE (s.parent_id = m.id OR s.grandparent_id = m.id) \
                                AND s.kind = 'stream')) AS ready_to_play \
           FROM media m \
           WHERE m.enabled = 1 AND ",
    );
    match kind_filter {
        Some(k) => {
            qb.push("m.kind = ");
            qb.push_bind(k);
        }
        None => {
            qb.push("m.kind IN ('movie', 'series')");
        }
    }
    qb.push(
        " AND NOT EXISTS (SELECT 1 FROM user_media_state u \
               WHERE u.media_id = m.id AND u.user_id = ",
    );
    qb.push_bind(user_id);
    qb.push(
        " AND (u.play_count > 0 OR u.ignored = 1 OR u.favorite = 1)) \
          AND NOT EXISTS (SELECT 1 FROM user_media_state u2 \
               JOIN media e ON e.id = u2.media_id \
               WHERE u2.user_id = ",
    );
    qb.push_bind(user_id);
    qb.push(
        " AND e.kind = 'episode' AND e.grandparent_id = m.id AND u2.play_count > 0) \
        ORDER BY (SELECT COUNT(*) FROM media_tags g WHERE g.media_id = m.id \
                  AND g.tag IN (",
    );
    if top_genres.is_empty() {
        qb.push("NULL");
    } else {
        let mut sep = qb.separated(", ");
        for name in &top_genres {
            sep.push_bind(name.clone());
        }
    }
    qb.push(
        ")) DESC, COALESCE(m.rating_audience, 0) DESC, m.title COLLATE NOCASE, m.id \
        LIMIT ",
    );
    qb.push_bind(CANDIDATE_POOL);
    qb.push(
        ") SELECT cand.id AS id, cand.title AS title, cand.kind AS kind, \
                  cand.rating AS rating, cand.year AS year, \
                  cand.ready_to_play AS ready_to_play, mt.tag AS tag \
           FROM cand LEFT JOIN media_tags mt ON mt.media_id = cand.id",
    );
    let rows: Vec<CandidateRow> = qb
        .build_query_as()
        .fetch_all(db)
        .await?;

    let mut candidates: Vec<CandidateData> = Vec::new();
    let mut cand_idx: HashMap<Uuid, usize> = HashMap::new();
    for r in rows {
        let i = *cand_idx
            .entry(r.id)
            .or_insert_with(|| {
                candidates.push(CandidateData {
                    id: r.id,
                    title: r
                        .title
                        .clone(),
                    kind: r
                        .kind
                        .clone(),
                    rating: r.rating,
                    year: r.year,
                    ready_to_play: r.ready_to_play,
                    genres: Vec::new(),
                    people: Vec::new(),
                });
                candidates.len() - 1
            });
        if let Some(tag) = r.tag {
            let tag = tag
                .trim()
                .to_string();
            if !is_internal_tag(&tag)
                && !candidates[i]
                    .genres
                    .iter()
                    .any(|g| g.eq_ignore_ascii_case(&tag))
            {
                candidates[i]
                    .genres
                    .push(tag);
            }
        }
    }

    for c in &mut candidates {
        c.genres
            .sort_by_key(|g| g.to_lowercase());
    }

    // 7. Load matching director/cast relations for candidates if user has person affinities.
    if !candidates.is_empty() && !person_affinities.is_empty() {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "SELECT mr.left_media_id AS media_id, mr.right_media_id AS person_id, \
                    p.title AS person_name, LOWER(COALESCE(mr.role, '')) AS role \
             FROM media_relations mr \
             JOIN media p ON p.id = mr.right_media_id \
             WHERE mr.right_media_id IN (",
        );
        {
            let mut sep = qb.separated(", ");
            for pid in person_affinities.keys() {
                sep.push_bind(*pid);
            }
        }
        qb.push(") AND mr.left_media_id IN (");
        {
            let mut sep = qb.separated(", ");
            for c in &candidates {
                sep.push_bind(c.id);
            }
        }
        qb.push(") AND LOWER(COALESCE(mr.role, '')) IN ('director', 'actor', 'cast')");
        let cand_rels: Vec<PersonRelRow> = qb
            .build_query_as()
            .fetch_all(db)
            .await?;

        for r in cand_rels {
            let Some((rw, _)) = role_weight(&r.role) else {
                continue;
            };
            if let Some(&i) = cand_idx.get(&r.media_id) {
                if !candidates[i]
                    .people
                    .iter()
                    .any(|(pid, _, _)| *pid == r.person_id)
                {
                    candidates[i]
                        .people
                        .push((r.person_id, r.person_name, rw));
                }
            }
        }
    }

    Ok(V2Context {
        seeds,
        tag_profile,
        top_genres,
        total_pos_genre_weight,
        person_affinities,
        candidates,
    })
}

fn score_v2_candidate(c: &CandidateData, ctx: &V2Context) -> ScoredCandidate {
    let mut matched_pos: Vec<(String, f64, f64)> = Vec::new();
    let mut neg_sum = 0.0_f64;

    for g in &c.genres {
        let key = g.to_ascii_lowercase();
        if let Some((display, raw_w, idf_w)) = ctx
            .tag_profile
            .get(&key)
        {
            if *idf_w > 0.0 {
                matched_pos.push((display.clone(), *raw_w, *idf_w));
            } else if *idf_w < 0.0 {
                neg_sum += *idf_w;
            }
        }
    }
    matched_pos.sort_by(|a, b| {
        b.1.total_cmp(&a.1)
            .then_with(|| {
                b.2.total_cmp(&a.2)
            })
    });

    let pos_sum: f64 = matched_pos
        .iter()
        .map(|(_, _, idf_w)| *idf_w)
        .sum();
    let genre_points = if !matched_pos.is_empty() && ctx.total_pos_genre_weight > 0.0 {
        10.0 + 70.0 * (pos_sum / ctx.total_pos_genre_weight).min(1.0)
    } else {
        0.0
    };
    let neg_penalty = neg_sum * 15.0;

    // Person affinity (directors & top cast).
    let mut matched_people: Vec<(&str, bool, f64)> = Vec::new();
    for (pid, _, cand_rw) in &c.people {
        if let Some(aff) = ctx
            .person_affinities
            .get(pid)
        {
            let contrib = aff.weight * (*cand_rw / DIRECTOR_ROLE_WEIGHT);
            matched_people.push((
                aff.name
                    .as_str(),
                aff.is_director,
                contrib,
            ));
        }
    }
    matched_people.sort_by(|a, b| {
        b.2.total_cmp(&a.2)
    });
    let person_points = (matched_people
        .iter()
        .map(|p| p.2)
        .sum::<f64>()
        * 6.0)
        .min(25.0);

    // Bayesian shrunk rating (0.0..=1.0).
    let rating_points = bayesian_rating(c.rating).map_or(0.0, |sr| sr / 10.0);

    // Stream availability boost.
    let ready_boost = if c.ready_to_play {
        READY_TO_PLAY_BOOST
    } else {
        0.0
    };

    let score = round2(
        genre_points + neg_penalty + person_points + rating_points + ready_boost,
    );

    let match_reason = if !matched_pos.is_empty() {
        format!(
            "Because you like {}",
            matched_pos
                .iter()
                .take(3)
                .map(|(n, _, _)| n.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    } else if let Some((name, is_dir, _)) = matched_people.first() {
        if *is_dir {
            format!("Directed by {name}")
        } else {
            format!("Starring {name}")
        }
    } else if let Some(r) = c
        .rating
        .filter(|r| *r > 0.0)
    {
        format!("Highly rated by audiences ({r:.1}/10)")
    } else {
        "Popular pick".to_string()
    };

    let primary_genre = matched_pos
        .first()
        .map(|(n, _, _)| n.clone())
        .or_else(|| {
            c.genres
                .first()
                .cloned()
        });

    let mut genres = c
        .genres
        .clone();
    genres.truncate(8);

    ScoredCandidate {
        item: RecommendationItem {
            id: c.id,
            title: c
                .title
                .clone(),
            kind: c
                .kind
                .clone(),
            year: c.year,
            rating: c.rating,
            genres,
            match_reason,
            score,
            ready_to_play: c.ready_to_play,
        },
        primary_genre,
    }
}

fn sort_scored(items: &mut [ScoredCandidate]) {
    items.sort_by(|a, b| {
        b.item
            .score
            .total_cmp(
                &a.item
                    .score,
            )
            .then_with(|| {
                b.item
                    .rating
                    .unwrap_or(0.0)
                    .total_cmp(
                        &a.item
                            .rating
                            .unwrap_or(0.0),
                    )
            })
            .then_with(|| {
                a.item
                    .title
                    .to_lowercase()
                    .cmp(
                        &b.item
                            .title
                            .to_lowercase(),
                    )
            })
            .then(
                a.item
                    .id
                    .cmp(
                        &b.item
                            .id,
                    ),
            )
    });
}

fn score_for_seed(
    c: &CandidateData,
    seed: &SeedItem,
    ctx: &V2Context,
) -> Option<ScoredCandidate> {
    let mut shared_genres: Vec<String> = Vec::new();
    let mut genre_score = 0.0_f64;
    for g in &c.genres {
        if seed
            .genres
            .iter()
            .any(|sg| sg.eq_ignore_ascii_case(g))
        {
            shared_genres.push(g.clone());
            let w = ctx
                .tag_profile
                .get(&g.to_ascii_lowercase())
                .map_or(1.0, |(_, _, idf_w)| {
                    idf_w
                        .abs()
                        .max(1.0)
                });
            genre_score += w * 10.0;
        }
    }

    let mut person_score = 0.0_f64;
    let mut shared_person: Option<String> = None;
    for (pid, pname, cand_rw) in &c.people {
        if let Some((_, _, seed_rw)) = seed
            .people
            .iter()
            .find(|(spid, _, _)| spid == pid)
        {
            person_score += seed_rw * cand_rw * 4.0;
            if shared_person.is_none() {
                shared_person = Some(pname.clone());
            }
        }
    }

    if shared_genres.is_empty() && shared_person.is_none() {
        return None;
    }

    let rating_points = bayesian_rating(c.rating).map_or(0.0, |sr| sr / 10.0);
    let ready_boost = if c.ready_to_play {
        READY_TO_PLAY_BOOST
    } else {
        0.0
    };
    let score = round2(genre_score + person_score + rating_points + ready_boost);

    let match_reason = if let Some(p) = shared_person {
        format!("Similar to {} (shares {})", seed.title, p)
    } else {
        format!(
            "Similar to {} ({})",
            seed.title,
            shared_genres
                .iter()
                .take(2)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        )
    };

    let primary_genre = shared_genres
        .first()
        .cloned()
        .or_else(|| {
            c.genres
                .first()
                .cloned()
        });

    let mut genres = c
        .genres
        .clone();
    genres.truncate(8);

    Some(ScoredCandidate {
        item: RecommendationItem {
            id: c.id,
            title: c
                .title
                .clone(),
            kind: c
                .kind
                .clone(),
            year: c.year,
            rating: c.rating,
            genres,
            match_reason,
            score,
            ready_to_play: c.ready_to_play,
        },
        primary_genre,
    })
}

pub(crate) async fn compute_recommendations(
    db: &SqlitePool,
    user_id: Uuid,
    limit: usize,
    mood: Option<RecommendationMood>,
) -> DbResult<RecommendationsResponse> {
    let ctx = load_v2_context(db, user_id, None).await?;

    let mut scored: Vec<ScoredCandidate> = ctx
        .candidates
        .iter()
        .filter(|c| mood.is_none_or(|m| m.matches_genres(&c.genres)))
        .map(|c| score_v2_candidate(c, &ctx))
        .collect();
    sort_scored(&mut scored);

    let mut items = diversify_top_window(scored);
    items.truncate(limit);

    let top_genres = ctx.top_genres;
    let reason = if let Some(m) = mood {
        if top_genres.is_empty() {
            format!("{} picks for you", m.label())
        } else {
            format!(
                "{} picks tailored to your taste ({})",
                m.label(),
                top_genres
                    .iter()
                    .take(3)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
    } else if top_genres.is_empty() {
        "Popular picks while we learn your taste".to_string()
    } else {
        format!(
            "Based on your favorite genres: {}",
            top_genres
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        )
    };

    Ok(RecommendationsResponse {
        reason,
        top_genres,
        items,
    })
}

pub(crate) async fn compute_recommendation_shelves(
    db: &SqlitePool,
    user_id: Uuid,
    shelf_limit: usize,
) -> DbResult<RecommendationShelvesResponse> {
    let ctx = load_v2_context(db, user_id, None).await?;

    let mut scored: Vec<ScoredCandidate> = ctx
        .candidates
        .iter()
        .map(|c| score_v2_candidate(c, &ctx))
        .collect();
    sort_scored(&mut scored);
    let diversified = diversify_top_window(scored);

    let top_picks: Vec<RecommendationItem> = diversified
        .iter()
        .take(shelf_limit)
        .cloned()
        .collect();
    let top_pick_ids: HashSet<Uuid> = top_picks
        .iter()
        .map(|i| i.id)
        .collect();

    let top_subtitle = if ctx
        .top_genres
        .is_empty()
    {
        "Popular picks while we learn your taste".to_string()
    } else {
        format!(
            "Based on your taste in {}",
            ctx.top_genres
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        )
    };

    let mut shelves = Vec::new();
    shelves.push(RecommendationShelf {
        key: "top-picks".to_string(),
        title: "Top Picks for You".to_string(),
        subtitle: top_subtitle,
        items: top_picks,
    });

    // Up to 2 "Because you liked <Seed Title>" shelves for strongest positive seeds.
    let mut seed_shelves_added = 0usize;
    for seed in ctx
        .seeds
        .iter()
        .filter(|s| s.signal > 0.0)
    {
        if seed_shelves_added >= 2 {
            break;
        }
        let mut seed_scored: Vec<ScoredCandidate> = ctx
            .candidates
            .iter()
            .filter_map(|c| score_for_seed(c, seed, &ctx))
            .collect();
        if seed_scored.is_empty() {
            continue;
        }
        sort_scored(&mut seed_scored);
        let mut seed_items = diversify_top_window(seed_scored);
        seed_items.truncate(shelf_limit);

        shelves.push(RecommendationShelf {
            key: format!("because-you-liked-{}", seed.id),
            title: format!("Because you liked {}", seed.title),
            subtitle: format!("Matched on genres and talent from {}", seed.title),
            items: seed_items,
        });
        seed_shelves_added += 1;
    }

    // Hidden Gems: candidates with rating >= 7.2 not already in Top Picks.
    let hidden_gems: Vec<RecommendationItem> = diversified
        .into_iter()
        .filter(|item| {
            !top_pick_ids.contains(&item.id)
                && item
                    .rating
                    .is_some_and(|r| r.is_finite() && r >= HIDDEN_GEM_MIN_RATING)
        })
        .take(shelf_limit)
        .collect();
    if !hidden_gems.is_empty() {
        shelves.push(RecommendationShelf {
            key: "hidden-gems".to_string(),
            title: "Hidden Gems".to_string(),
            subtitle: "Critically acclaimed picks you haven't watched yet".to_string(),
            items: hidden_gems,
        });
    }

    Ok(RecommendationShelvesResponse { shelves })
}

/// Movie-only V2 seed recommendations for wiring into Jellyfin's
/// `GET /Movies/Recommendations`.
pub(crate) async fn compute_movie_seed_recommendations(
    db: &SqlitePool,
    user_id: Uuid,
    category_limit: usize,
    item_limit: usize,
) -> DbResult<Vec<MovieSeedRecommendation>> {
    let ctx = load_v2_context(db, user_id, Some(db::MediaKind::Movie)).await?;
    let mut results = Vec::new();

    for seed in ctx
        .seeds
        .iter()
        .filter(|s| s.signal > 0.0 && s.kind == db::MediaKind::Movie)
    {
        if results.len() >= category_limit {
            break;
        }
        let mut seed_scored: Vec<ScoredCandidate> = ctx
            .candidates
            .iter()
            .filter_map(|c| score_for_seed(c, seed, &ctx))
            .collect();
        if seed_scored.is_empty() {
            continue;
        }
        sort_scored(&mut seed_scored);
        let item_ids: Vec<Uuid> = diversify_top_window(seed_scored)
            .into_iter()
            .take(item_limit)
            .map(|i| i.id)
            .collect();
        if !item_ids.is_empty() {
            results.push(MovieSeedRecommendation {
                seed_id: seed.id,
                seed_title: seed
                    .title
                    .clone(),
                favorite: seed.favorite,
                item_ids,
            });
        }
    }

    Ok(results)
}

/// Unwatched movies and series ranked by V2 signed taste profile, IDF-weighted
/// genres, director/cast affinity, Bayesian rating, stream readiness, and
/// diversity reranking. Supports optional `?mood=<slug>`.
#[get("/remux/users/{user_id}/recommendations")]
pub async fn remux_user_recommendations(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    Query(q): Query<RecommendationsQuery>,
) -> Result<impl IntoResponse> {
    authorize(&session, user_id)?;
    let mood = parse_optional_mood(
        q.mood
            .as_deref(),
    )?;
    let limit = clamp_limit(
        q.limit,
        RECOMMENDATIONS_DEFAULT_LIMIT,
        RECOMMENDATIONS_MAX_LIMIT,
    ) as usize;
    let resp = compute_recommendations(
        &state
            .ctx
            .db,
        user_id,
        limit,
        mood,
    )
    .await?;
    Ok(Json(resp))
}

/// Multi-row personalized recommendation shelves: Top Picks, up to 2 "Because
/// you liked <Title>" rows, and Hidden Gems.
#[get("/remux/users/{user_id}/recommendations/shelves")]
pub async fn remux_user_recommendation_shelves(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    Query(q): Query<RecommendationShelvesQuery>,
) -> Result<impl IntoResponse> {
    authorize(&session, user_id)?;
    let limit =
        clamp_limit(q.limit, SHELF_DEFAULT_LIMIT, RECOMMENDATIONS_MAX_LIMIT) as usize;
    let resp = compute_recommendation_shelves(
        &state
            .ctx
            .db,
        user_id,
        limit,
    )
    .await?;
    Ok(Json(resp))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn d(y: i32, m: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, day).unwrap()
    }

    // ---- streaks (pure) ----

    #[test]
    fn streak_no_days_is_zero() {
        assert_eq!(
            compute_streaks(&[], d(2026, 12, 16)),
            Streaks {
                current: 0,
                longest: 0
            }
        );
    }

    #[test]
    fn streak_consecutive_days_ending_today() {
        let today = d(2026, 12, 16);
        let days = [d(2026, 12, 14), d(2026, 12, 15), today];
        assert_eq!(
            compute_streaks(&days, today),
            Streaks {
                current: 3,
                longest: 3
            }
        );
    }

    #[test]
    fn streak_still_alive_when_last_play_was_yesterday() {
        let today = d(2026, 12, 16);
        let days = [d(2026, 12, 14), d(2026, 12, 15)];
        assert_eq!(
            compute_streaks(&days, today),
            Streaks {
                current: 2,
                longest: 2
            }
        );
    }

    #[test]
    fn streak_broken_by_a_gap_day() {
        let today = d(2026, 12, 16);
        // last play two days ago: current streak is over
        let days = [d(2026, 12, 12), d(2026, 12, 13), d(2026, 12, 14)];
        assert_eq!(
            compute_streaks(&days, today),
            Streaks {
                current: 0,
                longest: 3
            }
        );
    }

    #[test]
    fn streak_current_is_shorter_than_longest() {
        let today = d(2026, 12, 16);
        let days = [
            d(2026, 12, 1),
            d(2026, 12, 2),
            d(2026, 12, 3),
            d(2026, 12, 4),
            // gap on the 5th..14th
            d(2026, 12, 15),
            today,
        ];
        assert_eq!(
            compute_streaks(&days, today),
            Streaks {
                current: 2,
                longest: 4
            }
        );
    }

    #[test]
    fn streak_handles_unsorted_duplicate_and_future_days() {
        let today = d(2026, 12, 16);
        let days = [
            today,
            d(2026, 12, 15),
            d(2026, 12, 15),
            d(2026, 12, 20), // future: ignored
            d(2026, 12, 14),
        ];
        assert_eq!(
            compute_streaks(&days, today),
            Streaks {
                current: 3,
                longest: 3
            }
        );
    }

    #[test]
    fn streak_across_month_and_year_boundary() {
        let today = d(2027, 1, 2);
        let days = [d(2026, 12, 31), d(2027, 1, 1), today];
        assert_eq!(
            compute_streaks(&days, today),
            Streaks {
                current: 3,
                longest: 3
            }
        );
    }

    // ---- other pure helpers ----

    #[test]
    fn internal_tags_are_detected_case_insensitively() {
        assert!(is_internal_tag("provider:tmdb"));
        assert!(is_internal_tag("Addon:foo"));
        assert!(is_internal_tag("CATALOG:top"));
        assert!(is_internal_tag("  "));
        assert!(!is_internal_tag("Action"));
        assert!(!is_internal_tag("providers"));
    }

    #[test]
    fn watch_seconds_guards_negative_and_null_values() {
        // two full plays of a 100s item plus 30s into a third
        assert_eq!(item_watch_seconds(2, 30, Some(100)), 230);
        // position past the runtime is clamped to it
        assert_eq!(item_watch_seconds(0, 500, Some(100)), 100);
        // unknown runtime: nothing can be counted
        assert_eq!(item_watch_seconds(3, 50, None), 0);
        // negative values count as zero
        assert_eq!(item_watch_seconds(-4, -9, Some(100)), 0);
    }

    #[test]
    fn limits_are_clamped() {
        assert_eq!(clamp_limit(None, 50, 200), 50);
        assert_eq!(clamp_limit(Some(0), 50, 200), 1);
        assert_eq!(clamp_limit(Some(-5), 50, 200), 1);
        assert_eq!(clamp_limit(Some(9999), 50, 200), 200);
        assert_eq!(clamp_limit(Some(7), 50, 200), 7);
    }

    #[test]
    fn history_kind_parses_the_documented_values() {
        use std::str::FromStr;
        for (s, k) in [
            ("movie", HistoryKind::Movie),
            ("episode", HistoryKind::Episode),
            ("track", HistoryKind::Track),
            ("all", HistoryKind::All),
        ] {
            assert_eq!(HistoryKind::from_str(s).unwrap(), k);
        }
        assert!(HistoryKind::from_str("series").is_err());
    }

    // ---- auth / IDOR ----

    fn status_of(r: Result<()>) -> Option<http::StatusCode> {
        r.err()
            .map(|e| {
                e.into_response()
                    .status()
            })
    }

    #[test]
    fn other_user_is_rejected_with_403() {
        let (me, other) = (Uuid::new_v4(), Uuid::new_v4());
        assert_eq!(
            status_of(ensure_self_or_admin(me, false, other)),
            Some(http::StatusCode::FORBIDDEN)
        );
    }

    #[test]
    fn self_and_admin_are_allowed() {
        let (me, other) = (Uuid::new_v4(), Uuid::new_v4());
        assert_eq!(status_of(ensure_self_or_admin(me, false, me)), None);
        assert_eq!(status_of(ensure_self_or_admin(me, true, other)), None);
        // being admin never matters for yourself either
        assert_eq!(status_of(ensure_self_or_admin(me, true, me)), None);
    }

    // ---- SQLite integration ----

    async fn test_db() -> SqlitePool {
        let db = db::connect("sqlite::memory:", 10_000)
            .await
            .unwrap();
        db::migrate(&db)
            .await
            .unwrap();
        db
    }

    #[derive(Default)]
    struct NewMedia<'a> {
        title: &'a str,
        kind: &'a str,
        parent: Option<Uuid>,
        grandparent: Option<Uuid>,
        idx: Option<i64>,
        parent_idx: Option<i64>,
        released: Option<&'a str>,
        runtime: Option<i64>,
        rating: Option<f64>,
        disabled: bool,
    }

    async fn add_media(db: &SqlitePool, m: NewMedia<'_>) -> Uuid {
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO media (id, title, kind, parent_id, grandparent_id, idx, \
             parent_idx, released_at, runtime, rating_audience, enabled, created_at, \
             updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, \
             '2026-01-01 00:00:00', '2026-01-01 00:00:00')",
        )
        .bind(id)
        .bind(m.title)
        .bind(m.kind)
        .bind(m.parent)
        .bind(m.grandparent)
        .bind(m.idx)
        .bind(m.parent_idx)
        .bind(m.released)
        .bind(m.runtime)
        .bind(m.rating)
        .bind(!m.disabled)
        .execute(db)
        .await
        .unwrap();
        id
    }

    async fn add_tags(db: &SqlitePool, media: Uuid, tags: &[&str]) {
        for t in tags {
            sqlx::query("INSERT INTO media_tags (media_id, tag) VALUES (?, ?)")
                .bind(media)
                .bind(*t)
                .execute(db)
                .await
                .unwrap();
        }
    }

    #[derive(Default)]
    struct State<'a> {
        play_count: i64,
        position: i64,
        favorite: bool,
        ignored: bool,
        last_played: Option<&'a str>,
        played_at: Option<&'a str>,
    }

    async fn set_state(db: &SqlitePool, user: Uuid, media: Uuid, s: State<'_>) {
        sqlx::query(
            "INSERT INTO user_media_state (user_id, media_id, favorite, play_count, \
             played_at, playback_position, last_played_at, ignored) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(user)
        .bind(media)
        .bind(s.favorite)
        .bind(s.play_count)
        .bind(s.played_at)
        .bind(s.position)
        .bind(s.last_played)
        .bind(s.ignored)
        .execute(db)
        .await
        .unwrap();
    }

    /// `YYYY-MM-DD 12:00:00` for `ago` days before `today`.
    fn at(today: NaiveDate, ago: i64) -> String {
        format!(
            "{} 12:00:00",
            (today - Duration::days(ago)).format("%Y-%m-%d")
        )
    }

    fn now_day() -> NaiveDate {
        Utc::now().date_naive()
    }

    #[tokio::test]
    async fn history_is_ordered_newest_first_with_episode_metadata() {
        let db = test_db().await;
        let (user, other) = (Uuid::new_v4(), Uuid::new_v4());
        let today = now_day();

        let movie = add_media(
            &db,
            NewMedia {
                title: "Old Movie",
                kind: "movie",
                released: Some("1999-03-31 00:00:00"),
                runtime: Some(7200),
                ..Default::default()
            },
        )
        .await;
        let series = add_media(
            &db,
            NewMedia {
                title: "Great Show",
                kind: "series",
                ..Default::default()
            },
        )
        .await;
        let season = add_media(
            &db,
            NewMedia {
                title: "Season 2",
                kind: "season",
                parent: Some(series),
                grandparent: Some(series),
                idx: Some(2),
                ..Default::default()
            },
        )
        .await;
        let episode = add_media(
            &db,
            NewMedia {
                title: "The Pilot",
                kind: "episode",
                parent: Some(season),
                grandparent: Some(series),
                idx: Some(5),
                parent_idx: Some(2),
                runtime: Some(1000),
                ..Default::default()
            },
        )
        .await;
        // never played: must not show up
        let unplayed = add_media(
            &db,
            NewMedia {
                title: "Nope",
                kind: "movie",
                ..Default::default()
            },
        )
        .await;
        // only a finished-at date, no last_played_at
        let played_at_only = add_media(
            &db,
            NewMedia {
                title: "Played At Only",
                kind: "movie",
                runtime: Some(60),
                ..Default::default()
            },
        )
        .await;

        let t_movie = at(today, 3);
        let t_episode = at(today, 1);
        let t_played_at = at(today, 2);
        set_state(
            &db,
            user,
            movie,
            State {
                play_count: 1,
                last_played: Some(&t_movie),
                favorite: true,
                ..Default::default()
            },
        )
        .await;
        set_state(
            &db,
            user,
            episode,
            State {
                play_count: 0,
                position: 250,
                last_played: Some(&t_episode),
                ..Default::default()
            },
        )
        .await;
        set_state(
            &db,
            user,
            played_at_only,
            State {
                play_count: 1,
                played_at: Some(&t_played_at),
                ..Default::default()
            },
        )
        .await;
        set_state(&db, user, unplayed, State::default()).await;
        // someone else's history must never leak in
        set_state(
            &db,
            other,
            movie,
            State {
                play_count: 9,
                last_played: Some(&t_episode),
                ..Default::default()
            },
        )
        .await;

        let h = query_history(&db, user, None, 50, 0)
            .await
            .unwrap();
        assert_eq!(h.total_count, 3);
        let titles: Vec<&str> = h
            .items
            .iter()
            .map(|i| {
                i.title
                    .as_str()
            })
            .collect();
        assert_eq!(titles, ["The Pilot", "Played At Only", "Old Movie"]);

        let ep = &h.items[0];
        assert_eq!(ep.series_id, Some(series));
        assert_eq!(
            ep.series_name
                .as_deref(),
            Some("Great Show")
        );
        assert_eq!(ep.season_number, Some(2));
        assert_eq!(ep.episode_number, Some(5));
        assert_eq!(ep.playback_position_seconds, 250);
        assert_eq!(ep.runtime_seconds, Some(1000));
        assert!((ep.progress_percent - 25.0).abs() < f64::EPSILON);
        assert!(!ep.completed);

        let mv = &h.items[2];
        assert_eq!(mv.series_id, None);
        assert_eq!(mv.series_name, None);
        assert_eq!(mv.season_number, None);
        assert_eq!(mv.year, Some(1999));
        assert!(mv.completed);
        assert!(mv.favorite);
        assert!((mv.progress_percent - 100.0).abs() < f64::EPSILON);
        assert!(
            mv.last_played_at
                .as_deref()
                .unwrap()
                .ends_with("T12:00:00Z")
        );

        // the other user sees only their own row
        let other_h = query_history(&db, other, None, 50, 0)
            .await
            .unwrap();
        assert_eq!(other_h.total_count, 1);
        assert_eq!(other_h.items[0].play_count, 9);
    }

    #[tokio::test]
    async fn history_applies_limit_offset_and_kind_filter() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        let today = now_day();
        for i in 0..5 {
            let m = add_media(
                &db,
                NewMedia {
                    title: &format!("Movie {i}"),
                    kind: "movie",
                    ..Default::default()
                },
            )
            .await;
            let ts = at(today, i); // Movie 0 is the most recent
            set_state(
                &db,
                user,
                m,
                State {
                    play_count: 1,
                    last_played: Some(&ts),
                    ..Default::default()
                },
            )
            .await;
        }
        let track = add_media(
            &db,
            NewMedia {
                title: "Song",
                kind: "track",
                ..Default::default()
            },
        )
        .await;
        let ts = at(today, 10);
        set_state(
            &db,
            user,
            track,
            State {
                play_count: 1,
                last_played: Some(&ts),
                ..Default::default()
            },
        )
        .await;

        let page = query_history(&db, user, None, 2, 1)
            .await
            .unwrap();
        assert_eq!(page.total_count, 6);
        let titles: Vec<&str> = page
            .items
            .iter()
            .map(|i| {
                i.title
                    .as_str()
            })
            .collect();
        assert_eq!(titles, ["Movie 1", "Movie 2"]);

        let tail = query_history(&db, user, Some(HistoryKind::All), 10, 4)
            .await
            .unwrap();
        let titles: Vec<&str> = tail
            .items
            .iter()
            .map(|i| {
                i.title
                    .as_str()
            })
            .collect();
        assert_eq!(titles, ["Movie 4", "Song"]);

        let tracks = query_history(&db, user, Some(HistoryKind::Track), 10, 0)
            .await
            .unwrap();
        assert_eq!(tracks.total_count, 1);
        assert_eq!(tracks.items[0].title, "Song");

        let episodes = query_history(&db, user, Some(HistoryKind::Episode), 10, 0)
            .await
            .unwrap();
        assert_eq!(episodes.total_count, 0);
        assert!(
            episodes
                .items
                .is_empty()
        );

        // offset past the end: empty page, total unchanged
        let past = query_history(&db, user, None, 10, 100)
            .await
            .unwrap();
        assert_eq!(past.total_count, 6);
        assert!(
            past.items
                .is_empty()
        );
    }

    #[tokio::test]
    async fn stats_compute_watch_time_genres_shows_and_activity() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        let today = now_day();

        let movie = add_media(
            &db,
            NewMedia {
                title: "Heist",
                kind: "movie",
                runtime: Some(6000),
                ..Default::default()
            },
        )
        .await;
        add_tags(
            &db,
            movie,
            &["Action", "provider:tmdb", "catalog:top", "addon:x"],
        )
        .await;

        let series = add_media(
            &db,
            NewMedia {
                title: "Space Show",
                kind: "series",
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, series, &["Action", "Sci-Fi"]).await;
        let other_series = add_media(
            &db,
            NewMedia {
                title: "Cooking",
                kind: "series",
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, other_series, &["Reality"]).await;

        let mut eps = Vec::new();
        for i in 1..=3 {
            eps.push(
                add_media(
                    &db,
                    NewMedia {
                        title: &format!("Space {i}"),
                        kind: "episode",
                        parent: Some(series),
                        grandparent: Some(series),
                        idx: Some(i),
                        parent_idx: Some(1),
                        runtime: Some(1800),
                        ..Default::default()
                    },
                )
                .await,
            );
        }
        let cook_ep = add_media(
            &db,
            NewMedia {
                title: "Soup",
                kind: "episode",
                parent: Some(other_series),
                grandparent: Some(other_series),
                idx: Some(1),
                parent_idx: Some(1),
                runtime: Some(1200),
                ..Default::default()
            },
        )
        .await;
        let song = add_media(
            &db,
            NewMedia {
                title: "Tune",
                kind: "track",
                runtime: Some(200),
                ..Default::default()
            },
        )
        .await;

        let (t0, t1, t2, t5, t40) = (
            at(today, 0),
            at(today, 1),
            at(today, 2),
            at(today, 5),
            at(today, 40),
        );
        // movie watched once, today
        set_state(
            &db,
            user,
            movie,
            State {
                play_count: 1,
                last_played: Some(&t0),
                favorite: true,
                ..Default::default()
            },
        )
        .await;
        // episodes 1,2 watched (yesterday, 2 days ago); ep 3 half watched today
        set_state(
            &db,
            user,
            eps[0],
            State {
                play_count: 1,
                last_played: Some(&t1),
                ..Default::default()
            },
        )
        .await;
        set_state(
            &db,
            user,
            eps[1],
            State {
                play_count: 2,
                last_played: Some(&t2),
                ..Default::default()
            },
        )
        .await;
        set_state(
            &db,
            user,
            eps[2],
            State {
                position: 900,
                last_played: Some(&t0),
                ..Default::default()
            },
        )
        .await;
        // old watch outside every short window
        set_state(
            &db,
            user,
            cook_ep,
            State {
                play_count: 1,
                last_played: Some(&t40),
                ..Default::default()
            },
        )
        .await;
        set_state(
            &db,
            user,
            song,
            State {
                play_count: 4,
                last_played: Some(&t5),
                ..Default::default()
            },
        )
        .await;

        let s = compute_stats(&db, user, None, today)
            .await
            .unwrap();

        // 6000 + 1800 + 2*1800 + 900 + 1200 + 4*200
        assert_eq!(s.total_watch_seconds, 6000 + 1800 + 3600 + 900 + 1200 + 800);
        assert_eq!(s.movies_watched, 1);
        assert_eq!(s.episodes_watched, 3); // ep1, ep2, soup (ep3 never finished)
        assert_eq!(s.tracks_played, 1);
        assert_eq!(s.total_plays, 1 + 1 + 2 + 1 + 4);
        assert_eq!(s.in_progress_count, 1);
        assert_eq!(s.favorites_count, 1);

        // today, yesterday, 2 days ago => 3 day streak
        assert_eq!(s.current_streak_days, 3);
        assert_eq!(s.longest_streak_days, 3);

        // internal tags never show up as genres
        let names: Vec<&str> = s
            .top_genres
            .iter()
            .map(|g| {
                g.name
                    .as_str()
            })
            .collect();
        assert!(
            names
                .iter()
                .all(|n| !n.contains(':')),
            "{names:?}"
        );
        // Action: the movie + 3 episodes of the Action series = 4 items
        assert_eq!(names[0], "Action");
        assert_eq!(s.top_genres[0].count, 4);
        assert_eq!(s.top_genres[0].watch_seconds, 6000 + 1800 + 3600 + 900);
        assert!(names.contains(&"Sci-Fi") && names.contains(&"Reality"));

        assert_eq!(
            s.most_watched_shows
                .len(),
            2
        );
        assert_eq!(s.most_watched_shows[0].title, "Space Show");
        assert_eq!(s.most_watched_shows[0].id, series);
        assert_eq!(s.most_watched_shows[0].episodes_watched, 2);
        assert_eq!(s.most_watched_shows[0].watch_seconds, 1800 + 3600 + 900);
        assert_eq!(s.most_watched_shows[1].title, "Cooking");

        // 14 days, oldest first, ending today
        assert_eq!(
            s.activity_by_day
                .len(),
            14
        );
        assert_eq!(
            s.activity_by_day[13].date,
            today
                .format("%Y-%m-%d")
                .to_string()
        );
        assert_eq!(
            s.activity_by_day[0].date,
            (today - Duration::days(13))
                .format("%Y-%m-%d")
                .to_string()
        );
        let today_act = &s.activity_by_day[13];
        assert_eq!(today_act.items_count, 2); // movie + half-watched ep
        assert_eq!(today_act.watch_minutes, (6000 + 900) / 60);
        assert_eq!(s.activity_by_day[12].items_count, 1); // yesterday
        assert_eq!(s.activity_by_day[8].items_count, 1); // 5 days ago: the track
        assert_eq!(s.activity_by_day[0].items_count, 0);
    }

    #[tokio::test]
    async fn stats_window_filters_old_plays_and_zero_means_all_time() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        let today = now_day();
        let recent = add_media(
            &db,
            NewMedia {
                title: "Recent",
                kind: "movie",
                runtime: Some(100),
                ..Default::default()
            },
        )
        .await;
        let old = add_media(
            &db,
            NewMedia {
                title: "Old",
                kind: "movie",
                runtime: Some(100),
                ..Default::default()
            },
        )
        .await;
        let (t2, t100) = (at(today, 2), at(today, 100));
        set_state(
            &db,
            user,
            recent,
            State {
                play_count: 1,
                last_played: Some(&t2),
                ..Default::default()
            },
        )
        .await;
        set_state(
            &db,
            user,
            old,
            State {
                play_count: 1,
                last_played: Some(&t100),
                ..Default::default()
            },
        )
        .await;

        let all = compute_stats(&db, user, None, today)
            .await
            .unwrap();
        let zero = compute_stats(&db, user, Some(0), today)
            .await
            .unwrap();
        let week = compute_stats(&db, user, Some(7), today)
            .await
            .unwrap();
        let year = compute_stats(&db, user, Some(365), today)
            .await
            .unwrap();

        assert_eq!(all.movies_watched, 2);
        assert_eq!(zero.movies_watched, 2);
        assert_eq!(week.movies_watched, 1);
        assert_eq!(week.total_watch_seconds, 100);
        assert_eq!(year.movies_watched, 2);
    }

    #[tokio::test]
    async fn stats_for_a_user_without_history_are_all_zero() {
        let db = test_db().await;
        let today = now_day();
        let s = compute_stats(&db, Uuid::new_v4(), None, today)
            .await
            .unwrap();
        assert_eq!(s.total_watch_seconds, 0);
        assert_eq!(s.total_plays, 0);
        assert_eq!(s.current_streak_days, 0);
        assert_eq!(s.longest_streak_days, 0);
        assert!(
            s.top_genres
                .is_empty()
        );
        assert!(
            s.most_watched_shows
                .is_empty()
        );
        assert_eq!(
            s.activity_by_day
                .len(),
            14
        );
        assert!(
            s.activity_by_day
                .iter()
                .all(|a| a.items_count == 0 && a.watch_minutes == 0)
        );
    }

    #[tokio::test]
    async fn recommendations_rank_genre_matches_first_and_skip_watched_and_ignored() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        let today = now_day();

        // taste: watched + favorited sci-fi, plus a little drama
        let watched_scifi = add_media(
            &db,
            NewMedia {
                title: "Seen SciFi",
                kind: "movie",
                runtime: Some(100),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, watched_scifi, &["Sci-Fi", "provider:tmdb"]).await;
        let fav_scifi = add_media(
            &db,
            NewMedia {
                title: "Fav SciFi",
                kind: "movie",
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, fav_scifi, &["Sci-Fi", "Drama"]).await;
        let ts = at(today, 1);
        set_state(
            &db,
            user,
            watched_scifi,
            State {
                play_count: 1,
                last_played: Some(&ts),
                ..Default::default()
            },
        )
        .await;
        set_state(
            &db,
            user,
            fav_scifi,
            State {
                favorite: true,
                ..Default::default()
            },
        )
        .await;

        // candidates
        let scifi_low = add_media(
            &db,
            NewMedia {
                title: "SciFi Low",
                kind: "movie",
                rating: Some(5.0),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, scifi_low, &["sci-fi"]).await; // tag case differs on purpose
        let scifi_high = add_media(
            &db,
            NewMedia {
                title: "SciFi High",
                kind: "series",
                rating: Some(8.0),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, scifi_high, &["Sci-Fi", "Drama"]).await;
        let romance_top = add_media(
            &db,
            NewMedia {
                title: "Romance Top",
                kind: "movie",
                rating: Some(9.9),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, romance_top, &["Romance", "provider:tmdb"]).await;
        let _unrated = add_media(
            &db,
            NewMedia {
                title: "No Tags",
                kind: "movie",
                ..Default::default()
            },
        )
        .await;

        // must be excluded
        let ignored = add_media(
            &db,
            NewMedia {
                title: "Ignored SciFi",
                kind: "movie",
                rating: Some(9.0),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, ignored, &["Sci-Fi"]).await;
        set_state(
            &db,
            user,
            ignored,
            State {
                ignored: true,
                ..Default::default()
            },
        )
        .await;
        let disabled = add_media(
            &db,
            NewMedia {
                title: "Disabled SciFi",
                kind: "movie",
                disabled: true,
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, disabled, &["Sci-Fi"]).await;
        let started_series = add_media(
            &db,
            NewMedia {
                title: "Started Series",
                kind: "series",
                rating: Some(9.0),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, started_series, &["Sci-Fi"]).await;
        let started_ep = add_media(
            &db,
            NewMedia {
                title: "S1E1",
                kind: "episode",
                parent: Some(started_series),
                grandparent: Some(started_series),
                idx: Some(1),
                parent_idx: Some(1),
                ..Default::default()
            },
        )
        .await;
        set_state(
            &db,
            user,
            started_ep,
            State {
                play_count: 1,
                last_played: Some(&ts),
                ..Default::default()
            },
        )
        .await;

        let r = compute_recommendations(&db, user, 20, None)
            .await
            .unwrap();

        assert_eq!(
            r.top_genres
                .first()
                .map(String::as_str),
            Some("Sci-Fi")
        );
        assert!(
            r.top_genres
                .iter()
                .all(|g| !g.contains(':'))
        );
        assert!(
            r.reason
                .contains("Sci-Fi")
        );

        let titles: Vec<&str> = r
            .items
            .iter()
            .map(|i| {
                i.title
                    .as_str()
            })
            .collect();
        // genre matches outrank the higher-rated non-match; Drama on top of
        // Sci-Fi covers more of the taste; unrated/untagged come last
        assert_eq!(
            titles,
            ["SciFi High", "SciFi Low", "Romance Top", "No Tags"]
        );

        for excluded in [
            "Seen SciFi",
            "Fav SciFi",
            "Ignored SciFi",
            "Disabled SciFi",
            "Started Series",
            "S1E1",
        ] {
            assert!(
                !titles.contains(&excluded),
                "{excluded} must not be recommended"
            );
        }

        let high = &r.items[0];
        assert_eq!(high.id, scifi_high);
        assert!(matches!(high.kind, db::MediaKind::Series));
        assert!(
            high.match_reason
                .starts_with("Because you like Sci-Fi")
        );
        assert!(high.score > r.items[1].score);
        assert!(r.items[1].score > r.items[2].score);
        assert!(
            r.items[2]
                .match_reason
                .starts_with("Highly rated")
        );
        assert_eq!(r.items[3].match_reason, "Popular pick");
        assert!(
            r.items[2]
                .genres
                .iter()
                .all(|g| !g.contains(':'))
        );

        // limit is honoured
        let two = compute_recommendations(&db, user, 2, None)
            .await
            .unwrap();
        assert_eq!(
            two.items
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn recommendations_without_history_fall_back_to_rating() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        let a = add_media(
            &db,
            NewMedia {
                title: "Mid",
                kind: "movie",
                rating: Some(6.0),
                ..Default::default()
            },
        )
        .await;
        let b = add_media(
            &db,
            NewMedia {
                title: "Best",
                kind: "series",
                rating: Some(8.5),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, a, &["Comedy"]).await;
        add_tags(&db, b, &["Drama"]).await;

        let r = compute_recommendations(&db, user, 20, None)
            .await
            .unwrap();
        assert!(
            r.top_genres
                .is_empty()
        );
        assert_eq!(r.reason, "Popular picks while we learn your taste");
        let titles: Vec<&str> = r
            .items
            .iter()
            .map(|i| {
                i.title
                    .as_str()
            })
            .collect();
        assert_eq!(titles, ["Best", "Mid"]);
    }

    // ---- V2 Recommendation Engine unit + integration tests ----

    #[test]
    fn v2_signed_signals_and_recency_decay() {
        // Completed movie once vs rewatched
        let once =
            compute_movie_signal(1, 0, Some(7200), false, false, Some(0.0), Some(0.0));
        let rewatch =
            compute_movie_signal(2, 0, Some(7200), false, false, Some(0.0), Some(0.0));
        assert!((once - 0.7).abs() < 1e-9);
        assert!((rewatch - 0.9).abs() < 1e-9);

        // Favorite adds +0.6, capped at 1.0
        let fav_rewatch =
            compute_movie_signal(2, 0, Some(7200), true, false, Some(0.0), Some(0.0));
        assert!((fav_rewatch - 1.0).abs() < 1e-9);

        // Abandoned early (>14 days ago, <50% runtime)
        let abandoned = compute_movie_signal(
            0,
            1000,
            Some(7200),
            false,
            false,
            Some(20.0),
            Some(20.0),
        );
        assert!((abandoned - (-0.4)).abs() < 1e-9);

        // Recent half-watched (<= 14 days ago) is NOT abandoned
        let recent_wip = compute_movie_signal(
            0,
            1000,
            Some(7200),
            false,
            false,
            Some(5.0),
            Some(5.0),
        );
        assert!((recent_wip - 0.0).abs() < 1e-9);

        // Ignored is -0.8
        let ignored =
            compute_movie_signal(1, 0, Some(7200), true, true, Some(0.0), Some(0.0));
        assert!((ignored - (-0.8)).abs() < 1e-9);

        // Series depth: 0.2 + 0.07 * watched_episodes, capped at 0.9
        let s3 = compute_series_signal(3, 0, false, false, false, Some(0.0));
        assert!((s3 - 0.41).abs() < 1e-9);
        let s20 = compute_series_signal(20, 0, false, false, false, Some(0.0));
        assert!((s20 - 0.9).abs() < 1e-9);

        // Recency decay at 365 days = weight * 0.75
        let decayed = recency_decay(0.8, 365.0);
        assert!((decayed - 0.6).abs() < 1e-9);
        // Negative signals do not decay
        assert!((recency_decay(-0.8, 365.0) - (-0.8)).abs() < 1e-9);
    }

    #[test]
    fn v2_idf_and_bayesian_shrinkage() {
        // Rare tag has higher IDF than common tag
        assert!(tag_idf(100.0, 2.0) > tag_idf(100.0, 50.0));
        // Bayesian shrinkage pulls extreme ratings toward 6.4
        let high = bayesian_rating(Some(10.0)).unwrap();
        assert!((high - (500.0 + 160.0) / 75.0).abs() < 1e-9);
        let low = bayesian_rating(Some(2.0)).unwrap();
        assert!(low > 2.0 && low < 6.4);
        assert_eq!(bayesian_rating(None), None);
    }

    #[test]
    fn v2_mood_parsing_and_unknown_400() {
        for slug in [
            "mind-bending",
            "cozy",
            "edge-of-seat",
            "dark-gritty",
            "feel-good",
            "epic-worlds",
            "laugh-out-loud",
            "tearjerker",
            "MIND-BENDING",
        ] {
            assert!(
                parse_optional_mood(Some(slug))
                    .unwrap()
                    .is_some()
            );
        }
        assert!(
            parse_optional_mood(None)
                .unwrap()
                .is_none()
        );
        assert!(
            parse_optional_mood(Some("  "))
                .unwrap()
                .is_none()
        );

        let err = parse_optional_mood(Some("nonexistent-vibe")).unwrap_err();
        assert_eq!(
            err.into_response()
                .status(),
            http::StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn v2_diversity_caps_primary_genre_at_3_in_top_12() {
        let mut items = Vec::new();
        // 6 Action items with high scores, followed by 10 Drama/Comedy/Sci-Fi items
        for i in 0..6 {
            items.push(ScoredCandidate {
                item: RecommendationItem {
                    id: Uuid::new_v4(),
                    title: format!("Action {i}"),
                    kind: db::MediaKind::Movie,
                    year: Some(2024),
                    rating: Some(8.0),
                    genres: vec!["Action".to_string()],
                    match_reason: "test".to_string(),
                    score: 90.0 - i as f64,
                    ready_to_play: false,
                },
                primary_genre: Some("Action".to_string()),
            });
        }
        for (idx, g) in [
            "Drama", "Drama", "Drama", "Comedy", "Comedy", "Comedy", "Sci-Fi",
            "Sci-Fi", "Sci-Fi", "Horror",
        ]
        .iter()
        .enumerate()
        {
            items.push(ScoredCandidate {
                item: RecommendationItem {
                    id: Uuid::new_v4(),
                    title: format!("{g} {idx}"),
                    kind: db::MediaKind::Movie,
                    year: Some(2024),
                    rating: Some(7.5),
                    genres: vec![(*g).to_string()],
                    match_reason: "test".to_string(),
                    score: 70.0 - idx as f64,
                    ready_to_play: false,
                },
                primary_genre: Some((*g).to_string()),
            });
        }

        let res = diversify_top_window(items);
        let action_in_top_12 = res
            .iter()
            .take(12)
            .filter(|i| {
                i.genres
                    .first()
                    .map(String::as_str)
                    == Some("Action")
            })
            .count();
        assert_eq!(action_in_top_12, 3);
        // Deferred Action items are still preserved after slot 12
        assert_eq!(res.len(), 16);
    }

    async fn add_person_relation(
        db: &SqlitePool,
        media_id: Uuid,
        person_id: Uuid,
        role: &str,
        weight: i64,
    ) {
        sqlx::query(
            "INSERT INTO media_relations (relation_id, left_media_id, right_media_id, weight, role) \
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(Uuid::new_v4())
        .bind(media_id)
        .bind(person_id)
        .bind(weight)
        .bind(role)
        .execute(db)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn v2_director_affinity_and_ready_to_play_boost() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        let today = now_day();
        let ts = at(today, 1);

        let director = add_media(
            &db,
            NewMedia {
                title: "Denis Villeneuve",
                kind: "person",
                ..Default::default()
            },
        )
        .await;
        let seed = add_media(
            &db,
            NewMedia {
                title: "Arrival",
                kind: "movie",
                rating: Some(8.5),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, seed, &["Sci-Fi"]).await;
        add_person_relation(&db, seed, director, "director", 0).await;
        set_state(
            &db,
            user,
            seed,
            State {
                play_count: 2,
                favorite: true,
                last_played: Some(&ts),
                ..Default::default()
            },
        )
        .await;

        // Candidate A: same director + ready to play (via stream child)
        let cand_dir_ready = add_media(
            &db,
            NewMedia {
                title: "Dune",
                kind: "movie",
                rating: Some(8.0),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, cand_dir_ready, &["Sci-Fi"]).await;
        add_person_relation(&db, cand_dir_ready, director, "director", 0).await;
        add_media(
            &db,
            NewMedia {
                title: "Dune 4K Stream",
                kind: "stream",
                parent: Some(cand_dir_ready),
                ..Default::default()
            },
        )
        .await;

        // Candidate B: same genre, no director, ready via streams_refreshed_at
        let cand_ready_only = add_media(
            &db,
            NewMedia {
                title: "Ready SciFi",
                kind: "movie",
                rating: Some(8.0),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, cand_ready_only, &["Sci-Fi"]).await;
        sqlx::query("UPDATE media SET streams_refreshed_at = '2026-12-15 00:00:00' WHERE id = ?")
            .bind(cand_ready_only)
            .execute(&db)
            .await
            .unwrap();

        // Candidate C: same genre, not ready
        let cand_not_ready = add_media(
            &db,
            NewMedia {
                title: "Unready SciFi",
                kind: "movie",
                rating: Some(8.0),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, cand_not_ready, &["Sci-Fi"]).await;

        let r = compute_recommendations(&db, user, 10, None)
            .await
            .unwrap();
        let titles: Vec<&str> = r
            .items
            .iter()
            .map(|i| {
                i.title
                    .as_str()
            })
            .collect();
        assert_eq!(titles, ["Dune", "Ready SciFi", "Unready SciFi"]);
        assert!(r.items[0].ready_to_play);
        assert!(r.items[1].ready_to_play);
        assert!(!r.items[2].ready_to_play);
        // Ready-to-play adds +4.0 over otherwise identical candidate
        assert!((r.items[1].score - r.items[2].score - 4.0).abs() < 0.02);
        // Director affinity boosts Dune above Ready SciFi
        assert!(r.items[0].score > r.items[1].score);
    }

    #[tokio::test]
    async fn v2_mood_filter_and_shelves_work_end_to_end() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        let today = now_day();
        let ts = at(today, 2);

        let seed1 = add_media(
            &db,
            NewMedia {
                title: "Inception",
                kind: "movie",
                rating: Some(8.8),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, seed1, &["Sci-Fi", "Thriller"]).await;
        set_state(
            &db,
            user,
            seed1,
            State {
                play_count: 2,
                favorite: true,
                last_played: Some(&ts),
                ..Default::default()
            },
        )
        .await;

        let scifi_cand = add_media(
            &db,
            NewMedia {
                title: "Tenet",
                kind: "movie",
                rating: Some(7.5),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, scifi_cand, &["Sci-Fi", "Thriller"]).await;

        let cozy_cand = add_media(
            &db,
            NewMedia {
                title: "Paddington",
                kind: "movie",
                rating: Some(8.1),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, cozy_cand, &["Comedy", "Family"]).await;

        let gem_cand = add_media(
            &db,
            NewMedia {
                title: "Hidden Masterpiece",
                kind: "movie",
                rating: Some(8.4),
                ..Default::default()
            },
        )
        .await;
        add_tags(&db, gem_cand, &["Documentary"]).await;

        // Mood filter: cozy only returns Paddington
        let cozy =
            compute_recommendations(&db, user, 10, Some(RecommendationMood::Cozy))
                .await
                .unwrap();
        assert_eq!(
            cozy.items
                .len(),
            1
        );
        assert_eq!(cozy.items[0].title, "Paddington");

        // Shelves with limit=1 so Top Picks only takes Tenet, leaving Hidden Gems populated
        let shelves = compute_recommendation_shelves(&db, user, 1)
            .await
            .unwrap();
        let keys: Vec<&str> = shelves
            .shelves
            .iter()
            .map(|s| {
                s.key
                    .as_str()
            })
            .collect();
        assert_eq!(keys[0], "top-picks");
        assert!(
            keys.iter()
                .any(|k| k.starts_with("because-you-liked-"))
        );
        assert!(keys.contains(&"hidden-gems"));

        let because = shelves
            .shelves
            .iter()
            .find(|s| {
                s.key
                    .starts_with("because-you-liked-")
            })
            .unwrap();
        assert_eq!(because.title, "Because you liked Inception");
        assert_eq!(because.items[0].title, "Tenet");

        let gems = shelves
            .shelves
            .iter()
            .find(|s| s.key == "hidden-gems")
            .unwrap();
        assert!(
            gems.items
                .iter()
                .all(|i| i.title != "Tenet")
        );
        assert!(
            gems.items
                .iter()
                .all(|i| i
                    .rating
                    .unwrap_or(0.0)
                    >= 7.2)
        );
    }
}
