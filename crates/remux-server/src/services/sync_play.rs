use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::ws::WsEvent;

/// Idle REST-only memberships (no active WebSocket connection and no activity
/// for this duration) are automatically pruned so abandoned rooms never leak.
const ABANDONED_MEMBERSHIP_TTL_MINUTES: i64 = 30;

/// Stable per-device authenticated session key.
pub fn session_key(user_id: Uuid, device_id: &str) -> String {
    format!("{user_id}:{device_id}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncPlayError {
    InvalidGroupName,
    GroupNotFound,
    NotInGroup,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupState {
    Idle,
    Waiting,
    Playing,
    Paused,
}

impl GroupState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "Idle",
            Self::Waiting => "Waiting",
            Self::Playing => "Playing",
            Self::Paused => "Paused",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct GroupInfoDto {
    #[serde(with = "remux_utils::uuid_serde")]
    pub group_id: Uuid,
    pub group_name: String,
    pub participants: Vec<String>,
    pub state: String,
    pub last_updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct PlaylistItemDto {
    #[serde(with = "remux_utils::uuid_serde")]
    pub item_id: Uuid,
    #[serde(with = "remux_utils::uuid_serde")]
    pub playlist_item_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct MemberInfo {
    pub session_key: String,
    pub user_id: Uuid,
    pub username: String,
    pub ready: bool,
    pub last_seen_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
struct Group {
    id: Uuid,
    name: String,
    members: HashMap<String, MemberInfo>,
    state: GroupState,
    position_ticks: i64,
    playlist: Vec<PlaylistItemDto>,
    playing_item_index: usize,
    last_updated_at: DateTime<Utc>,
}

impl Group {
    fn to_dto(&self) -> GroupInfoDto {
        let mut participants: Vec<String> = self
            .members
            .values()
            .map(|m| {
                m.username
                    .clone()
            })
            .collect();
        participants.sort();
        GroupInfoDto {
            group_id: self.id,
            group_name: self
                .name
                .clone(),
            participants,
            state: self
                .state
                .as_str()
                .to_string(),
            last_updated_at: self.last_updated_at,
        }
    }

    fn member_sessions(&self) -> Vec<String> {
        self.members
            .keys()
            .cloned()
            .collect()
    }

    fn current_playlist_item_id(&self) -> Option<Uuid> {
        self.playlist
            .get(self.playing_item_index)
            .map(|e| e.playlist_item_id)
    }

    /// Authoritative current playback position: projects elapsed wall-clock
    /// time forward while `GroupState::Playing` so Pause/Unpause/Join never
    /// rewind clients to a stale seek/start timestamp.
    fn projected_position_ticks(&self, now: DateTime<Utc>) -> i64 {
        if self.state == GroupState::Playing {
            let elapsed_ns = (now - self.last_updated_at)
                .num_nanoseconds()
                .unwrap_or(0)
                .max(0);
            let elapsed_ticks = elapsed_ns / 100;
            self.position_ticks
                .saturating_add(elapsed_ticks)
        } else {
            self.position_ticks
        }
    }

    fn play_queue_payload(
        &self,
        now: DateTime<Utc>,
        reason: &str,
    ) -> serde_json::Value {
        let playlist_item_id = self
            .current_playlist_item_id()
            .unwrap_or_else(Uuid::nil)
            .simple()
            .to_string();
        json!({
            "GroupId": self.id.simple().to_string(),
            "Type": "PlayQueue",
            "Data": {
                "Playlist": self.playlist,
                "PlayingItemIndex": self.playing_item_index,
                "PlayingItemPosition": self.playing_item_index,
                "StartPositionTicks": self.projected_position_ticks(now),
                "PlaylistItemId": playlist_item_id,
                "IsPlaying": self.state == GroupState::Playing,
                "Reason": reason,
            },
        })
    }

    fn state_update_payload(
        &self,
        now: DateTime<Utc>,
        reason: &str,
    ) -> serde_json::Value {
        let playlist_item_id = self
            .current_playlist_item_id()
            .unwrap_or_else(Uuid::nil)
            .simple()
            .to_string();
        json!({
            "GroupId": self.id.simple().to_string(),
            "Type": "StateUpdate",
            "Data": {
                "Reason": reason,
                "State": self.state.as_str(),
                "PositionTicks": self.projected_position_ticks(now),
                "PlaylistItemId": playlist_item_id,
                "When": now,
            },
        })
    }

    fn command_payload(
        &self,
        cmd: SyncPlayCommandKind,
        when: DateTime<Utc>,
    ) -> serde_json::Value {
        let playlist_item_id = self
            .current_playlist_item_id()
            .unwrap_or_else(Uuid::nil)
            .simple()
            .to_string();
        json!({
            "GroupId": self.id.simple().to_string(),
            "Command": cmd.as_str(),
            "When": when,
            "EmittedAt": when,
            "PositionTicks": self.position_ticks,
            "PlaylistItemId": playlist_item_id,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncPlayCommandKind {
    Unpause,
    Pause,
    Seek { position_ticks: i64 },
    Stop,
}

impl SyncPlayCommandKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unpause => "Unpause",
            Self::Pause => "Pause",
            Self::Seek { .. } => "Seek",
            Self::Stop => "Stop",
        }
    }
}

#[derive(Default)]
struct SyncPlayInner {
    groups: HashMap<Uuid, Group>,
    session_group: HashMap<String, Uuid>,
    ws_connections: HashMap<String, usize>,
}

#[derive(Clone, Default)]
pub struct SyncPlayManager {
    inner: Arc<RwLock<SyncPlayInner>>,
}

/// Validates and normalizes a SyncPlay room name:
/// - trims leading/trailing whitespace
/// - must be 1..=48 Unicode scalar values
/// - rejects ASCII/Unicode control characters
pub fn sanitize_group_name(raw: &str) -> Result<String, SyncPlayError> {
    let trimmed = raw.trim();
    let len = trimmed
        .chars()
        .count();
    if len == 0 || len > 48 {
        return Err(SyncPlayError::InvalidGroupName);
    }
    if trimmed
        .chars()
        .any(|c| c.is_control())
    {
        return Err(SyncPlayError::InvalidGroupName);
    }
    Ok(trimmed.to_string())
}

fn dispatch_events(ws_tx: Option<&broadcast::Sender<WsEvent>>, events: Vec<WsEvent>) {
    if let Some(tx) = ws_tx {
        for event in events {
            let _ = tx.send(event);
        }
    }
}

impl SyncPlayManager {
    pub fn on_ws_connect(&self, session_key: &str) {
        let mut inner = self
            .inner
            .write()
            .unwrap();
        *inner
            .ws_connections
            .entry(session_key.to_string())
            .or_insert(0) += 1;
        if let Some(group_id) = inner
            .session_group
            .get(session_key)
            .copied()
            && let Some(group) = inner
                .groups
                .get_mut(&group_id)
            && let Some(member) = group
                .members
                .get_mut(session_key)
        {
            member.last_seen_at = Utc::now();
        }
    }

    /// Decrements the active WS socket count for `session_key`. Only removes the
    /// session from its SyncPlay room when its last socket closes.
    pub fn on_ws_disconnect(
        &self,
        session_key: &str,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) {
        let mut inner = self
            .inner
            .write()
            .unwrap();
        let remaining_sockets = match inner
            .ws_connections
            .get_mut(session_key)
        {
            Some(count) if *count > 1 => {
                *count -= 1;
                *count
            }
            Some(_) => {
                inner
                    .ws_connections
                    .remove(session_key);
                0
            }
            None => 0,
        };
        if remaining_sockets == 0 {
            let events = Self::leave_locked(&mut inner, session_key, Utc::now());
            dispatch_events(ws_tx, events);
        }
    }

    pub fn list_groups(
        &self,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) -> Vec<GroupInfoDto> {
        let mut inner = self
            .inner
            .write()
            .unwrap();
        let pruned_events = Self::prune_abandoned_locked(&mut inner, Utc::now());
        dispatch_events(ws_tx, pruned_events);
        let mut list: Vec<GroupInfoDto> = inner
            .groups
            .values()
            .map(Group::to_dto)
            .collect();
        list.sort_by(|a, b| {
            a.group_name
                .cmp(&b.group_name)
        });
        list
    }

    pub fn create_group(
        &self,
        session_key: String,
        user_id: Uuid,
        username: String,
        name: &str,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) -> Result<GroupInfoDto, SyncPlayError> {
        let clean_name = sanitize_group_name(name)?;
        let mut inner = self
            .inner
            .write()
            .unwrap();
        let now = Utc::now();
        let mut events = Self::prune_abandoned_locked(&mut inner, now);
        events.extend(Self::leave_locked(&mut inner, &session_key, now));

        let group_id = Uuid::new_v4();
        let mut members = HashMap::new();
        members.insert(
            session_key.clone(),
            MemberInfo {
                session_key: session_key.clone(),
                user_id,
                username,
                ready: true,
                last_seen_at: now,
            },
        );
        let group = Group {
            id: group_id,
            name: clean_name,
            members,
            state: GroupState::Idle,
            position_ticks: 0,
            playlist: Vec::new(),
            playing_item_index: 0,
            last_updated_at: now,
        };
        let dto = group.to_dto();
        inner
            .groups
            .insert(group_id, group);
        inner
            .session_group
            .insert(session_key.clone(), group_id);

        events.push(WsEvent::SyncPlayGroupUpdate {
            target_sessions: vec![session_key],
            data: json!({
                "GroupId": dto.group_id.simple().to_string(),
                "Type": "GroupJoined",
                "Data": &dto,
            }),
        });
        dispatch_events(ws_tx, events);
        Ok(dto)
    }

    pub fn join_group(
        &self,
        session_key: String,
        user_id: Uuid,
        username: String,
        group_id: Uuid,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) -> Result<GroupInfoDto, SyncPlayError> {
        let mut inner = self
            .inner
            .write()
            .unwrap();
        let now = Utc::now();

        if !inner
            .groups
            .contains_key(&group_id)
        {
            return Err(SyncPlayError::GroupNotFound);
        }

        let mut events = if inner
            .session_group
            .get(&session_key)
            .copied()
            != Some(group_id)
        {
            Self::leave_locked(&mut inner, &session_key, now)
        } else {
            Vec::new()
        };

        let group = inner
            .groups
            .get_mut(&group_id)
            .ok_or(SyncPlayError::GroupNotFound)?;
        let existing_sessions: Vec<String> = group
            .members
            .keys()
            .filter(|k| *k != &session_key)
            .cloned()
            .collect();

        group
            .members
            .insert(
                session_key.clone(),
                MemberInfo {
                    session_key: session_key.clone(),
                    user_id,
                    username: username.clone(),
                    ready: false,
                    last_seen_at: now,
                },
            );
        group.position_ticks = group.projected_position_ticks(now);
        group.last_updated_at = now;

        let dto = group.to_dto();
        let group_id_str = dto
            .group_id
            .simple()
            .to_string();
        if !existing_sessions.is_empty() {
            events.push(WsEvent::SyncPlayGroupUpdate {
                target_sessions: existing_sessions,
                data: json!({
                    "GroupId": group_id_str,
                    "Type": "UserJoined",
                    "Data": username,
                }),
            });
        }
        events.push(WsEvent::SyncPlayGroupUpdate {
            target_sessions: vec![session_key.clone()],
            data: json!({
                "GroupId": group_id_str,
                "Type": "GroupJoined",
                "Data": &dto,
            }),
        });
        events.push(WsEvent::SyncPlayGroupUpdate {
            target_sessions: vec![session_key.clone()],
            data: group.play_queue_payload(now, "NewPlaylist"),
        });

        inner
            .session_group
            .insert(session_key, group_id);

        dispatch_events(ws_tx, events);
        Ok(dto)
    }

    pub fn leave_group(
        &self,
        session_key: &str,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) {
        let mut inner = self
            .inner
            .write()
            .unwrap();
        let events = Self::leave_locked(&mut inner, session_key, Utc::now());
        dispatch_events(ws_tx, events);
    }

    pub fn set_new_queue(
        &self,
        session_key: &str,
        playing_queue: Vec<Uuid>,
        playing_item_position: usize,
        start_position_ticks: i64,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) -> Result<(), SyncPlayError> {
        let mut inner = self
            .inner
            .write()
            .unwrap();
        let now = Utc::now();
        let group_id = inner
            .session_group
            .get(session_key)
            .copied()
            .ok_or(SyncPlayError::NotInGroup)?;
        let group = inner
            .groups
            .get_mut(&group_id)
            .ok_or(SyncPlayError::NotInGroup)?;

        let playlist: Vec<PlaylistItemDto> = playing_queue
            .into_iter()
            .map(|item_id| PlaylistItemDto {
                item_id,
                playlist_item_id: Uuid::new_v4(),
            })
            .collect();
        let bounded_index = if playlist.is_empty() {
            0
        } else {
            playing_item_position.min(playlist.len() - 1)
        };
        group.playlist = playlist;
        group.playing_item_index = bounded_index;
        group.position_ticks = start_position_ticks.max(0);
        group.last_updated_at = now;
        for member in group
            .members
            .values_mut()
        {
            member.ready = false;
            if member.session_key == session_key {
                member.last_seen_at = now;
            }
        }
        group.state = if group
            .playlist
            .is_empty()
        {
            GroupState::Idle
        } else {
            GroupState::Waiting
        };

        let targets = group.member_sessions();
        let events = vec![
            WsEvent::SyncPlayGroupUpdate {
                target_sessions: targets.clone(),
                data: group.play_queue_payload(now, "NewPlaylist"),
            },
            WsEvent::SyncPlayGroupUpdate {
                target_sessions: targets,
                data: group.state_update_payload(now, "NewPlaylist"),
            },
        ];
        dispatch_events(ws_tx, events);
        Ok(())
    }

    /// Marks the caller ready for the current transition barrier.
    /// Deliberately does NOT overwrite authoritative room `position_ticks` or
    /// `playlist_item_id` with client-supplied payload values.
    pub fn set_ready(
        &self,
        session_key: &str,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) {
        let mut inner = self
            .inner
            .write()
            .unwrap();
        let now = Utc::now();
        let Some(group_id) = inner
            .session_group
            .get(session_key)
            .copied()
        else {
            return;
        };
        let Some(group) = inner
            .groups
            .get_mut(&group_id)
        else {
            return;
        };
        if let Some(member) = group
            .members
            .get_mut(session_key)
        {
            member.ready = true;
            member.last_seen_at = now;
        }

        let all_ready = group
            .members
            .values()
            .all(|m| m.ready);
        let mut events = Vec::new();
        let targets = group.member_sessions();

        if group.state == GroupState::Waiting && all_ready {
            group.state = GroupState::Playing;
            group.last_updated_at = now;
            events.push(WsEvent::SyncPlayGroupUpdate {
                target_sessions: targets.clone(),
                data: group.state_update_payload(now, "Ready"),
            });
            events.push(WsEvent::SyncPlayCommand {
                target_sessions: targets,
                data: group.command_payload(SyncPlayCommandKind::Unpause, now),
            });
        } else {
            events.push(WsEvent::SyncPlayGroupUpdate {
                target_sessions: targets,
                data: group.state_update_payload(now, "Ready"),
            });
        }
        dispatch_events(ws_tx, events);
    }

    pub fn command(
        &self,
        session_key: &str,
        cmd: SyncPlayCommandKind,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) -> Result<(), SyncPlayError> {
        let mut inner = self
            .inner
            .write()
            .unwrap();
        let now = Utc::now();
        let group_id = inner
            .session_group
            .get(session_key)
            .copied()
            .ok_or(SyncPlayError::NotInGroup)?;
        let group = inner
            .groups
            .get_mut(&group_id)
            .ok_or(SyncPlayError::NotInGroup)?;

        if let Some(member) = group
            .members
            .get_mut(session_key)
        {
            member.last_seen_at = now;
        }

        // Snapshot authoritative projected position before mutating state.
        let current_pos = group.projected_position_ticks(now);
        match cmd {
            SyncPlayCommandKind::Unpause => {
                group.position_ticks = current_pos;
                group.state = GroupState::Playing;
            }
            SyncPlayCommandKind::Pause => {
                group.position_ticks = current_pos;
                group.state = GroupState::Paused;
            }
            SyncPlayCommandKind::Seek { position_ticks } => {
                group.position_ticks = position_ticks.max(0);
            }
            SyncPlayCommandKind::Stop => {
                group.state = GroupState::Idle;
                group.position_ticks = 0;
            }
        }
        group.last_updated_at = now;

        let events = vec![WsEvent::SyncPlayCommand {
            target_sessions: group.member_sessions(),
            data: group.command_payload(cmd, now),
        }];
        dispatch_events(ws_tx, events);
        Ok(())
    }

    fn leave_locked(
        inner: &mut SyncPlayInner,
        session_key: &str,
        now: DateTime<Utc>,
    ) -> Vec<WsEvent> {
        let Some(group_id) = inner
            .session_group
            .remove(session_key)
        else {
            return Vec::new();
        };
        let Some(group) = inner
            .groups
            .get_mut(&group_id)
        else {
            return Vec::new();
        };
        let Some(left) = group
            .members
            .remove(session_key)
        else {
            return Vec::new();
        };
        group.position_ticks = group.projected_position_ticks(now);
        group.last_updated_at = now;

        let remaining_sessions = group.member_sessions();
        let group_id_str = group_id
            .simple()
            .to_string();
        let mut events = vec![WsEvent::SyncPlayGroupUpdate {
            target_sessions: vec![left.session_key],
            data: json!({
                "GroupId": group_id_str,
                "Type": "GroupLeft",
                "Data": group_id_str,
            }),
        }];

        if remaining_sessions.is_empty() {
            inner
                .groups
                .remove(&group_id);
        } else {
            events.push(WsEvent::SyncPlayGroupUpdate {
                target_sessions: remaining_sessions.clone(),
                data: json!({
                    "GroupId": group_id_str,
                    "Type": "UserLeft",
                    "Data": left.username,
                }),
            });
            // Re-evaluate the Waiting barrier when an unready member leaves.
            if group.state == GroupState::Waiting
                && group
                    .members
                    .values()
                    .all(|m| m.ready)
            {
                group.state = GroupState::Playing;
                group.last_updated_at = now;
                events.push(WsEvent::SyncPlayGroupUpdate {
                    target_sessions: remaining_sessions.clone(),
                    data: group.state_update_payload(now, "Ready"),
                });
                events.push(WsEvent::SyncPlayCommand {
                    target_sessions: remaining_sessions,
                    data: group.command_payload(SyncPlayCommandKind::Unpause, now),
                });
            }
        }
        events
    }

    fn prune_abandoned_locked(
        inner: &mut SyncPlayInner,
        now: DateTime<Utc>,
    ) -> Vec<WsEvent> {
        let cutoff = now - Duration::minutes(ABANDONED_MEMBERSHIP_TTL_MINUTES);
        let stale_sessions: Vec<String> = inner
            .groups
            .values()
            .flat_map(|g| {
                g.members
                    .values()
            })
            .filter(|m| {
                m.last_seen_at < cutoff
                    && inner
                        .ws_connections
                        .get(&m.session_key)
                        .copied()
                        .unwrap_or(0)
                        == 0
            })
            .map(|m| {
                m.session_key
                    .clone()
            })
            .collect();

        let mut events = Vec::new();
        for key in stale_sessions {
            events.extend(Self::leave_locked(inner, &key, now));
        }
        events
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_group_name_validates_bounds_and_control_chars() {
        assert_eq!(
            sanitize_group_name("  Movie Night  ").unwrap(),
            "Movie Night"
        );
        assert_eq!(
            sanitize_group_name(""),
            Err(SyncPlayError::InvalidGroupName)
        );
        assert_eq!(
            sanitize_group_name("   \t  "),
            Err(SyncPlayError::InvalidGroupName)
        );
        assert_eq!(
            sanitize_group_name("Bad\nName"),
            Err(SyncPlayError::InvalidGroupName)
        );
        assert_eq!(
            sanitize_group_name(&"a".repeat(49)),
            Err(SyncPlayError::InvalidGroupName)
        );
        assert_eq!(
            sanitize_group_name(&"a".repeat(48))
                .unwrap()
                .len(),
            48
        );
    }

    #[test]
    fn two_devices_same_user_are_independent_on_disconnect() {
        let mgr = SyncPlayManager::default();
        let (tx, _rx) = broadcast::channel(32);
        let user = Uuid::new_v4();
        let dev_a = session_key(user, "tv-living-room");
        let dev_b = session_key(user, "laptop-chrome");

        mgr.on_ws_connect(&dev_a);
        mgr.on_ws_connect(&dev_b);

        let group = mgr
            .create_group(
                dev_a.clone(),
                user,
                "alice".to_string(),
                "Dual Device",
                Some(&tx),
            )
            .unwrap();
        mgr.join_group(
            dev_b.clone(),
            user,
            "alice".to_string(),
            group.group_id,
            Some(&tx),
        )
        .unwrap();

        // Disconnecting Device A must NOT kick Device B.
        mgr.on_ws_disconnect(&dev_a, Some(&tx));
        let groups = mgr.list_groups(Some(&tx));
        assert_eq!(groups.len(), 1);
        assert_eq!(
            groups[0]
                .participants
                .len(),
            1
        );

        // Device B can still issue commands.
        assert!(
            mgr.command(&dev_b, SyncPlayCommandKind::Pause, Some(&tx))
                .is_ok()
        );

        // Only when Device B also disconnects is the room cleaned up.
        mgr.on_ws_disconnect(&dev_b, Some(&tx));
        assert!(
            mgr.list_groups(Some(&tx))
                .is_empty()
        );
    }

    #[test]
    fn playing_projects_authoritative_position_and_ready_does_not_clobber_queue() {
        let mgr = SyncPlayManager::default();
        let (tx, mut rx) = broadcast::channel(64);
        let u1 = Uuid::new_v4();
        let u2 = Uuid::new_v4();
        let s1 = session_key(u1, "dev-1");
        let s2 = session_key(u2, "dev-2");

        let group = mgr
            .create_group(s1.clone(), u1, "alice".to_string(), "Queue Room", Some(&tx))
            .unwrap();
        mgr.join_group(s2.clone(), u2, "bob".to_string(), group.group_id, Some(&tx))
            .unwrap();

        let item_id = Uuid::new_v4();
        mgr.set_new_queue(&s1, vec![item_id], 0, 100_000_000, Some(&tx))
            .unwrap();

        // Capture the authoritative playlist_item_id created by set_new_queue.
        let expected_playlist_item_id = {
            let inner = mgr
                .inner
                .read()
                .unwrap();
            inner.groups[&group.group_id]
                .current_playlist_item_id()
                .expect("playlist item id")
        };

        // s1 becomes ready; room stays Waiting because s2 isn't ready yet.
        mgr.set_ready(&s1, Some(&tx));
        assert_eq!(
            mgr.inner
                .read()
                .unwrap()
                .groups[&group.group_id]
                .state,
            GroupState::Waiting
        );

        // s2 disconnects while Waiting -> barrier re-evaluates and transitions to Playing!
        while rx
            .try_recv()
            .is_ok()
        {}
        mgr.leave_group(&s2, Some(&tx));
        assert_eq!(
            mgr.inner
                .read()
                .unwrap()
                .groups[&group.group_id]
                .state,
            GroupState::Playing
        );
        // Verify playlist_item_id and position_ticks were never clobbered.
        {
            let inner = mgr
                .inner
                .read()
                .unwrap();
            let g = &inner.groups[&group.group_id];
            assert_eq!(
                g.current_playlist_item_id(),
                Some(expected_playlist_item_id)
            );
            assert_eq!(g.position_ticks, 100_000_000);
        }

        // Simulate 5 seconds elapsed while Playing and verify Pause projects position forward.
        {
            let mut inner = mgr
                .inner
                .write()
                .unwrap();
            let g = inner
                .groups
                .get_mut(&group.group_id)
                .unwrap();
            g.last_updated_at = Utc::now() - Duration::seconds(5);
        }
        while rx
            .try_recv()
            .is_ok()
        {}
        mgr.command(&s1, SyncPlayCommandKind::Pause, Some(&tx))
            .unwrap();

        let paused_pos = mgr
            .inner
            .read()
            .unwrap()
            .groups[&group.group_id]
            .position_ticks;
        assert!(
            paused_pos >= 149_000_000,
            "expected projected position >= 149_000_000 ticks, got {paused_pos}"
        );

        let evt = rx
            .try_recv()
            .expect("Pause WS event");
        match evt {
            WsEvent::SyncPlayCommand { data, .. } => {
                assert_eq!(data["Command"], "Pause");
                assert_eq!(
                    data["PlaylistItemId"],
                    expected_playlist_item_id
                        .simple()
                        .to_string()
                );
                assert!(
                    data.get("EmittedAt")
                        .is_some()
                );
                assert!(
                    data["PositionTicks"]
                        .as_i64()
                        .unwrap()
                        >= 149_000_000
                );
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn abandoned_rest_only_rooms_expire_after_ttl() {
        let mgr = SyncPlayManager::default();
        let u1 = Uuid::new_v4();
        let s1 = session_key(u1, "stale-dev");

        let group = mgr
            .create_group(s1.clone(), u1, "alice".to_string(), "Stale Room", None)
            .unwrap();

        // Backdate last_seen_at past TTL with 0 active WS connections.
        {
            let mut inner = mgr
                .inner
                .write()
                .unwrap();
            let member = inner
                .groups
                .get_mut(&group.group_id)
                .unwrap()
                .members
                .get_mut(&s1)
                .unwrap();
            member.last_seen_at =
                Utc::now() - Duration::minutes(ABANDONED_MEMBERSHIP_TTL_MINUTES + 1);
        }

        assert!(
            mgr.list_groups(None)
                .is_empty()
        );
    }
}
