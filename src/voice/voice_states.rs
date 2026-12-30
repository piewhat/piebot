//! Gateway voice-state tracking, used to resolve `!join` with no target to
//! the caller's current voice channel.
//!
//! Fluxer (like Discord) sends `VOICE_STATE_UPDATE` events whenever any
//! user joins, moves, or leaves a voice channel, and `GUILD_CREATE`
//! carries the full snapshot of who is already in voice when the bot
//! (re)joins a guild. This tracker folds both into a
//! `user -> (guild, channel)` map so command handlers can answer "where
//! is the user right now?" without a REST round-trip.
//!
//! The tracker is a plain shared map with interior mutability; updates are
//! fire-and-forget from event handlers and reads are cheap.

use std::sync::Arc;

use fluxer_neptunium::model::{
    gateway::{payload::incoming::VoiceStateUpdateIncoming, voice_state::VoiceState},
    id::{
        Id,
        marker::{ChannelMarker, GuildMarker, UserMarker},
    },
};

/// A (guild, channel) pair identifying where a user is in voice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VoiceLocation {
    /// The guild whose voice channel this is.
    pub guild_id: Id<GuildMarker>,
    /// The voice channel the user occupies.
    pub channel_id: Id<ChannelMarker>,
}

/// Tracks which voice channel each user is in, per guild.
#[derive(Debug, Default)]
pub struct VoiceStateTracker {
    /// `user_id -> voice location`. Users who leave (or whose channel goes
    /// `None`) are removed.
    states: dashmap::DashMap<Id<UserMarker>, VoiceLocation>,
}

impl VoiceStateTracker {
    /// Folds a `VOICE_STATE_UPDATE` event into the map.
    ///
    /// A guild-less event with a channel is a DM/group call, which this
    /// tracker does not follow - but it must not erase the user's tracked
    /// guild channel either (a DM call and a guild voice channel are
    /// independent). The user is removed only when they actually left voice.
    pub fn apply(&self, event: &VoiceStateUpdateIncoming) {
        let Some(guild_id) = event.guild_id else {
            if event.channel_id.is_some() {
                // A DM/group call update: keep the guild entry as-is.
                return;
            }
            // Guild-less and channel-less: the user left voice everywhere
            // we could have tracked them.
            self.states.remove(&event.user_id);
            return;
        };
        let Some(channel_id) = event.channel_id else {
            // Left the guild's voice channel.
            self.states.remove(&event.user_id);
            return;
        };
        self.states.insert(
            event.user_id,
            VoiceLocation {
                guild_id,
                channel_id,
            },
        );
    }

    /// Folds a `GUILD_CREATE` snapshot into the map, seeding the guild's
    /// current voice occupancy.
    pub fn apply_snapshot(&self, guild_id: Id<GuildMarker>, states: &[VoiceState]) {
        for state in states {
            if let Some(channel_id) = state.channel_id {
                self.states.insert(
                    state.user_id,
                    VoiceLocation {
                        guild_id,
                        channel_id,
                    },
                );
            } else {
                self.states.remove(&state.user_id);
            }
        }
    }

    /// The voice channel `user_id` is currently in, if any.
    #[must_use]
    pub fn channel_of(&self, user_id: Id<UserMarker>) -> Option<VoiceLocation> {
        self.states.get(&user_id).map(|hit| *hit)
    }

    /// Drops every tracked state for a guild (used when the bot leaves a
    /// guild, so stale entries do not resolve to dead channels).
    pub fn clear_guild(&self, guild_id: Id<GuildMarker>) {
        self.states
            .retain(|_, location| location.guild_id != guild_id);
    }
}

/// Shared handle to the tracker; cloning is cheap (one `Arc`).
#[derive(Clone, Default)]
pub struct VoiceStateRegistry {
    inner: Arc<VoiceStateTracker>,
}

impl VoiceStateRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Folds a `VOICE_STATE_UPDATE` event in.
    pub fn voice_state_update(&self, event: &VoiceStateUpdateIncoming) {
        self.inner.apply(event);
    }

    /// Folds a `GUILD_CREATE` voice-state snapshot in.
    pub fn guild_snapshot(&self, guild_id: Id<GuildMarker>, states: &[VoiceState]) {
        self.inner.apply_snapshot(guild_id, states);
    }

    /// The voice channel `user_id` is currently in, if any.
    #[must_use]
    pub fn channel_of(&self, user_id: Id<UserMarker>) -> Option<VoiceLocation> {
        self.inner.channel_of(user_id)
    }

    /// Drops every tracked state for a guild (used when the guild is
    /// deleted, so stale entries do not resolve to dead channels).
    pub fn clear_guild(&self, guild_id: Id<GuildMarker>) {
        self.inner.clear_guild(guild_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluxer_neptunium::model::id::Id;

    fn user(id: u64) -> Id<UserMarker> {
        Id::new(id)
    }

    fn guild(id: u64) -> Id<GuildMarker> {
        Id::new(id)
    }

    fn channel(id: u64) -> Id<ChannelMarker> {
        Id::new(id)
    }

    #[test]
    fn tracks_join_and_move() {
        let registry = VoiceStateRegistry::new();
        let event = VoiceStateUpdateIncoming {
            guild_id: Some(guild(1)),
            channel_id: Some(channel(10)),
            user_id: user(42),
            connection_id: "conn".to_string(),
            session_id: None,
            member: None,
            deaf: false,
            mute: false,
            self_deaf: false,
            self_mute: false,
            self_video: false,
            self_stream: false,
            is_mobile: false,
            viewer_stream_keys: None,
            version: 1,
        };
        registry.voice_state_update(&event);
        assert_eq!(
            registry.channel_of(user(42)),
            Some(VoiceLocation {
                guild_id: guild(1),
                channel_id: channel(10)
            })
        );

        // Move to another channel.
        let mut moved = event;
        moved.channel_id = Some(channel(11));
        moved.version = 2;
        registry.voice_state_update(&moved);
        assert_eq!(
            registry.channel_of(user(42)),
            Some(VoiceLocation {
                guild_id: guild(1),
                channel_id: channel(11)
            })
        );
    }

    #[test]
    fn leave_removes_the_user() {
        let registry = VoiceStateRegistry::new();
        let event = VoiceStateUpdateIncoming {
            guild_id: Some(guild(1)),
            channel_id: Some(channel(10)),
            user_id: user(42),
            connection_id: "conn".to_string(),
            session_id: None,
            member: None,
            deaf: false,
            mute: false,
            self_deaf: false,
            self_mute: false,
            self_video: false,
            self_stream: false,
            is_mobile: false,
            viewer_stream_keys: None,
            version: 1,
        };
        registry.voice_state_update(&event);
        assert!(registry.channel_of(user(42)).is_some());

        // channel_id None = left voice.
        let mut left = event;
        left.channel_id = None;
        registry.voice_state_update(&left);
        assert!(registry.channel_of(user(42)).is_none());
    }

    fn update_event(
        guild_id: Option<Id<GuildMarker>>,
        channel_id: Option<Id<ChannelMarker>>,
        user_id: Id<UserMarker>,
    ) -> VoiceStateUpdateIncoming {
        VoiceStateUpdateIncoming {
            guild_id,
            channel_id,
            user_id,
            connection_id: "conn".to_string(),
            session_id: None,
            member: None,
            deaf: false,
            mute: false,
            self_deaf: false,
            self_mute: false,
            self_video: false,
            self_stream: false,
            is_mobile: false,
            viewer_stream_keys: None,
            version: 1,
        }
    }

    #[test]
    fn a_dm_call_update_does_not_drop_the_guild_entry() {
        let registry = VoiceStateRegistry::new();
        registry.voice_state_update(&update_event(Some(guild(1)), Some(channel(10)), user(42)));
        let before = registry.channel_of(user(42));
        assert!(before.is_some());

        // DM call: no guild, but a channel. The guild entry must survive.
        registry.voice_state_update(&update_event(None, Some(channel(99)), user(42)));
        assert_eq!(registry.channel_of(user(42)), before);

        // A guild-less leave (no channel either) does remove the entry.
        registry.voice_state_update(&update_event(None, None, user(42)));
        assert_eq!(registry.channel_of(user(42)), None);
    }

    #[test]
    fn snapshot_seeds_and_clear() {
        let registry = VoiceStateRegistry::new();
        let states = vec![VoiceState {
            guild_id: Some(guild(1)),
            channel_id: Some(channel(10)),
            user_id: user(42),
            connection_id: None,
            session_id: None,
            member: None,
            mute: false,
            deaf: false,
            self_mute: false,
            self_deaf: false,
            self_video: false,
            self_stream: false,
            is_mobile: false,
            viewer_stream_keys: None,
            version: None,
        }];
        registry.guild_snapshot(guild(1), &states);
        assert!(registry.channel_of(user(42)).is_some());

        registry.clear_guild(guild(1));
        assert!(registry.channel_of(user(42)).is_none());
    }
}
