//! Shared bot state, split into immutable configuration, services, and
//! per-feature mutable state.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use fluxer_neptunium::{
    model::{
        guild::permissions::Permissions,
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker, MessageMarker, UserMarker},
        },
        user::PartialUser,
    },
    prelude::*,
};

use crate::{
    base_url::BaseUrl,
    voice::{
        lavalink::LavalinkClient, livekit_connect::LiveKitConnectConfig, ytdlp::YtdlpResolver,
    },
};

/// Immutable configuration read from the environment at startup.
#[derive(Debug, Clone)]
pub struct Config {
    /// The command prefix (e.g. `!`).
    pub prefix: String,
    /// The bot's own user ID (for ignoring itself).
    pub user_id: Id<UserMarker>,
    /// Base URL of the Fluxer instance, used for links (message links,
    /// avatar URLs).
    pub instance_root: BaseUrl,
}

/// Long-lived services shared across handlers.
pub struct Services {
    /// Postgres connection pool.
    pub db: sqlx::PgPool,
    /// Cached admin-check results, keyed by (guild, user).
    pub admin_cache: dashmap::DashMap<(Id<GuildMarker>, Id<UserMarker>), AdminCheck>,
    /// The voice session supervisor, driving the LiveKit connection
    /// lifecycle and music playback.
    pub voice: crate::voice::VoiceSessionManager,
    /// Gateway voice-state tracking, used to resolve `!join` with no
    /// target to the caller's current voice channel.
    pub voice_states: crate::voice::voice_states::VoiceStateRegistry,
}

impl Services {
    /// Creates the service bundle.
    ///
    /// The voice supervisor is spawned as a tokio task, so this must be
    /// called from a tokio runtime (it is: `main` is `#[tokio::main]`).
    /// `lavalink` is `None` when the music server is not configured; the
    /// music commands then reply "Music is not configured on this bot."
    /// `ytdlp` resolves the direct media stream URLs (it is only used when
    /// `lavalink` is present).
    #[must_use]
    pub fn new(
        db: sqlx::PgPool,
        lavalink: Option<LavalinkClient>,
        ytdlp: YtdlpResolver,
        livekit: LiveKitConnectConfig,
    ) -> Self {
        Self {
            db,
            admin_cache: dashmap::DashMap::new(),
            voice: crate::voice::VoiceSessionManager::spawn(lavalink, ytdlp, livekit),
            voice_states: crate::voice::voice_states::VoiceStateRegistry::new(),
        }
    }
}

/// A cached permission-check result with a TTL.
#[derive(Debug, Clone, Copy)]
pub struct AdminCheck {
    /// The user's effective guild permissions.
    pub permissions: Permissions,
    /// When the result expires.
    pub expires: Instant,
}

impl AdminCheck {
    /// Creates a new cached result with the given TTL.
    #[must_use]
    pub fn new(permissions: Permissions, ttl: Duration) -> Self {
        Self {
            permissions,
            expires: Instant::now() + ttl,
        }
    }

    /// Whether the result is still fresh.
    #[must_use]
    pub fn is_fresh(&self) -> bool {
        Instant::now() < self.expires
    }
}

/// Per-feature mutable state for the starboard.
#[derive(Debug, Default)]
pub struct StarboardState {
    /// Tracks starboard entries: original message ID -> starboard message info.
    pub entries: dashmap::DashMap<Id<MessageMarker>, StarboardEntry>,
    /// Cache of guild ID -> starboard channel lookup, including misses.
    pub channels: dashmap::DashMap<Id<GuildMarker>, CachedStarboardChannel>,
    /// Per-message locks serializing starboard mutations (create / edit /
    /// delete) for a single original message. Reaction events are dispatched
    /// concurrently, so without this two reactions on the same message can
    /// both miss the entry lookup and both post a starboard message.
    ///
    /// Entries live as long as `entries` does (bounded by the number of
    /// distinct messages ever starboarded), so no eviction is attempted.
    message_locks: dashmap::DashMap<Id<MessageMarker>, Arc<tokio::sync::Mutex<()>>>,
}

impl StarboardState {
    /// Returns the lock that serializes starboard mutations for
    /// `message_id`. All callers for the same message get the same lock.
    #[must_use]
    pub fn message_lock(&self, message_id: Id<MessageMarker>) -> Arc<tokio::sync::Mutex<()>> {
        self.message_locks
            .entry(message_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
}

/// A cached starboard-channel lookup result, including a negative one.
///
/// Both hits and misses expire after [`STARBOARD_CHANNEL_CACHE_TTL`]: a guild
/// with no starboard channel should not re-list its channels on every star
/// reaction, but one may be created (or renamed) at any time.
#[derive(Debug, Clone, Copy)]
pub struct CachedStarboardChannel {
    /// The starboard channel, or `None` if the guild had none at lookup time.
    pub channel: Option<Id<ChannelMarker>>,
    /// When the cached result expires.
    pub expires: Instant,
}

/// How long a starboard-channel lookup result (positive or negative) is
/// trusted before the guild's channels are listed again.
pub const STARBOARD_CHANNEL_CACHE_TTL: Duration = Duration::from_secs(300);

impl CachedStarboardChannel {
    /// Creates a new cached result with [`STARBOARD_CHANNEL_CACHE_TTL`].
    #[must_use]
    pub fn new(channel: Option<Id<ChannelMarker>>) -> Self {
        Self {
            channel,
            expires: Instant::now() + STARBOARD_CHANNEL_CACHE_TTL,
        }
    }

    /// Whether the result is still fresh.
    #[must_use]
    pub fn is_fresh(&self) -> bool {
        Instant::now() < self.expires
    }
}

/// Information about a message that has been posted to the starboard.
#[derive(Debug, Clone, Copy)]
pub struct StarboardEntry {
    /// The starboard channel the entry lives in.
    pub channel_id: Id<ChannelMarker>,
    /// The starboard message that carries the entry.
    pub message_id: Id<MessageMarker>,
}

/// The full bot context: config + services + per-feature state.
pub struct BotContext {
    /// Immutable configuration.
    pub config: Config,
    /// Shared services.
    pub services: Services,
    /// Starboard state.
    pub starboard: StarboardState,
    /// Browsable `!image` result lists, keyed by the bot's reply message.
    pub image_results: crate::commands::ImageResultsState,
}

impl BotContext {
    /// Creates a new context.
    #[must_use]
    pub fn new(config: Config, services: Services) -> Self {
        Self {
            config,
            services,
            starboard: StarboardState::default(),
            image_results: crate::commands::ImageResultsState::default(),
        }
    }

    /// The user's effective guild permissions: all permissions for the guild
    /// owner, otherwise the union of the permissions of the roles the member
    /// holds plus the guild's managed `@everyone` role.
    ///
    /// Results are cached for a short TTL to avoid repeated HTTP calls. Fails
    /// closed: if the member or role lookup fails, the user has no permissions.
    async fn effective_permissions(
        &self,
        fluxer: &Context,
        guild_id: Id<GuildMarker>,
        user_id: Id<UserMarker>,
    ) -> Permissions {
        let key = (guild_id, user_id);

        // Check the cache first.
        if let Some(cached) = self.services.admin_cache.get(&key)
            && cached.is_fresh()
        {
            return cached.permissions;
        }

        // The guild owner may always manage entries.
        use fluxer_neptunium::http::endpoints::guild::GetGuildInformation;
        let is_owner = fluxer
            .get_http_client()
            .execute(GetGuildInformation { guild_id })
            .await
            .is_ok_and(|guild| guild.owner_id == user_id);

        if is_owner {
            self.services.admin_cache.insert(
                key,
                AdminCheck::new(Permissions::all(), Duration::from_secs(300)),
            );
            return Permissions::all();
        }

        // Fall back to a permission check via the guild member and role endpoints.
        use fluxer_neptunium::http::endpoints::guild::{GetGuildMember, ListGuildRoles};

        let (Ok(member), Ok(roles)) = tokio::join!(
            fluxer
                .get_http_client()
                .execute(GetGuildMember { guild_id, user_id }),
            fluxer
                .get_http_client()
                .execute(ListGuildRoles { guild_id }),
        ) else {
            return Permissions::empty();
        };

        // Guild members list @everyone implicitly; the managed-everyone role
        // (which carries ADMINISTRATOR for bot integrations) carries the guild ID.
        let mut perms = Permissions::empty();
        for role in &roles {
            let is_managed_everyone = u64::from(role.id) == u64::from(guild_id);
            if member.roles.contains(&role.id) || is_managed_everyone {
                perms |= role.permissions;
            }
        }

        self.services
            .admin_cache
            .insert(key, AdminCheck::new(perms, Duration::from_secs(300)));
        perms
    }

    /// Whether the user may manage other members' wisdom: either the
    /// guild owner or a member with the ADMINISTRATOR permission.
    pub async fn is_administrator(
        &self,
        fluxer: &Context,
        guild_id: Id<GuildMarker>,
        user_id: Id<UserMarker>,
    ) -> bool {
        self.effective_permissions(fluxer, guild_id, user_id)
            .await
            .contains(Permissions::ADMINISTRATOR)
    }
}

/// The display name of a user: global name if set, otherwise `username`.
#[must_use]
pub fn display_name(user: &PartialUser) -> String {
    user.global_name
        .clone()
        .unwrap_or_else(|| user.username.clone())
}

/// Fetches a user's display name, preferring the gateway cache.
pub async fn resolve_user_name(fluxer: &Context, user_id: Id<UserMarker>) -> String {
    if let Some(cached) = fluxer.cache.users.get(&user_id) {
        return display_name(&cached);
    }

    use fluxer_neptunium::http::endpoints::users::GetUserById;
    match fluxer
        .get_http_client()
        .execute(GetUserById { user_id })
        .await
    {
        Ok(user) => display_name(&user),
        Err(_) => format!("User {user_id}"),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use fluxer_neptunium::model::id::{Id, marker::MessageMarker};

    use super::{CachedStarboardChannel, StarboardState};

    #[test]
    fn channel_cache_distinguishes_hits_and_misses() {
        let hit = CachedStarboardChannel::new(Some(Id::new(7)));
        let miss = CachedStarboardChannel::new(None);

        assert_eq!(hit.channel, Some(Id::new(7)));
        assert_eq!(miss.channel, None);
        assert!(hit.is_fresh());
        assert!(miss.is_fresh());
    }

    #[test]
    fn message_lock_is_shared_per_message() {
        let state = StarboardState::default();

        let a = state.message_lock(Id::<MessageMarker>::new(1));
        let b = state.message_lock(Id::<MessageMarker>::new(1));
        let other = state.message_lock(Id::<MessageMarker>::new(2));

        assert!(Arc::ptr_eq(&a, &b), "same message must share a lock");
        assert!(
            !Arc::ptr_eq(&a, &other),
            "distinct messages must not share a lock"
        );
    }
}
