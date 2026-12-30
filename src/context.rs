//! Shared bot state, split into immutable configuration, services, and
//! per-feature mutable state.

use std::time::{Duration, Instant};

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
    voice::{lavalink::LavalinkClient, livekit_connect::LiveKitConnectConfig},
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
    #[must_use]
    pub fn new(
        db: sqlx::PgPool,
        lavalink: Option<LavalinkClient>,
        livekit: LiveKitConnectConfig,
    ) -> Self {
        Self {
            db,
            admin_cache: dashmap::DashMap::new(),
            voice: crate::voice::VoiceSessionManager::spawn(lavalink, livekit),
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
    /// Cache of guild ID -> starboard channel ID.
    pub channels: dashmap::DashMap<Id<GuildMarker>, Id<ChannelMarker>>,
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
}

impl BotContext {
    /// Creates a new context.
    #[must_use]
    pub fn new(config: Config, services: Services) -> Self {
        Self {
            config,
            services,
            starboard: StarboardState::default(),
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

    /// Whether the user may delete other members' messages (`!clear`): the
    /// guild owner, an administrator, or a member with the MANAGE_MESSAGES
    /// permission.
    pub async fn can_manage_messages(
        &self,
        fluxer: &Context,
        guild_id: Id<GuildMarker>,
        user_id: Id<UserMarker>,
    ) -> bool {
        let perms = self.effective_permissions(fluxer, guild_id, user_id).await;
        perms.contains(Permissions::ADMINISTRATOR) || perms.contains(Permissions::MANAGE_MESSAGES)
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
