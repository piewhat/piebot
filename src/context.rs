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
    voice::{livekit_connect::LiveKitConnectConfig, youtube::Catalog, ytdlp::YtdlpResolver},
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
    /// `catalog` is `None` when the music server is not configured; the
    /// music commands then reply "Music is not configured on this bot."
    /// `ytdlp` resolves the direct media stream URLs (it is only used when
    /// `catalog` is present).
    #[must_use]
    pub fn new(
        db: sqlx::PgPool,
        catalog: Option<Catalog>,
        ytdlp: YtdlpResolver,
        livekit: LiveKitConnectConfig,
    ) -> Self {
        Self {
            db,
            admin_cache: dashmap::DashMap::new(),
            voice: crate::voice::VoiceSessionManager::spawn(catalog, ytdlp, livekit),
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

/// How long the guild of a `!remove` listing DM is remembered for.
///
/// Long enough to read the list and answer in the DM, short enough that a DM
/// sent hours later does not silently act on a server the caller has forgotten
/// about.
pub const REMOVE_DM_CONTEXT_TTL: Duration = Duration::from_secs(900);

/// The guild remembered for a user's DM `!remove`, with an expiry.
#[derive(Debug, Clone, Copy)]
pub struct RememberedGuild {
    /// The guild the listing DM was generated for.
    pub guild_id: Id<GuildMarker>,
    /// When the memory expires.
    pub expires: Instant,
}

impl RememberedGuild {
    /// Creates a new memory with [`REMOVE_DM_CONTEXT_TTL`].
    #[must_use]
    pub fn new(guild_id: Id<GuildMarker>) -> Self {
        Self {
            guild_id,
            expires: Instant::now() + REMOVE_DM_CONTEXT_TTL,
        }
    }

    /// Whether the memory is still fresh.
    #[must_use]
    pub fn is_fresh(&self) -> bool {
        Instant::now() < self.expires
    }
}

/// Per-user memory of which guild a `!remove` numbered-list DM belongs to.
///
/// Wisdom and quotes are guild-scoped (their primary key includes the guild),
/// so `!remove wisdom 3` typed in a DM has no guild of its own. The bot DMs
/// the listing from a guild command, and remembers that guild here; the DM
/// command then resolves the server from this memory. Bounded by pruning
/// expired entries whenever a new one is recorded, and read paths treat an
/// expired entry as absent.
#[derive(Debug, Default)]
pub struct RemoveDmContexts {
    /// User -> the guild of the most recent listing DM sent to them.
    guilds: dashmap::DashMap<Id<UserMarker>, RememberedGuild>,
}

impl RemoveDmContexts {
    /// Records that the user's most recent `!remove` listing DM was generated
    /// for `guild_id`, dropping any expired memories on the way.
    pub fn remember(&self, user_id: Id<UserMarker>, guild_id: Id<GuildMarker>) {
        let now = Instant::now();
        self.guilds.retain(|_, remembered| now < remembered.expires);
        self.guilds.insert(user_id, RememberedGuild::new(guild_id));
    }

    /// The guild remembered for `user_id`, or `None` when nothing was
    /// remembered or the memory has expired (an expired entry is dropped).
    #[must_use]
    pub fn lookup(&self, user_id: Id<UserMarker>) -> Option<Id<GuildMarker>> {
        let remembered = *self.guilds.get(&user_id)?;
        if remembered.is_fresh() {
            return Some(remembered.guild_id);
        }
        self.guilds.remove(&user_id);
        None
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
    /// Arrow-paged `!quotes` / `!wisdoms` listing messages, keyed by the bot's
    /// reply message.
    pub paged_listings: crate::commands::PagedListingState,
    /// Which guild each user's most recent `!remove` listing DM came from,
    /// so `!remove` works in that DM.
    pub remove_contexts: RemoveDmContexts,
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
            paged_listings: crate::commands::PagedListingState::default(),
            remove_contexts: RemoveDmContexts::default(),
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

    use fluxer_neptunium::model::id::{
        Id,
        marker::{GuildMarker, MessageMarker, UserMarker},
    };

    use super::{CachedStarboardChannel, RememberedGuild, RemoveDmContexts, StarboardState};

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

    #[test]
    fn remove_dm_context_remembers_the_latest_listing_guild() {
        let contexts = RemoveDmContexts::default();
        let user = Id::<UserMarker>::new(10);

        // Nothing remembered yet: a DM `!remove` has no server to act on.
        assert_eq!(contexts.lookup(user), None);

        contexts.remember(user, Id::<GuildMarker>::new(1));
        assert_eq!(contexts.lookup(user), Some(Id::<GuildMarker>::new(1)));

        // A newer listing in another server replaces the remembered guild.
        contexts.remember(user, Id::<GuildMarker>::new(2));
        assert_eq!(contexts.lookup(user), Some(Id::<GuildMarker>::new(2)));

        // Memories are per user.
        assert_eq!(contexts.lookup(Id::<UserMarker>::new(11)), None);
    }

    #[test]
    fn remove_dm_context_treats_an_expired_memory_as_absent() {
        let contexts = RemoveDmContexts::default();
        let user = Id::<UserMarker>::new(10);
        contexts.remember(user, Id::<GuildMarker>::new(1));

        // Simulate the memory ageing past its TTL.
        contexts.guilds.insert(
            user,
            RememberedGuild {
                guild_id: Id::new(1),
                expires: std::time::Instant::now() - std::time::Duration::from_secs(1),
            },
        );

        assert_eq!(contexts.lookup(user), None);
        // The expired entry is dropped on lookup, not kept forever.
        assert!(!contexts.guilds.contains_key(&user));
    }
}
