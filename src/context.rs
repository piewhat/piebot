use fluxer_neptunium::{
    model::{
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker, MessageMarker, UserMarker},
        },
        user::PartialUser,
    },
    prelude::*,
};

/// The bot's shared state: database pool and starboard bookkeeping.
pub struct BotContext {
    /// Postgres connection pool.
    pub db: sqlx::PgPool,
    /// Tracks starboard entries: original message ID -> starboard message info.
    pub starboard_entries: dashmap::DashMap<Id<MessageMarker>, StarboardEntry>,
    /// Cache of guild ID -> starboard channel ID.
    pub starboard_channels: dashmap::DashMap<Id<GuildMarker>, Id<ChannelMarker>>,
    /// Base URL of the Fluxer instance, used for links (message links,
    /// avatar URLs). Defaults to the official instance.
    pub instance_root: String,
}

/// Information about a message that has been posted to the starboard.
#[derive(Debug, Clone, Copy)]
pub struct StarboardEntry {
    /// The starboard channel the entry lives in.
    pub channel_id: Id<ChannelMarker>,
    /// The starboard message that carries the entry.
    pub message_id: Id<MessageMarker>,
}

impl BotContext {
    /// Creates a new context.
    pub fn new(db: sqlx::PgPool, instance_root: String) -> Self {
        Self {
            db,
            starboard_entries: dashmap::DashMap::new(),
            starboard_channels: dashmap::DashMap::new(),
            instance_root,
        }
    }

    /// Whether the user may manage other members' wisdom: either the
    /// guild owner or a member with the ADMINISTRATOR permission.
    pub async fn is_administrator(
        &self,
        fluxer: &Context,
        guild_id: Id<GuildMarker>,
        user_id: Id<UserMarker>,
    ) -> bool {
        // The guild owner may always manage entries.
        use fluxer_neptunium::http::endpoints::guild::GetGuildInformation;
        if let Ok(guild) = fluxer
            .get_http_client()
            .execute(GetGuildInformation { guild_id })
            .await
            && guild.owner_id == user_id
        {
            return true;
        }

        // Fall back to a permission check via the guild member and role endpoints.
        use fluxer_neptunium::http::endpoints::guild::{GetGuildMember, ListGuildRoles};
        use fluxer_neptunium::model::guild::permissions::Permissions;

        let (Ok(member), Ok(roles)) = tokio::join!(
            fluxer
                .get_http_client()
                .execute(GetGuildMember { guild_id, user_id }),
            fluxer
                .get_http_client()
                .execute(ListGuildRoles { guild_id }),
        ) else {
            return false;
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
        perms.contains(Permissions::ADMINISTRATOR)
    }
}

/// The display name of a user: global name if set, otherwise `username`.
#[must_use]
pub fn display_name(user: &PartialUser) -> String {
    user.global_name
        .clone()
        .unwrap_or_else(|| user.username.clone())
}

/// Builds the URL of a user's avatar, if they have one.
///
/// NOTE: the exact media URL layout is an assumption — verify against the
/// target Fluxer instance (see port notes).
#[must_use]
pub fn avatar_url(instance_root: &str, user: &PartialUser) -> Option<String> {
    let hash = user.avatar.as_deref()?;
    Some(format!(
        "{}/media/avatars/{}.{}",
        instance_root, user.id, hash
    ))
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
