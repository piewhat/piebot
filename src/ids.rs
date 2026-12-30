//! Newtypes for Fluxer snowflake IDs.
//!
//! The database stores every snowflake as `int8` (`i64`). Conversions live in
//! exactly two places — [`DbId::as_i64`] for query binds and [`DbId::user`] /
//! [`DbId::guild`] / ... for rows read back — so marker types can never be
//! crossed by accident.

use fluxer_neptunium::model::id::{
    Id,
    marker::{ChannelMarker, GuildMarker, IdMarker, MessageMarker, UserMarker},
};

/// A snowflake ID on its way to or from Postgres (`int8` columns).
///
/// The marker type parameter is preserved so a guild ID can never be passed
/// where a user ID is expected; [`DbId::as_i64`] is the only way to cross into
/// the database's typeless `i64` world.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DbId<M: IdMarker>(Id<M>);

impl<M: IdMarker> Copy for DbId<M> {}

impl<M: IdMarker> DbId<M> {
    /// Wraps a Fluxer ID.
    #[must_use]
    pub fn new(id: Id<M>) -> Self {
        Self(id)
    }

    /// The ID as stored in the database.
    ///
    /// # Panics
    ///
    /// Panics if the snowflake does not fit in `i64` (i.e. has bit 63 set).
    /// Fluxer snowflakes are 63-bit values, so a value that large cannot come
    /// from the API; checking instead of truncating keeps a bogus ID from
    /// wrapping into a different (possibly another row's) ID on the way to
    /// Postgres.
    #[must_use]
    pub fn as_i64(self) -> i64 {
        i64::try_from(self.0.into_inner()).expect("snowflake fits i64")
    }

    /// The wrapped Fluxer ID.
    #[must_use]
    pub fn inner(self) -> Id<M> {
        self.0
    }
}

impl DbId<GuildMarker> {
    /// Rebuilds a guild ID from a database value.
    #[cfg(test)]
    #[must_use]
    pub fn guild(value: i64) -> Self {
        Self(Id::new(value as u64))
    }
}

impl DbId<UserMarker> {
    /// Rebuilds a user ID from a database value.
    #[must_use]
    pub fn user(value: i64) -> Self {
        Self(Id::new(value as u64))
    }
}

impl DbId<ChannelMarker> {
    /// Rebuilds a channel ID from a database value.
    #[must_use]
    pub fn channel(value: i64) -> Self {
        Self(Id::new(value as u64))
    }
}

impl DbId<MessageMarker> {
    /// Rebuilds a message ID from a database value (the starboard persists
    /// message IDs).
    #[must_use]
    pub fn message(value: i64) -> Self {
        Self(Id::new(value as u64))
    }
}

#[cfg(test)]
mod tests {
    use fluxer_neptunium::model::id::{
        Id,
        marker::{ChannelMarker, UserMarker},
    };

    use super::DbId;

    #[test]
    fn roundtrips_through_i64() {
        let id = Id::<UserMarker>::new(113_065_014_067_200_000);
        let db = DbId::new(id);
        assert_eq!(db.as_i64(), 113_065_014_067_200_000);
        assert_eq!(DbId::user(db.as_i64()).inner(), id);
    }

    #[test]
    #[should_panic(expected = "snowflake fits i64")]
    fn ids_that_do_not_fit_i64_panic() {
        // Bit 63 set: the cast to `i64` would silently wrap to a negative
        // value (a different ID). Checked conversion panics instead.
        let db = DbId::<UserMarker>::new(Id::new(u64::MAX));
        let _ = db.as_i64();
    }

    #[test]
    fn markers_are_distinct_types() {
        // The marker types differ, so these can never be mixed up at compile
        // time even though the underlying value is the same.
        let guild = DbId::guild(42);
        let user = DbId::user(42);
        assert_eq!(guild.as_i64(), user.as_i64());
        // `guild` is `DbId<GuildMarker>`, `user` is `DbId<UserMarker>` — the
        // compiler rejects comparing them directly, which is the point.
        assert_eq!(guild.inner().into_inner(), 42);
        assert_eq!(user.inner().into_inner(), 42);
        let _channel: DbId<ChannelMarker> = DbId::channel(42);
    }
}
