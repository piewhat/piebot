use std::{collections::HashMap, sync::Arc};

use bb8_postgres::PostgresConnectionManager;
use chrono::{DateTime, Utc};
use serenity::{
    client::bridge::gateway::ShardManager,
    prelude::{Mutex, TypeMapKey},
};
use tokio_postgres::NoTls;

pub struct ShardManagerContainer;
impl TypeMapKey for ShardManagerContainer {
    type Value = Arc<Mutex<ShardManager>>;
}

pub struct Database;
impl TypeMapKey for Database {
    type Value = bb8::Pool<PostgresConnectionManager<NoTls>>;
}

pub struct StartTime;
impl TypeMapKey for StartTime {
    type Value = DateTime<Utc>;
}

pub struct Tracks;
impl TypeMapKey for Tracks {
    type Value = Arc<Mutex<HashMap<u64, songbird::tracks::TrackHandle>>>;
}
