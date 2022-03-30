use std::{collections::HashMap, sync::Arc};

use chrono::{DateTime, Utc};
use serenity::{
    client::bridge::gateway::ShardManager,
    prelude::{Mutex, TypeMapKey},
};
use sqlx::{Pool, Postgres};

pub struct ShardManagerContainer;
impl TypeMapKey for ShardManagerContainer {
    type Value = Arc<Mutex<ShardManager>>;
}

pub struct Database;
impl TypeMapKey for Database {
    type Value = Pool<Postgres>;
}

pub struct StartTime;
impl TypeMapKey for StartTime {
    type Value = DateTime<Utc>;
}

pub struct Tracks;
impl TypeMapKey for Tracks {
    type Value = Arc<Mutex<HashMap<u64, songbird::tracks::TrackHandle>>>;
}

pub struct StarBoard;
impl TypeMapKey for StarBoard {
    type Value = Arc<Mutex<HashMap<u64, Option<u64>>>>;
}
