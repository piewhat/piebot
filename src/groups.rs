use crate::{
    checks::*,
    commands::{admin::*, owner::*, stupid::*, voice::*},
};
use serenity::framework::standard::macros::group;

#[group]
#[commands(quit, test)]
#[owners_only]
struct Owner;

#[group]
#[commands(
    conch, wisdom, addwisdom, rmwisdom, wisdominfo, avatar, boop, urban, roleinfo, guildinfo,
    userinfo, image, joke, shower, accident, fact, flip, write, marbles, queue
)]
#[checks(auth, enabled)]
struct Stupid;

#[group]
#[commands(
    authadd, authremove, authinfo, disable, enable, purge, lock, unlock, moveto, clear, starboard
)]
#[checks(auth, enabled)]
#[only_in(guilds)]
struct Admin;

#[group]
#[commands(join, leave, play, stop, killme, addquote, quote)]
#[checks(auth, enabled)]
#[only_in(guilds)]
struct Voice;
