//! Per-guild voice session state machine with music playback.
//!
//! Every guild the bot is asked to voice in gets its own actor task
//! ([`GuildActor`]), so the bot can play in several guilds at once and a slow
//! request in one guild (a track lookup, a LiveKit connect, a gateway
//! op 4) never blocks another guild. [`VoiceSessionManager`] routes each
//! command and each voice event to its guild's actor by guild id; the actor
//! is spawned lazily on the first `!join`/`!play` for that guild.
//!
//! The supervisor connects to a Fluxer voice channel, receives a LiveKit
//! grant, publishes a microphone-source audio track, and owns the music queue.
//! Searches and playlists are resolved through yt-dlp; the
//! direct audio stream URL is resolved with yt-dlp and fetched with Reqwest,
//! and FFmpeg decodes the compressed media to 48 kHz stereo s16le PCM for
//! LiveKit.
//!
//! Piebot owns queueing and playback lifecycle. It does not use a
//! separate player server. The LiveKit source
//! remains published while idle, but idle frames are silence rather than an
//! audible test tone.
//!
//! # E2EE spike note
//!
//! The design research mentions an optional `e2ee_key` on `VOICE_SERVER_UPDATE`.
//! neptunium's modeled `VoiceServerUpdate` does not include it, and it is
//! unverified whether Fluxer E2EE-wraps bot media. This assumes plain media
//! and does not wire the LiveKit `encryption` option.

mod actor;
mod commands;
mod connection;
mod manager;
mod pump;
mod queries;
mod reply;
mod state;

pub use commands::{ReactionOutcome, TrackPlayback, VolumeRequest};
pub use manager::VoiceSessionManager;
pub use state::same_voice_channel;

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;
    use tokio::task::AbortHandle;

    use super::*;
    use crate::voice::{
        ffmpeg::{
            BLAST_VOLUME_PERCENT, DEFAULT_VOLUME_PERCENT, MAX_VOLUME_PERCENT, PlaybackControl,
            PlaybackSpec,
        },
        now_playing::{self, ControlAction, NowPlayingMessage},
        queue::{GuildQueue, QueuedTrack, TrackSource as QueuedSource},
        session::connection::PendingJoin,
        session::queries::{FailureDisposition, StartFailure, failure_disposition},
        session::state::{
            ActiveTrack, GuildState, GuildVolume, Lookup, MAX_CONSECUTIVE_START_FAILURES,
            NowPlayingShown, Playback, Preparing, RecoveryResume, SourceClosedAction,
            SourceRecovery, blast_ends, control_action_for, effective_volume_percent,
            note_channel_for, source_closed_action,
        },
        ytdlp::{MediaFile, MediaSource},
    };
    use fluxer_neptunium::model::{guild::Emoji, id::Id};

    /// An abort handle for a never-completing task, so a `Preparing` or
    /// `ActiveTrack` can be built in a synchronous test.
    fn pending_abort_handle() -> AbortHandle {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        runtime.spawn(std::future::pending::<()>()).abort_handle()
    }

    fn track(title: &str) -> QueuedTrack {
        QueuedTrack {
            source: QueuedSource::YouTube {
                video_id: title.to_string(),
            },
            title: title.to_string(),
            author: "author".to_string(),
            duration_ms: 60_000,
            requester: None,
        }
    }

    /// A Spotify-sourced queued track awaiting its lazy match.
    fn spotify_track(track_id: &str, title: &str) -> QueuedTrack {
        QueuedTrack {
            source: QueuedSource::Spotify {
                track_id: track_id.to_string(),
                isrc: Some(format!("ISRC-{track_id}")),
            },
            title: title.to_string(),
            author: "Artist".to_string(),
            duration_ms: 180_000,
            requester: Some("Thomas".to_string()),
        }
    }

    /// A `Preparing` state for `track` at the state's next generation.
    fn preparing(state: &mut GuildState, title: &str) -> Playback {
        let generation = state.next_generation();
        Playback::Preparing(Preparing {
            generation,
            track: track(title),
            spec: PlaybackSpec::default(),
            retried: false,
            paused: false,
            abort: pending_abort_handle(),
        })
    }

    /// An `ActiveTrack` for `track` with a temp file that does not exist (the
    /// tests never spawn a real decoder). `position_ms` seeds the shared
    /// control's position.
    fn active_track(state: &mut GuildState, title: &str, position_ms: u64) -> ActiveTrack {
        let generation = state.next_generation();
        ActiveTrack {
            generation,
            track: track(title),
            media: MediaSource::File(MediaFile::for_test(std::path::PathBuf::from(
                "/nonexistent/media.bin",
            ))),
            control: PlaybackControl::new(position_ms, state.effective_volume_percent()),
            pump: pending_abort_handle(),
            retried: false,
        }
    }

    /// A `Playing` state for `track` at `position_ms`.
    fn playing(state: &mut GuildState, title: &str, position_ms: u64) -> Playback {
        Playback::Playing(active_track(state, title, position_ms))
    }

    /// A `Paused` state for `track` at `position_ms`.
    fn paused(state: &mut GuildState, title: &str, position_ms: u64) -> Playback {
        Playback::Paused(active_track(state, title, position_ms))
    }

    /// The titles in `state`'s pending queue, in order.
    fn pending_titles(state: &GuildState) -> Vec<&str> {
        state
            .queue
            .pending()
            .iter()
            .map(|t| t.title.as_str())
            .collect()
    }

    /// A `Lookup` state for a never-completing lookup task, so the state-level
    /// lookup bookkeeping can be tested without a live actor or network.
    fn lookup(
        state: &mut GuildState,
        held: Vec<QueuedTrack>,
    ) -> (Lookup, oneshot::Receiver<String>) {
        let generation = state.next_lookup_generation();
        let (reply, reply_rx) = oneshot::channel();
        (
            Lookup {
                generation,
                prefix: "!".to_string(),
                reply,
                held,
                abort: pending_abort_handle(),
            },
            reply_rx,
        )
    }

    #[test]
    fn a_stale_lookup_generation_is_not_current() {
        let mut state = GuildState::default();
        // No lookup in flight: no generation is current.
        assert!(!state.is_current_lookup(0));
        let (running, _reply) = lookup(&mut state, Vec::new());
        let first = running.generation;
        state.lookup = Some(running);
        assert!(state.is_current_lookup(first));
        // Cancelling bumps the generation, so a result already queued behind
        // the cancel is stale even if the slot were somehow repopulated.
        assert!(state.cancel_lookup(|_| "cancelled".to_string()));
        assert!(state.lookup.is_none());
        assert!(!state.is_current_lookup(first));
        let (second, _reply) = lookup(&mut state, Vec::new());
        let second_generation = second.generation;
        assert_ne!(first, second_generation);
        state.lookup = Some(second);
        assert!(state.is_current_lookup(second_generation));
        assert!(!state.is_current_lookup(first));
    }

    #[test]
    fn cancelling_a_lookup_without_one_is_a_noop() {
        let mut state = GuildState::default();
        let before = state.next_lookup_generation();
        assert!(!state.cancel_lookup(|_| "never sent".to_string()));
        // The generation does not advance when there was nothing to cancel.
        assert_eq!(state.lookup_generation, before);
    }

    #[test]
    fn cancelling_a_lookup_answers_it_and_restores_held_tracks_in_order() {
        let mut state = GuildState::default();
        let (running, mut reply_rx) = lookup(&mut state, vec![track("b"), track("c")]);
        state.lookup = Some(running);
        assert!(state.cancel_lookup(|prefix| format!("{prefix}play cancelled")));
        assert_eq!(
            reply_rx.try_recv().expect("the handler is answered"),
            "!play cancelled"
        );
        assert_eq!(pending_titles(&state), ["b", "c"]);
    }

    #[test]
    fn stale_generations_cannot_advance_the_queue() {
        let mut state = GuildState::default();
        assert!(state.is_current_generation(0));
        let first = state.next_generation();
        assert_eq!(first, 1);
        assert!(state.is_current_generation(first));
        let second = state.next_generation();
        assert_ne!(first, second);
        assert!(!state.is_current_generation(first));
        assert!(state.is_current_generation(second));
    }

    #[test]
    fn a_fresh_guild_state_is_disconnected_and_idle() {
        let state = GuildState::default();
        assert!(!state.is_live());
        assert!(!state.is_joining());
        assert!(state.queue.is_empty());
        assert!(state.pending_reply.is_none());
        assert!(state.pending_play.is_none());
    }

    #[test]
    fn leave_clears_pending_join_and_queue() {
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "a", 0);
        state.queue.push([track("b")]);
        state.pending = Some(PendingJoin {
            id: 1,
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
            moving: false,
        });
        assert!(state.is_joining());

        let (reply, play) = state.clear_for_leave();
        assert!(reply.is_none());
        assert!(play.is_none());
        assert!(state.queue.is_empty());
        assert!(state.playback.is_idle());
        assert!(!state.is_joining());
        // The generation counter is monotonic and survives a leave so a late
        // pump notification cannot look current.
        let generation = state.next_generation();
        state.clear_for_leave();
        assert!(!state.is_current_generation(generation));
    }

    #[test]
    fn a_stale_prepare_result_is_discarded() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "a");
        assert!(state.is_preparing());
        let stale = state.playback.generation().expect("a generation");

        // Bumping the generation (a skip/stop/new track) invalidates the
        // in-flight prepare, so its result is no longer current.
        let current = state.next_generation();
        assert!(!state.is_current_generation(stale));
        assert!(state.is_current_generation(current));
        assert_ne!(state.playback.generation(), Some(current));
    }

    #[test]
    fn clear_playback_returns_the_track_and_clears_the_slot() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "a");
        let generation = state.playback.generation().expect("a generation");

        let cancelled = state.clear_playback().expect("returns the track");
        assert_eq!(cancelled.title, "a");
        assert!(state.playback.is_idle());
        assert!(state.clear_playback().is_none());
        // The generation moved on, so a late result from the cancelled prepare
        // cannot look current.
        assert!(!state.is_current_generation(generation));
    }

    #[test]
    fn join_ids_are_monotonic_and_only_the_current_join_expires() {
        let mut state = GuildState::default();
        let first = state.next_join_id();
        state.pending = Some(PendingJoin {
            id: first,
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
            moving: false,
        });
        assert!(state.is_current_join(first));

        let second = state.next_join_id();
        state.pending = Some(PendingJoin {
            id: second,
            channel_id: Id::new(11),
            prefix: "!".to_string(),
            connecting: false,
            moving: true,
        });
        // A timer for the superseded join must not expire the newer one.
        assert!(!state.is_current_join(first));
        assert!(state.is_current_join(second));
    }

    #[test]
    fn a_disconnect_from_a_replaced_session_is_ignored() {
        let mut state = GuildState::default();
        let first = state.next_session_id();
        let second = state.next_session_id();
        assert_ne!(first, second);
        // No session live yet: neither id is current.
        assert!(!state.is_current_session(first));
        assert!(!state.is_current_session(second));
    }

    #[test]
    fn a_track_gets_at_most_one_source_closed_recovery() {
        // No recovery record: the first SourceClosed may try a rejoin.
        assert_eq!(
            source_closed_action(None, "track-a", Some(Id::new(10))),
            SourceClosedAction::Recover(Id::new(10))
        );
        // A recovery was already spent on this track: give up (no loop).
        let spent = SourceRecovery {
            identifier: "track-a".to_string(),
            offset_ms: 12_000,
            was_paused: false,
            pending: false,
        };
        assert_eq!(
            source_closed_action(Some(&spent), "track-a", Some(Id::new(10))),
            SourceClosedAction::GiveUp
        );
        // The same record does not block a different track: it starts clean.
        assert_eq!(
            source_closed_action(Some(&spent), "track-b", Some(Id::new(10))),
            SourceClosedAction::Recover(Id::new(10))
        );
        // No channel to rejoin: never attempt (and never loop).
        assert_eq!(
            source_closed_action(None, "track-a", None),
            SourceClosedAction::GiveUp
        );
    }

    #[test]
    fn a_recovery_resume_applies_only_to_its_own_track_once() {
        let mut state = GuildState::default();
        // Nothing recovering: every start begins at 0:00 and playing.
        assert_eq!(
            state.take_recovery_resume_for("a"),
            RecoveryResume::default()
        );
        assert!(!state.is_recovering());

        state.source_recovery = Some(SourceRecovery {
            identifier: "a".to_string(),
            offset_ms: 83_045,
            was_paused: true,
            pending: true,
        });
        assert!(state.is_recovering());
        // The recovered track resumes from the captured offset, paused, once.
        assert_eq!(
            state.take_recovery_resume_for("a"),
            RecoveryResume {
                offset_ms: 83_045,
                paused: true,
            }
        );
        assert!(!state.is_recovering());
        // A second start (a retry, a skip back) begins at 0:00 playing: the
        // offset and pause were spent, so they cannot leak onto a later start.
        assert_eq!(
            state.take_recovery_resume_for("a"),
            RecoveryResume::default()
        );

        // A different track at the front does not inherit the resume, and the
        // pending flag is still cleared.
        state.source_recovery = Some(SourceRecovery {
            identifier: "a".to_string(),
            offset_ms: 20_000,
            was_paused: true,
            pending: true,
        });
        assert_eq!(
            state.take_recovery_resume_for("b"),
            RecoveryResume::default()
        );
        assert!(!state.is_recovering());
    }

    #[test]
    fn a_recovered_paused_track_is_restored_paused() {
        // The recovery record records whether the track was paused when its
        // source closed, and the prepare that the recovered start launches
        // carries the flag so the started track comes up paused instead of
        // playing a track the user had paused.
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "playing");
        state.source_recovery = Some(SourceRecovery {
            identifier: "playing".to_string(),
            offset_ms: 12_000,
            was_paused: true,
            pending: true,
        });
        let resume = state.take_recovery_resume_for("playing");
        assert!(resume.paused);
        assert_eq!(resume.offset_ms, 12_000);
        state.mark_preparing_paused(resume.paused);
        let Playback::Preparing(preparing) = &state.playback else {
            panic!("expected Preparing");
        };
        assert!(preparing.paused);
        assert_eq!(preparing.spec.offset_ms, 0, "the spec is set by the caller");
    }

    #[test]
    fn a_recovery_record_survives_its_own_track_and_drops_for_the_next() {
        // An automatic recovery replays the same track: the record (which
        // carries the bound) must survive that start, or a track whose source
        // keeps closing would recover forever.
        let mut state = GuildState {
            source_recovery: Some(SourceRecovery {
                identifier: "a".to_string(),
                offset_ms: 5_000,
                was_paused: false,
                pending: false,
            }),
            ..GuildState::default()
        };
        state.note_track_started("a");
        assert!(state.source_recovery.is_some());
        assert_eq!(
            source_closed_action(state.source_recovery.as_ref(), "a", Some(Id::new(10))),
            SourceClosedAction::GiveUp
        );
        // Once a different track starts (the queue advanced), the spent
        // record is stale and is dropped.
        state.note_track_started("b");
        assert!(state.source_recovery.is_none());
        assert_eq!(
            source_closed_action(state.source_recovery.as_ref(), "b", Some(Id::new(10))),
            SourceClosedAction::Recover(Id::new(10))
        );
    }

    #[test]
    fn suspend_playback_requeues_the_current_track() {
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 0);
        state.queue.push([track("next")]);
        assert!(state.suspend_playback());
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);

        // Nothing playing and nothing preparing: nothing to suspend.
        assert!(!state.suspend_playback());
    }

    #[test]
    fn a_suspended_paused_track_is_requeued_once() {
        // A paused track is still the current track; a channel move or
        // room-side disconnect puts it back exactly once (and drops its temp
        // file with the playback state).
        let mut state = GuildState::default();
        state.playback = paused(&mut state, "playing", 12_000);
        state.queue.push([track("next")]);

        assert!(state.suspend_playback());
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn a_preparing_track_is_requeued_once_on_suspend() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "fetching");
        state.queue.push([track("next")]);

        assert!(state.suspend_playback());
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["fetching", "next"]);
    }

    #[test]
    fn displacing_playback_for_prev_queues_the_current_track_once() {
        // `!prev` displaces whatever is playing: the current track is queued
        // once behind the replayed track, never twice.
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 0);
        state.queue.push([track("next")]);

        assert!(state.displace_playback());
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn displacing_a_fresh_prepare_for_prev_queues_it_once() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "fetching");
        state.queue.push([track("next")]);

        assert!(state.displace_playback());
        assert_eq!(pending_titles(&state), ["fetching", "next"]);
    }

    #[test]
    fn the_playback_enum_has_exactly_one_current_track() {
        // The enum makes aliasing impossible: a track is either idle, being
        // prepared, playing, or paused — never two at once.
        let mut state = GuildState::default();
        assert!(state.playback.track().is_none());
        assert!(state.playback.started_track().is_none());

        state.playback = preparing(&mut state, "fetching");
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("fetching")
        );
        // A track still being prepared has not started: a skip must not record
        // it in the history.
        assert!(state.playback.started_track().is_none());

        state.playback = playing(&mut state, "playing", 0);
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("playing")
        );
        assert_eq!(
            state.playback.started_track().map(|t| t.title.as_str()),
            Some("playing")
        );

        state.playback = paused(&mut state, "paused", 1_000);
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("paused")
        );
        assert_eq!(
            state.playback.started_track().map(|t| t.title.as_str()),
            Some("paused")
        );
    }

    #[test]
    fn pause_and_resume_keep_the_same_temp_file_and_position() {
        // Pause/resume are flag flips on the same ActiveTrack: the temp file
        // is not dropped and the position is not reset, which is what makes
        // them re-download-free.
        let dir = std::env::temp_dir().join(format!(
            "piebot-pause-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("media.bin");
        std::fs::write(&path, b"not real audio").expect("temp file");

        let mut state = GuildState::default();
        let generation = state.next_generation();
        state.playback = Playback::Playing(ActiveTrack {
            generation,
            track: track("playing"),
            media: MediaSource::File(MediaFile::for_test(path.clone())),
            control: PlaybackControl::new(12_000, 100),
            pump: pending_abort_handle(),
            retried: false,
        });

        // Pause: flip the flag, keep the file and the position.
        let Playback::Playing(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Playing");
        };
        active.control.set_paused(true);
        state.playback = Playback::Paused(active);
        assert!(state.playback.is_paused());
        assert!(path.exists(), "the temp file must survive a pause");
        assert_eq!(state.position_ms(), Some(12_000));

        // Resume: flip the flag back, still the same file and position.
        let Playback::Paused(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Paused");
        };
        active.control.set_paused(false);
        state.playback = Playback::Playing(active);
        assert!(!state.playback.is_paused());
        assert!(path.exists(), "the temp file must survive a resume");
        assert_eq!(state.position_ms(), Some(12_000));

        // Dropping the playback state (skip/stop/leave/track end) deletes the
        // temp file.
        state.clear_playback();
        assert!(
            !path.exists(),
            "clearing playback must delete the temp file"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn volume_changes_apply_to_the_live_control_without_restarting() {
        // A volume change updates the shared control in place; the track, its
        // file, and its position are untouched.
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 5_000);
        let Playback::Playing(active) = &state.playback else {
            panic!("expected Playing");
        };
        active.control.set_volume_percent(150);
        assert_eq!(active.control.volume_percent(), 150);
        assert_eq!(state.position_ms(), Some(5_000));
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("playing")
        );
    }

    #[test]
    fn a_finished_track_is_recorded_and_no_longer_current() {
        // The finished track goes to history and playback returns to idle, so
        // while the next track prepares the queue never shows the finished one
        // (and `!prev` cannot requeue it twice).
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "finished", 60_000);
        state.queue.push([track("next")]);

        let recorded = state.record_finished_track().expect("a finished track");
        assert_eq!(recorded.title, "finished");
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["next"]);
        assert_eq!(
            state.history.pop().map(|t| t.title),
            Some("finished".to_string())
        );
        // Nothing current: a second finish records nothing.
        assert!(state.record_finished_track().is_none());
    }

    #[test]
    fn track_level_failures_stop_after_the_consecutive_limit() {
        // A queue of broken tracks must not burn through every entry: after
        // MAX_CONSECUTIVE_START_FAILURES track-level failures in a row the
        // actor stops trying.
        let mut state = GuildState::default();
        for attempt in 1..MAX_CONSECUTIVE_START_FAILURES {
            assert!(
                state.record_start_failure(),
                "attempt {attempt} may try the next track"
            );
        }
        assert!(
            !state.record_start_failure(),
            "the limit-th failure must stop the loop"
        );

        // A successful start resets the count.
        state.reset_start_failures();
        assert!(state.record_start_failure());
    }

    #[test]
    fn a_grant_resumes_a_pending_queue_when_nothing_is_current() {
        // After a room-side disconnect the queue is kept with the interrupted
        // track back in `pending` and nothing current: a fresh grant (a
        // `!join` after the drop) must resume it.
        let mut state = GuildState::default();
        state.queue.push([track("kept")]);
        assert!(state.can_resume_queue());

        // A live current track means the queue is already running.
        state.playback = playing(&mut state, "playing", 0);
        assert!(!state.can_resume_queue());

        // An in-flight prepare is already a start.
        state.playback = preparing(&mut state, "kept");
        assert!(!state.can_resume_queue());

        // An empty queue has nothing to resume.
        state.playback = Playback::Idle;
        state.queue = GuildQueue::new();
        assert!(!state.can_resume_queue());
    }

    #[test]
    fn a_systemic_failure_leaves_one_copy_of_the_track() {
        // The systemic-failure branch requeues the track at the front after
        // clearing the playback state: exactly one copy, ahead of the queue.
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "playing");
        state.queue.push([track("next")]);
        let displaced = state.clear_playback().expect("the track");
        state.queue.requeue_front(displaced);
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn unmatched_tracks_stop_at_the_consecutive_failure_cap() {
        // A systemic failure never consumes the cap: it always requeues.
        let systemic = StartFailure::SearchUnavailable("down".to_string());
        assert_eq!(
            failure_disposition(&systemic, false),
            FailureDisposition::Requeue
        );
        // No-match failures are track-level: each one advances the queue until
        // the cap, then the actor stops so the queue is not drained.
        let mut state = GuildState::default();
        let mut attempts = 0;
        loop {
            attempts += 1;
            let may_try_next = state.record_start_failure();
            let disposition = failure_disposition(&StartFailure::NoMatch, may_try_next);
            if disposition == FailureDisposition::Stop {
                break;
            }
            assert_eq!(disposition, FailureDisposition::TryNext);
        }
        assert_eq!(attempts, MAX_CONSECUTIVE_START_FAILURES);
    }

    #[tokio::test]
    async fn clear_playback_aborts_an_in_flight_prepare_search() {
        // The lazy match runs inside the prepare task, so its abort handle
        // covers the search: clearing playback (a skip, stop or leave) cancels
        // the task and with it the in-flight search.
        let mut state = GuildState::default();
        let task = tokio::spawn(std::future::pending::<()>());
        let abort = task.abort_handle();
        let generation = state.next_generation();
        state.playback = Playback::Preparing(Preparing {
            generation,
            track: spotify_track("sp1", "One"),
            spec: PlaybackSpec::default(),
            retried: false,
            paused: false,
            abort,
        });
        let cancelled = state.clear_playback().expect("the preparing track");
        assert_eq!(cancelled.title, "One");
        let joined = task.await;
        assert!(
            joined
                .expect_err("the prepare task must be cancelled")
                .is_cancelled(),
            "the in-flight match must be aborted"
        );
        assert!(state.playback.is_idle());
    }

    #[test]
    fn guild_states_do_not_share_queue_or_generation() {
        let mut a = GuildState::default();
        let mut b = GuildState::default();
        a.playback = playing(&mut a, "a", 0);
        b.playback = playing(&mut b, "b", 0);
        assert_eq!(a.playback.track().map(|t| t.title.as_str()), Some("a"));
        assert_eq!(b.playback.track().map(|t| t.title.as_str()), Some("b"));
        assert_eq!(a.next_generation(), 2);
        assert_eq!(b.track_generation, 1);
    }

    #[test]
    fn volume_defaults_to_100_and_clamps_at_200() {
        assert_eq!(GuildVolume::default().percent(), 100);
        assert_eq!(GuildVolume::clamped(0).percent(), 0);
        assert_eq!(GuildVolume::clamped(150).percent(), 150);
        assert_eq!(GuildVolume::clamped(200).percent(), 200);
        // Anything above the maximum is clamped.
        assert_eq!(GuildVolume::clamped(255).percent(), 200);
    }

    #[test]
    fn the_blast_overlay_restores_the_volume_setting() {
        // While blasting, the effective gain is the blast level, which is
        // above the `!volume` cap; otherwise it is the guild's setting.
        let volume = GuildVolume::clamped(80);
        assert_eq!(effective_volume_percent(volume, false), 80);
        assert_eq!(effective_volume_percent(volume, true), BLAST_VOLUME_PERCENT);
        assert!(
            effective_volume_percent(volume, true) > u16::from(MAX_VOLUME_PERCENT),
            "the blast gain must exceed the !volume cap"
        );
        // Ending the burst restores the pre-burst setting (never snapshotted:
        // the burst only overlays it).
        assert_eq!(effective_volume_percent(volume, false), 80);

        // The burst ends only when the last 💥 is removed.
        assert!(blast_ends(0));
        assert!(!blast_ends(1));
        assert!(!blast_ends(5));

        // State-level: a first blast flips the overlay on, a second does not
        // re-snapshot, and ending restores the setting unchanged.
        let mut state = GuildState {
            volume: GuildVolume::clamped(80),
            ..GuildState::default()
        };
        assert_eq!(state.effective_volume_percent(), 80);
        assert!(state.start_blast());
        assert_eq!(state.effective_volume_percent(), BLAST_VOLUME_PERCENT);
        assert!(!state.start_blast(), "a second blast must be a no-op");
        assert_eq!(state.volume.percent(), 80, "the setting is never touched");
        assert!(state.end_blast());
        assert_eq!(state.effective_volume_percent(), 80);
        assert!(!state.end_blast(), "ending twice is a no-op");
        // A leave drops the message (and its 💥 reactions) and the burst.
        state.blast = true;
        state.clear_for_leave();
        assert!(!state.blast);
        assert_eq!(state.volume.percent(), 80);
    }

    #[test]
    fn current_spec_tracks_the_offset() {
        let state = GuildState::default();
        let spec = state.current_spec(83_045);
        assert_eq!(spec.offset_ms, 83_045);
    }

    #[test]
    fn position_is_reported_only_for_a_live_decoder() {
        let mut state = GuildState::default();
        // Nothing playing: no position.
        assert_eq!(state.position_ms(), None);

        // A preparing track has no decoder yet.
        state.playback = preparing(&mut state, "fetching");
        assert_eq!(state.position_ms(), None);

        // A playing track reports its control's position.
        state.playback = playing(&mut state, "playing", 5_000);
        assert_eq!(state.position_ms(), Some(5_000));

        // A paused track keeps its frozen position.
        state.playback = paused(&mut state, "paused", 7_500);
        assert_eq!(state.position_ms(), Some(7_500));
    }

    #[test]
    fn pause_keeps_the_track_and_its_position_and_resume_continues_it() {
        // Pause/resume are flag flips on the same ActiveTrack: the track, its
        // temp file, and its position are unchanged across the transition.
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 12_000);
        state.queue.push([track("next")]);

        // Pausing does not advance the queue: the track stays current and the
        // pending track stays queued.
        let Playback::Playing(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Playing");
        };
        active.control.set_paused(true);
        state.playback = Playback::Paused(active);
        assert!(state.playback.is_paused());
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("playing")
        );
        assert_eq!(state.position_ms(), Some(12_000));
        assert_eq!(state.queue.pending().len(), 1);

        // Resuming flips the flag back without touching the position.
        let Playback::Paused(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Paused");
        };
        active.control.set_paused(false);
        state.playback = Playback::Playing(active);
        assert!(!state.playback.is_paused());
        assert_eq!(state.position_ms(), Some(12_000));

        // A room change drops the paused track (and its file) into the queue.
        state.playback = paused(&mut state, "playing", 12_000);
        state.suspend_playback();
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn leave_clears_playback_history_and_volume_stays_per_guild() {
        let mut state = GuildState {
            volume: GuildVolume::clamped(80),
            ..GuildState::default()
        };
        state.playback = paused(&mut state, "a", 1_000);
        state.history.record(track("old"));
        state.clear_for_leave();
        assert!(state.playback.is_idle());
        assert!(state.history.is_empty());
        // The volume is a guild preference and survives a leave.
        assert_eq!(state.volume.percent(), 80);
    }

    #[test]
    fn history_records_a_finished_track_for_prev() {
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "finished", 0);
        state.history.record(
            state
                .playback
                .track()
                .cloned()
                .expect("a current track to record"),
        );
        assert_eq!(
            state.history.pop().map(|t| t.title),
            Some("finished".to_string())
        );
    }

    #[test]
    fn a_state_with_no_session_wants_no_now_playing_message() {
        let mut state = GuildState::default();
        // Not live and no channel: there is nowhere to post anything.
        assert_eq!(state.wanted_now_playing(), NowPlayingShown::Nothing);

        // Even a channel alone is not enough while the bot is not connected.
        state.notify_channel = Some(Id::new(42));
        assert_eq!(state.wanted_now_playing(), NowPlayingShown::Nothing);
    }

    #[test]
    fn a_playing_track_wants_a_track_view_with_its_requester() {
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        // `is_live` is `session.is_some()`, which cannot be built in a unit
        // test (Room/JoinHandle); the view builder is exercised directly.
        let mut playing = track("song");
        playing.requester = Some("Thomas".to_string());
        state.playback = Playback::Playing(ActiveTrack {
            generation: state.next_generation(),
            track: playing,
            media: MediaSource::File(MediaFile::for_test(std::path::PathBuf::from(
                "/nonexistent/media.bin",
            ))),
            control: PlaybackControl::new(0, state.effective_volume_percent()),
            pump: pending_abort_handle(),
            retried: false,
        });
        let view = state.now_playing_view().expect("a view");
        assert_eq!(view.track.title, "song");
        assert_eq!(view.track.requester.as_deref(), Some("Thomas"));
        assert!(!view.paused);
        assert!(!view.loading);
        assert_eq!(view.queue_depth, 0);
    }

    #[test]
    fn a_queued_track_is_counted_and_a_pause_is_shown() {
        let mut state = GuildState::default();
        state.playback = paused(&mut state, "song", 3_500);
        state.queue.push([track("next"), track("later")]);
        let view = state.now_playing_view().expect("a view");
        assert!(view.paused);
        assert_eq!(view.paused_position_ms, Some(3_500));
        assert_eq!(view.queue_depth, 2);
        // While paused, the track stays current (the queue does not advance).
        assert!(state.playback.track().is_some());
    }

    #[test]
    fn a_preparing_track_is_shown_as_loading() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "fetching");
        let view = state.now_playing_view().expect("a view");
        assert_eq!(view.track.title, "fetching");
        assert!(view.loading);
        assert!(!view.paused);
    }

    #[test]
    fn the_view_carries_the_blast_overlay() {
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        state.playback = playing(&mut state, "song", 0);
        let view = state.now_playing_view().expect("a view");
        assert!(!view.blasting);
        assert_eq!(view.volume_percent, DEFAULT_VOLUME_PERCENT);

        assert!(state.start_blast());
        let view = state.now_playing_view().expect("a view");
        assert!(view.blasting, "the view must reflect the active blast");
        // The setting underneath is untouched: the card only shows the funny
        // blast display, the `!volume` value stays what it was.
        assert_eq!(view.volume_percent, DEFAULT_VOLUME_PERCENT);

        assert!(state.end_blast());
        let view = state.now_playing_view().expect("a view");
        assert!(
            !view.blasting,
            "ending the blast restores the normal volume"
        );
    }

    #[test]
    fn nothing_playing_or_loading_is_the_idle_card() {
        let state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        assert!(state.now_playing_view().is_none());
        // With a session the wanted state would be Idle; without one it is
        // Nothing, so the idle card is only reachable through a live session.
        assert_eq!(state.wanted_now_playing(), NowPlayingShown::Nothing);
    }

    #[test]
    fn clearing_for_leave_forgets_the_now_playing_message_and_channel() {
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            now_playing_message: Some(NowPlayingMessage {
                channel_id: Id::new(42),
                message_id: Id::new(7),
            }),
            now_playing_rendered: NowPlayingShown::Idle,
            ..GuildState::default()
        };
        state.clear_for_leave();
        assert!(state.notify_channel.is_none());
        assert!(state.now_playing_message.is_none());
        assert_eq!(state.now_playing_rendered, NowPlayingShown::Nothing);
    }

    #[test]
    fn playback_notes_prefer_the_command_channel_over_the_system_channel() {
        let command = Id::new(42);
        let system = Id::new(7);
        // Errors and notes for a command go back to the channel the command
        // was run in (`!play`'s channel), not the guild's general/system chat.
        assert_eq!(note_channel_for(Some(command), Some(system)), Some(command));
        assert_eq!(note_channel_for(Some(command), None), Some(command));
        // Without a known command channel the system channel is the fallback.
        assert_eq!(note_channel_for(None, Some(system)), Some(system));
        assert_eq!(note_channel_for(None, None), None);
    }

    #[test]
    fn reaction_controls_require_the_reactor_to_be_in_the_bot_channel() {
        let channel = Id::new(42);
        let message = Id::new(7);
        let current = Some(NowPlayingMessage {
            channel_id: channel,
            message_id: message,
        });
        let skip = Emoji::Default(now_playing::SKIP_EMOJI.to_string());

        // The voice-presence rule: same channel, some channel, multiple some
        // channels would be wrong — only the same channel is allowed.
        assert!(same_voice_channel(Some(Id::new(9)), Some(Id::new(9))));
        assert!(!same_voice_channel(Some(Id::new(8)), Some(Id::new(9))));
        // Not in voice, or the bot not connected: no control.
        assert!(!same_voice_channel(None, Some(Id::new(9))));
        assert!(!same_voice_channel(Some(Id::new(9)), None));
        assert!(!same_voice_channel(None, None));

        // The gate is checked only after the message/emoji match: a control
        // emoji on our message from the bot's own channel is a control, and
        // a reactor elsewhere never gets past `same_voice_channel`.
        assert!(control_action_for(current, message, channel, &skip).is_some());
    }

    #[test]
    fn session_channel_reports_the_live_session_channel_only() {
        let mut state = GuildState::default();
        // No session: nothing for the presence gate to compare against.
        assert_eq!(state.session_channel(), None);
        // A pending join has no channel yet (`session` is still `None`).
        state.pending = Some(PendingJoin {
            id: 1,
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
            moving: false,
        });
        assert_eq!(state.session_channel(), None);
    }

    #[test]
    fn reaction_controls_only_match_the_current_now_playing_message() {
        let channel = Id::new(42);
        let message = Id::new(7);
        let current = Some(NowPlayingMessage {
            channel_id: channel,
            message_id: message,
        });
        let skip = Emoji::Default(now_playing::SKIP_EMOJI.to_string());

        // The current message + a control emoji: an action.
        assert_eq!(
            control_action_for(current, message, channel, &skip),
            Some(ControlAction::Skip)
        );
        // The shuffle control maps to its own action on the same message.
        let shuffle = Emoji::Default(now_playing::SHUFFLE_EMOJI.to_string());
        assert_eq!(
            control_action_for(current, message, channel, &shuffle),
            Some(ControlAction::Shuffle)
        );
        assert_eq!(
            control_action_for(current, Id::new(8), channel, &shuffle),
            None
        );
        // A different message id or channel id: not ours.
        assert_eq!(
            control_action_for(current, Id::new(8), channel, &skip),
            None
        );
        assert_eq!(
            control_action_for(current, message, Id::new(43), &skip),
            None
        );
        // A non-control emoji on our message: not a control.
        assert_eq!(
            control_action_for(current, message, channel, &Emoji::Default("🎉".to_string())),
            None
        );
        // The 💥 easter egg is recognised on our message (it is not one of the
        // controls the bot adds, but a user adding it still gets the action).
        let blast = Emoji::Default(now_playing::BLAST_EMOJI.to_string());
        assert_eq!(
            control_action_for(current, message, channel, &blast),
            Some(ControlAction::Blast)
        );
        // ... and it still needs the right message: another message is ignored.
        assert_eq!(
            control_action_for(current, Id::new(8), channel, &blast),
            None
        );
        // No now-playing message at all: nothing to control.
        assert_eq!(control_action_for(None, message, channel, &skip), None);
    }
}
