use super::{
    api, auth, discover, lyrics, playback, playback_auth, queue::Queue, stats, storage, sync,
};
use crate::{contracts::*, domain::*};
use std::collections::{HashMap, HashSet};
use tokio::task::JoinSet;

/// A longer gap between 100 ms observation ticks means the process was suspended.
const SLEEP_GAP: std::time::Duration = std::time::Duration::from_secs(5);
/// How long after waking a dropped session is blamed on sleep rather than the network.
const WAKE_GRACE: std::time::Duration = std::time::Duration::from_secs(120);
/// How long a song interrupted by a dropped session waits for the reconnect to resume.
const RESUME_WINDOW: std::time::Duration = std::time::Duration::from_secs(120);

type BootstrapResult = Result<(auth::Tokens, String, playback_auth::Setup, Vec<Track>), AppError>;

pub(super) enum Job {
    Login(
        RequestId,
        u64,
        Result<(auth::Tokens, String, playback_auth::Setup), AppError>,
    ),
    /// The tokens are the saved ones, or their refreshed replacement even when the check
    /// after the refresh failed.
    Bootstrap(u64, auth::Tokens, BootstrapResult),
    PlaybackAuthorization(RequestId, u64, playback_auth::Setup),
    /// Refreshed tokens, kept even when the identity check after them fails.
    Refresh(
        u64,
        Result<(auth::Tokens, Result<String, AppError>), AppError>,
    ),
    Response(RequestId, Result<Response, AppError>),
    Artwork(RequestId, String, Result<Vec<u8>, AppError>),
    Lyrics(RequestId, SpotifyId, Result<Option<Lyrics>, AppError>),
    QueuePage(
        RequestId,
        u64,
        PageRequest,
        u64,
        Vec<QueueEntry>,
        HashSet<u64>,
        Result<Vec<Track>, AppError>,
    ),
    Source(
        RequestId,
        u64,
        u64,
        Option<String>,
        Result<api::LoadedSource, AppError>,
    ),
    Track(
        RequestId,
        u64,
        u64,
        Option<String>,
        SpotifyId,
        Result<Vec<Track>, AppError>,
    ),
    Connect(RequestId, u64, Option<String>, playback_auth::Setup),
    /// A background reconnect after the playback session dropped. It resumes only songs
    /// the drop interrupted, which are left Loading until then.
    Reconnect(u64, playback_auth::Setup),
    CurrentMetadata(SpotifyId, Result<Vec<Track>, AppError>),
    RemotePoll(u64, u64, Result<super::remote::Observation, AppError>),
    RemoteCommand(
        RequestId,
        u64,
        Option<String>,
        Result<Option<super::remote::Observation>, AppError>,
    ),
    LocalTransfer(
        RequestId,
        u64,
        u64,
        Option<String>,
        Result<super::transfer::LocalTransfer, AppError>,
    ),
    ObservedMetadata(u64, Result<Vec<Track>, AppError>),
    /// A Discover batch: the first one answers its request, refills have none.
    Discover(
        Option<RequestId>,
        u64,
        u64,
        Result<discover::Batch, AppError>,
    ),
}

/// Runs the responsive mutable backend owner. Network/auth/session jobs are cancellable and
/// bounded; player events and commands continue to be consumed while those jobs are pending.
pub(super) async fn run(mut port: BackendPort) -> Result<(), AppError> {
    let store = storage::Storage::open().map_err(|e| safe(ErrorKind::Internal, &e))?;
    let settings = store
        .settings()
        .map_err(|e| safe(ErrorKind::Internal, &e))?;
    playback::set_autoplay(settings.autoplay);
    let mut q = match store.session().map_err(|e| safe(ErrorKind::Internal, &e))? {
        Some(s) => Queue::restore(s, rand::random()).map_err(|e| safe(ErrorKind::Internal, e))?,
        None => Queue::empty(rand::random()),
    };
    let api = api::Api::new()?;
    // An unreadable credential store (locked or denied keychain) blocks sign-in until the
    // user retries, instead of stopping the backend.
    let (mut tokens, vault_error) = match auth::Vault::load() {
        Ok(tokens) => (tokens, None),
        Err(e) => (None, Some(e)),
    };
    let mut lyrics = lyrics::Client::new(lyrics::Client::load_key()?)?;
    let mut state = super::initial_state();
    state.lyrics_key_set = lyrics.has_key();
    state.settings = settings.clone();
    state.cache_limit_bytes = settings.cache_limit_bytes;
    store.measure_audio();
    state.cache_used_bytes = store
        .used_bytes()
        .map_err(|e| safe(ErrorKind::Internal, &e))?;
    playback::set_audio_cache(store.audio_dir(), state.cache_limit_bytes);
    state.player.volume = q.snapshot.volume;
    state.player.shuffle = q.snapshot.shuffle;
    state.player.repeat = q.snapshot.repeat;
    state.player.current_entry_id = q.snapshot.current.as_ref().map(|x| x.entry_id);
    state.player.status = if q.snapshot.current.is_some() {
        PlaybackStatus::Paused
    } else {
        PlaybackStatus::Stopped
    };
    state.auth = if settings.client_id.is_none() {
        AuthState::NeedsClientId
    } else if let Some(reason) = vault_error {
        AuthState::Blocked { reason }
    } else if tokens.is_some() {
        AuthState::Restoring
    } else {
        AuthState::SignedOut
    };
    let _ = port.state.send(state.clone());

    let mut jobs = JoinSet::new();
    // Thumbnail downloads have their own small budget so visible grids never starve browsing.
    let mut art_jobs = JoinSet::new();
    let mut handles: HashMap<RequestId, tokio::task::AbortHandle> = HashMap::new();
    let mut cancelled = HashSet::new();
    let mut login_ids = HashSet::new();
    let mut player: Option<playback::Playback> = None;
    let mut player_events: Option<librespot_playback::player::PlayerEventChannel> = None;
    let mut metadata: HashMap<SpotifyId, Track> = HashMap::new();
    let mut metadata_requested_for: Option<u64> = None;
    let mut auth_epoch = 0_u64;
    let mut background_auth: Option<tokio::task::AbortHandle> =
        spawn_bootstrap(&api, auth_epoch, &tokens, &state, &q, &mut jobs);
    let mut reconnect: Option<tokio::task::AbortHandle> = None;
    // Instants and timers stop during sleep; the wall clock shows when the Mac woke.
    let mut last_wall = std::time::SystemTime::now();
    let mut woke_at: Option<std::time::Instant> = None;
    // A song the dropped session interrupted resumes only if it reconnects before this.
    let mut resume_until: Option<std::time::Instant> = None;
    // Paces wake-up refreshes, so a failing refresh is not retried on every observation tick.
    let mut last_wake_refresh: Option<std::time::Instant> = None;
    let mut last_position_checkpoint = std::time::Instant::now();
    let mut refresh_tick = tokio::time::interval(std::time::Duration::from_secs(30));
    refresh_tick.tick().await;
    let mut observation_tick = tokio::time::interval(std::time::Duration::from_millis(100));
    observation_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut polling = super::remote::Polling::new();
    let mut discovery = discover::State::default();
    let mut listening = stats::Recorder::default();
    let (sync_actions, mut sync_state) =
        sync::start(store.reopen().map_err(|e| safe(ErrorKind::Internal, &e))?);

    let mut logged_auth = (String::new(), PlaybackAuth::default());
    loop {
        let auth_now = (
            format!("{:?}", state.auth),
            state.connect.playback_auth.clone(),
        );
        if auth_now != logged_auth {
            log::info!("auth={} playback_auth={:?}", auth_now.0, auth_now.1);
            logged_auth = auth_now;
        }
        if !state.connect.is_remote()
            && player.as_ref().is_none_or(|p| p.connect.is_none())
            && let Some(entry) = &q.snapshot.current
            && state.player.current.is_none()
            && metadata_requested_for != Some(entry.entry_id)
            && jobs.len() < 4
            // Until startup sign-in finishes, the saved token may have expired.
            && matches!(state.auth, AuthState::Ready { .. })
            && let Some(token) = tokens.as_ref()
        {
            metadata_requested_for = Some(entry.entry_id);
            let track_id = entry.track_id.clone();
            let access_token = token.access_token.clone();
            let api = api.clone();
            jobs.spawn(async move {
                let result = api
                    .hydrate_tracks(&access_token, std::slice::from_ref(&track_id))
                    .await;
                Job::CurrentMetadata(track_id, result)
            });
        }
        tokio::select! {
            biased;
            command = port.commands.recv(), if port.events.capacity() > 0 || port.commands.is_closed() => {
                let Some(command) = command else {
                    jobs.abort_all(); if let Some(p) = &player { p.stop(); }
                    listening.finish(&store, std::time::Instant::now());
                    return store.save_session(&q.snapshot).map_err(|e| safe(ErrorKind::Internal, &e));
                };
                let id = command.id;
                if matches!(command.action, Action::Quit) {
                    jobs.abort_all(); if let Some(p) = &player { p.stop(); }
                    listening.finish(&store, std::time::Instant::now());
                    store.save_session(&q.snapshot).map_err(|e| safe(ErrorKind::Internal, &e))?;
                    emit_shutdown(&port.events, id).await; return Ok(());
                }
                let persist = action_changes_session(&command.action) && !state.connect.is_remote();
                if let Action::SetVisible(visible) = &command.action {
                    polling.visible = *visible;
                    if *visible { polling.next = std::time::Instant::now(); }
                }
                let invalidates_auth = matches!(&command.action, Action::Logout | Action::BeginLogin)
                    || matches!(&command.action, Action::Configure(settings)
                        if settings.client_id != state.settings.client_id && storage::valid_settings(settings));
                if invalidates_auth {
                    auth_epoch = auth_epoch.wrapping_add(1);
                    jobs.abort_all();
                    // An aborted lookup of the current song's details must run again.
                    metadata_requested_for = None;
                    for (request, handle) in handles.drain() {
                        handle.abort();
                        emit(&port.events, Event::Completed { id: request, result: Err(safe(ErrorKind::Authentication, "account changed; retry the request")) });
                    }
                    cancelled.clear();
                    login_ids.clear();
                    if let Some(h) = background_auth.take() { h.abort(); }
                    if let Some(h) = reconnect.take() { h.abort(); }
                    polling = super::remote::Polling::new();
                    state.connect = ConnectState::default();
                }
                // Pause freezes the extrapolated position; Seek replaces it in the
                // synchronous command handler. Both need a fresh, matching instant.
                if !state.connect.is_remote()
                    && player.as_ref().is_some_and(|p| p.connect.is_none())
                    && matches!(command.action, Action::Pause | Action::Seek { .. } | Action::TransferPlayback { .. }) {
                    playback::advance_anchor(&mut state.player, std::time::Instant::now());
                    q.snapshot.position_ms = state.player.position_ms;
                }
                if invalidates_auth || matches!(command.action, Action::Play(_) | Action::PlayDiscover | Action::Logout) {
                    discovery.stop();
                    state.discover_active = false;
                }
                let result = if let Action::Sync(action) = command.action {
                    Some(sync_actions.try_send(action).map(|()| Response::Accepted)
                        .map_err(|_| safe(ErrorKind::Unavailable, "sync is busy; try again")))
                } else if matches!(command.action, Action::RetryLogin) {
                    Some(retry_login(&api, auth_epoch, &mut tokens, &mut state, &q, &mut jobs, &mut background_auth))
                } else if matches!(command.action, Action::PlayDiscover) {
                    start_discover(id, auth_epoch, &discovery, &api, &store, &state, &tokens, &player, &mut jobs, &mut handles)
                } else {
                    super::commands::handle_command(command.action, id, auth_epoch, &api, &mut lyrics, &store, &mut q, &mut state,
                        &mut tokens, &mut player, &mut player_events, &metadata, &mut jobs, &mut art_jobs, &mut handles, &mut cancelled, &mut login_ids, &port.events)
                };
                if let Some(result) = result { emit(&port.events, Event::Completed { id, result }); }
                if persist { checkpoint(&store, &q, &port.events); }
                let _ = port.state.send(state.clone());
            }
            Some(joined) = jobs.join_next(), if !jobs.is_empty() => {
                if let Ok(job) = joined {
                    finish_job(job, auth_epoch, &store, &port.events, &mut q, &mut state, &mut tokens, &mut player,
                        &mut player_events, &mut metadata, &mut jobs, &mut handles, &mut cancelled, &mut polling, &mut discovery);
                    if background_auth.as_ref().is_some_and(|h| h.is_finished()) { background_auth = None; }
                    let _ = port.state.send(state.clone());
                }
            }
            Some(joined) = art_jobs.join_next(), if !art_jobs.is_empty() => {
                if let Ok(job) = joined {
                    finish_job(job, auth_epoch, &store, &port.events, &mut q, &mut state, &mut tokens, &mut player,
                        &mut player_events, &mut metadata, &mut jobs, &mut handles, &mut cancelled, &mut polling, &mut discovery);
                    let _ = port.state.send(state.clone());
                }
            }
            Ok(()) = sync_state.changed() => {
                state.sync = sync_state.borrow_and_update().clone();
                let _ = port.state.send(state.clone());
            }
            _ = observation_tick.tick() => {
                let now = std::time::Instant::now();
                let wall = std::time::SystemTime::now();
                if wall.duration_since(last_wall).is_ok_and(|gap| gap >= SLEEP_GAP) {
                    woke_at = Some(now);
                }
                last_wall = wall;
                if resume_until.is_some_and(|until| now >= until) {
                    resume_until = None;
                    if player.is_none() && state.player.status == PlaybackStatus::Loading {
                        state.player.status = PlaybackStatus::Paused;
                        let _ = port.state.send(state.clone());
                    }
                }
                if playback::settle_finished(&mut state.player, now) {
                    if !state.connect.is_remote() {
                        q.snapshot.position_ms = state.player.position_ms;
                    }
                    let _ = port.state.send(state.clone());
                }
                // Only this device's playback is recorded here; the server records other devices.
                if state.connect.is_remote() {
                    listening.finish(&store, now);
                } else {
                    listening.observe(&state.player, playback::position_at(&state.player, now), now, &store);
                }
                if follow_discovery(auth_epoch, &mut discovery, &api, &store, &q, &mut state, &tokens, &player, &mut jobs) {
                    let _ = port.state.send(state.clone());
                }
                let mut live = None;
                let mut healthy = false;
                let mut spirc = false;
                if let Some(p) = player.as_mut()
                    && let Some(connect) = p.connect.as_mut() {
                        spirc = true;
                        healthy = connect.healthy();
                        state.connect.this_device_id = Some(connect.device_id.clone());
                        if connect.observations.has_changed().unwrap_or(false) {
                            live = connect.observations.borrow_and_update().clone();
                        }
                }
                if let Some(observation) = live {
                    polling.last_live = Some(std::time::Instant::now());
                    polling.revision = polling.revision.wrapping_add(1);
                    super::remote::apply(&mut state, observation, RemoteSource::Live, spirc);
                    hydrate_observation(&mut state, &metadata);
                    if spirc && !state.connect.is_remote() && observe_spirc(&mut state, &mut q) {
                        checkpoint(&store, &q, &port.events);
                    }
                    request_observed_metadata(&state, &metadata, &tokens, &api, auth_epoch, &mut jobs);
                    let _ = port.state.send(state.clone());
                }
                if spirc && !healthy {
                    log::warn!("Spotify Connect session ended; reconnecting");
                    let was_playing = release_playback(&mut q, &mut player, &mut player_events, &mut state);
                    checkpoint(&store, &q, &port.events);
                    // Sleep drops the session too, and music should not start by itself on wake.
                    let woke = woke_at.is_some_and(|at| now.saturating_duration_since(at) < WAKE_GRACE);
                    if was_playing && !woke {
                        state.player.status = PlaybackStatus::Loading;
                        resume_until = Some(now + RESUME_WINDOW);
                    }
                    if reconnect.as_ref().is_none_or(|h| h.is_finished()) {
                        reconnect = spawn_reconnect(auth_epoch, &state, &q, &player, &mut jobs);
                    }
                    let _ = port.state.send(state.clone());
                }
                let recent = super::connect::live_recent(polling.last_live, healthy);
                if !recent && state.connect.source == RemoteSource::Live {
                    state.connect.source = RemoteSource::Polling;
                    let _ = port.state.send(state.clone());
                }
                // After sleep the access token can be past its expiry before the 30-second
                // refresh tick runs, so refresh now instead of polling with it.
                let expired = tokens.as_ref().is_some_and(auth::expiring);
                if expired && background_auth.is_none()
                    && last_wake_refresh.is_none_or(|at| at.elapsed() >= std::time::Duration::from_secs(30)) {
                    background_auth = spawn_refresh(&api, auth_epoch, &tokens, &state, &mut jobs);
                    if background_auth.is_some() { last_wake_refresh = Some(std::time::Instant::now()); }
                }
                if polling.due() && !recent && !expired && jobs.len() < 4
                    && matches!(state.auth, AuthState::Ready { .. })
                    && let Some(token) = tokens.as_ref() {
                    polling.pending = true;
                    let details = std::time::Instant::now() >= polling.details_at;
                    if details { polling.details_at = std::time::Instant::now() + std::time::Duration::from_secs(30); }
                    let a = api.clone(); let token = token.access_token.clone(); let epoch = auth_epoch; let revision = polling.revision;
                    jobs.spawn(async move { Job::RemotePoll(epoch, revision, a.observe(&token, details).await) });
                }
            }
            _ = refresh_tick.tick() => {
                if let Err(error) = store.prune_lyrics(storage::now()) {
                    emit(&port.events, Event::Notice(safe(ErrorKind::Internal, &error)));
                }
                if background_auth.is_none() && jobs.len() < 4 && matches!(state.auth, AuthState::Retrying { .. }) {
                    background_auth = spawn_bootstrap(&api, auth_epoch, &tokens, &state, &q, &mut jobs);
                    let _ = port.state.send(state.clone());
                } else if background_auth.is_none() {
                    background_auth = spawn_refresh(&api, auth_epoch, &tokens, &state, &mut jobs);
                }
                if reconnect.as_ref().is_some_and(|h| h.is_finished()) { reconnect = None; }
                if reconnect.is_none() {
                    reconnect = spawn_reconnect(auth_epoch, &state, &q, &player, &mut jobs);
                }
            }
            _ = port.events.closed() => {
                jobs.abort_all(); if let Some(p) = &player { p.stop(); }
                listening.finish(&store, std::time::Instant::now());
                return store.save_session(&q.snapshot).map_err(|e| safe(ErrorKind::Internal, &e));
            }
            event = async { match player_events.as_mut() { Some(rx) => rx.recv().await, None => std::future::pending().await } } => {
                match event {
                    Some(event) => {
                        let track = state.player.current.as_ref().map(|t| t.id.clone());
                        let dirty = handle_player_event(event, &mut q, &mut state, player.as_ref(), &metadata, &port.events);
                        if state.player.current.as_ref().map(|t| &t.id) != track.as_ref() {
                            request_observed_metadata(&state, &metadata, &tokens, &api, auth_epoch, &mut jobs);
                        }
                        if dirty || last_position_checkpoint.elapsed() >= std::time::Duration::from_secs(30) {
                            checkpoint(&store, &q, &port.events); last_position_checkpoint = std::time::Instant::now();
                        }
                        let _ = port.state.send(state.clone());
                    }
                    None => {
                        release_playback(&mut q, &mut player, &mut player_events, &mut state);
                        state.connect.playback_auth = PlaybackAuth::Failed("Local audio session disconnected; enable playback again to reconnect".into());
                        emit(&port.events, Event::Notice(safe(ErrorKind::Unavailable, "audio player event channel closed")));
                        let _ = port.state.send(state.clone());
                    }
                }
            }
            else => break,
        }
    }
    if let Some(p) = &player {
        p.stop();
    }
    listening.finish(&store, std::time::Instant::now());
    store
        .save_session(&q.snapshot)
        .map_err(|e| safe(ErrorKind::Internal, &e))
}

#[allow(clippy::too_many_arguments)]
/// Applies one completed asynchronous job to actor-owned state.
fn finish_job(
    job: Job,
    auth_epoch: u64,
    store: &storage::Storage,
    events: &tokio::sync::mpsc::Sender<Event>,
    q: &mut Queue,
    state: &mut AppState,
    tokens: &mut Option<auth::Tokens>,
    player: &mut Option<playback::Playback>,
    player_events: &mut Option<librespot_playback::player::PlayerEventChannel>,
    metadata: &mut HashMap<SpotifyId, Track>,
    jobs: &mut JoinSet<Job>,
    handles: &mut HashMap<RequestId, tokio::task::AbortHandle>,
    cancelled: &mut HashSet<RequestId>,
    polling: &mut super::remote::Polling,
    discovery: &mut discover::State,
) {
    match job {
        Job::Discover(id, epoch, generation, result) => {
            if let Some(id) = id {
                handles.remove(&id);
                if cancelled.remove(&id) {
                    return;
                }
            }
            if epoch != auth_epoch || generation != discovery.generation {
                if let Some(id) = id {
                    let error = safe(
                        ErrorKind::StaleQueue,
                        "playback changed while Discover was loading",
                    );
                    emit(
                        events,
                        Event::Completed {
                            id,
                            result: Err(error),
                        },
                    );
                }
                return;
            }
            let batch = match result {
                Ok(batch) => batch,
                Err(error) => {
                    match (id, discovery.run.as_mut()) {
                        (Some(id), _) => emit(
                            events,
                            Event::Completed {
                                id,
                                result: Err(error),
                            },
                        ),
                        (None, Some(run)) => {
                            log::warn!("Discover batch failed: {}", error.message);
                            run.batch_failed(std::time::Instant::now());
                        }
                        (None, None) => {}
                    }
                    return;
                }
            };
            match &batch.recent {
                Ok(recent) => {
                    if let Err(error) = store.record_listens(recent) {
                        log::warn!("could not record recent plays: {error}");
                    }
                }
                Err(error) if id.is_some() && error.kind == ErrorKind::Permission => emit(
                    events,
                    Event::Notice(safe(
                        ErrorKind::Permission,
                        "Sign out and in again so Discover can also skip songs you recently played on other devices.",
                    )),
                ),
                Err(_) => {}
            }
            let ids: Vec<SpotifyId> = batch.tracks.iter().map(|t| t.id.clone()).collect();
            insert_metadata(
                metadata,
                batch.tracks.clone(),
                state.player.current.as_ref().map(|t| &t.id),
            );
            let Some(id) = id else {
                // Refill: another device's Connect playback already queued the batch.
                if let Some(run) = discovery.run.as_mut() {
                    run.refilling = false;
                    run.served.extend(ids.iter().cloned());
                    let local = player.as_ref().and_then(|p| p.connect.as_ref());
                    if let Some(connect) = local.filter(|_| !state.connect.is_remote()) {
                        if let Err(error) = connect.queue(&ids) {
                            log::warn!("Discover batch could not be queued: {error}");
                        }
                    } else if !follows_connect(state, player) && q.enqueue(ids, false).is_ok() {
                        sync_queue(state, q);
                        checkpoint(store, q, events);
                    }
                }
                return;
            };
            let result = if let Some(connect) = player.as_ref().and_then(|p| p.connect.as_ref()) {
                connect
                    .load(ids, 0, 0, true)
                    .map_err(|e| safe(ErrorKind::Unavailable, &e))
            } else {
                let mut candidate = q.clone();
                candidate
                    .activate(SpotifyId("discover".into()), "discover".into(), ids, 0)
                    .map_err(|e| safe(ErrorKind::InvalidInput, e))
                    .map(|()| {
                        *q = candidate;
                        checkpoint(store, q, events);
                        state.player.current = q
                            .snapshot
                            .current
                            .as_ref()
                            .and_then(|e| metadata.get(&e.track_id))
                            .cloned();
                        load_current(q, state, player, true);
                    })
            };
            if result.is_ok() {
                sync_queue(state, q);
                state.player.status = PlaybackStatus::Loading;
                discovery.run = Some(discover::Run::new(&batch.tracks));
                state.discover_active = true;
            }
            emit(
                events,
                Event::Completed {
                    id,
                    result: result.map(|()| Response::Accepted),
                },
            );
        }
        Job::RemotePoll(epoch, revision, result) => {
            if epoch != auth_epoch {
                return;
            }
            polling.pending = false;
            if revision != polling.revision {
                return;
            }
            let decoder_owned =
                player.as_ref().is_some_and(|p| p.connect.is_some()) && !state.connect.is_remote();
            polling.finish(&result, &mut state.connect.source, decoder_owned);
            match result {
                Ok(observation) => {
                    polling.notice_kind = None;
                    let was_remote = state.connect.is_remote();
                    super::remote::apply(
                        state,
                        observation,
                        RemoteSource::Polling,
                        player.as_ref().is_some_and(|p| p.connect.is_some()),
                    );
                    hydrate_observation(state, metadata);
                    if player.as_ref().is_some_and(|p| p.connect.is_some())
                        && !state.connect.is_remote()
                        && observe_spirc(state, q)
                    {
                        checkpoint(store, q, events);
                    }
                    // Pause once when another device takes over, not on every poll.
                    if !was_remote
                        && state.connect.is_remote()
                        && let Some(p) = player.as_ref().filter(|p| p.connect.is_none())
                    {
                        p.pause();
                    }
                }
                Err(error) => {
                    if matches!(
                        error.kind,
                        ErrorKind::Permission | ErrorKind::Authentication
                    ) && polling.notice_kind != Some(error.kind)
                    {
                        polling.notice_kind = Some(error.kind);
                        emit(events, Event::Notice(error));
                    }
                }
            }
        }
        Job::LocalTransfer(id, epoch, revision, device, result) => {
            handles.remove(&id);
            if cancelled.remove(&id) || epoch != auth_epoch {
                return;
            }
            let result = result.and_then(|transfer| {
                if revision != state.player.queue_revision
                    || device != state.connect.active_device_id
                    || !player.as_ref().is_some_and(|p| p.connect.is_none())
                {
                    return Err(safe(
                        ErrorKind::StaleQueue,
                        "playback changed while transferring; retry",
                    ));
                }
                let source = transfer.source;
                let mut candidate = q.clone();
                candidate
                    .activate(
                        source.source_id,
                        source.snapshot_id,
                        source.tracks,
                        source.start,
                    )
                    .map_err(|e| safe(ErrorKind::InvalidInput, e))?;
                candidate.set_shuffle(transfer.shuffle);
                candidate.snapshot.repeat = transfer.repeat;
                candidate.snapshot.position_ms = transfer.position_ms;
                store
                    .save_session(&candidate.snapshot)
                    .map_err(|e| safe(ErrorKind::Internal, &e))?;
                *q = candidate;
                insert_metadata(
                    metadata,
                    source.metadata,
                    q.snapshot.current.as_ref().map(|e| &e.track_id),
                );
                state.connect.activate_this_device();
                state.connect.context_uri = transfer.context_uri;
                state.connect.queue_preview.clear();
                state.connect.queued = 0;
                sync_queue(state, q);
                state.player.current = q
                    .snapshot
                    .current
                    .as_ref()
                    .and_then(|e| metadata.get(&e.track_id))
                    .cloned();
                load_current(q, state, player, transfer.play);
                polling.revision = polling.revision.wrapping_add(1);
                Ok(Response::Accepted)
            });
            emit(events, Event::Completed { id, result });
        }
        Job::RemoteCommand(id, epoch, transfer_target, result) => {
            handles.remove(&id);
            if cancelled.remove(&id) || epoch != auth_epoch {
                return;
            }
            if let Ok(observation) = &result {
                if let Some(target) = transfer_target
                    && player.as_ref().is_some_and(|p| p.connect.is_none())
                {
                    state.player.status = PlaybackStatus::Paused;
                    state.player.current_entry_id = None;
                    state.connect.active_device_id = Some(target.clone());
                    for device in &mut state.connect.devices {
                        device.is_active = device.id.as_ref() == Some(&target);
                    }
                }
                if let Some(observation) = observation {
                    // Device/queue requests can finish after a newer dealer snapshot.
                    if observation.observed_at >= state.player.observed_at {
                        let source = if state.connect.source == RemoteSource::Live {
                            RemoteSource::Live
                        } else {
                            RemoteSource::Polling
                        };
                        super::remote::apply(
                            state,
                            observation.clone(),
                            source,
                            player.as_ref().is_some_and(|p| p.connect.is_some()),
                        );
                    }
                } else {
                    // A control may not produce a cluster update after a protocol failure.
                    polling.last_live = None;
                }
                polling.revision = polling.revision.wrapping_add(1);
                polling.next = std::time::Instant::now();
                polling.details_at = std::time::Instant::now();
            } else if let Err(error) = &result
                && error.kind == ErrorKind::RateLimited
            {
                polling.next = std::time::Instant::now()
                    + std::time::Duration::from_secs(error.retry_after_seconds.unwrap_or(5).max(1));
            }
            emit(
                events,
                Event::Completed {
                    id,
                    result: result.map(|_| Response::Accepted),
                },
            );
        }
        Job::ObservedMetadata(epoch, result) => {
            if epoch != auth_epoch {
                return;
            }
            if let Ok(tracks) = result {
                insert_metadata(
                    metadata,
                    tracks,
                    state.player.current.as_ref().map(|t| &t.id),
                );
                hydrate_observation(state, metadata);
            }
        }
        Job::CurrentMetadata(track_id, result) => {
            if !state.connect.is_remote()
                && player.as_ref().is_none_or(|p| p.connect.is_none())
                && q.snapshot
                    .current
                    .as_ref()
                    .is_some_and(|entry| entry.track_id == track_id)
            {
                match result {
                    Ok(tracks) => {
                        insert_metadata(metadata, tracks, Some(&track_id));
                        state.player.current = metadata.get(&track_id).cloned();
                    }
                    Err(error) => emit(events, Event::Notice(error)),
                }
            }
        }
        Job::Response(id, r) => {
            handles.remove(&id);
            if !cancelled.remove(&id) {
                emit(events, Event::Completed { id, result: r });
            }
        }
        Job::Lyrics(id, track_id, result) => {
            handles.remove(&id);
            if cancelled.remove(&id) {
                return;
            }
            if let Ok(lyrics) = &result
                && let Err(error) = store.cache_lyrics(&track_id, lyrics)
            {
                emit(
                    events,
                    Event::Notice(safe(
                        ErrorKind::Internal,
                        &format!("could not cache lyrics: {error}"),
                    )),
                );
            }
            emit(
                events,
                Event::Completed {
                    id,
                    result: result.map(Response::Lyrics),
                },
            );
        }
        Job::Artwork(id, key, r) => {
            handles.remove(&id);
            if cancelled.remove(&id) {
                return;
            }
            if let Ok(bytes) = &r {
                let budget: u64 = storage::artwork_budget(state.cache_limit_bytes);
                if let Err(e) = store.cache_artwork(&key, bytes, budget) {
                    emit(
                        events,
                        Event::Notice(safe(
                            ErrorKind::Internal,
                            &format!("could not cache artwork: {e}"),
                        )),
                    );
                }
                state.cache_used_bytes = store.used_bytes().unwrap_or(state.cache_used_bytes);
            }
            emit(
                events,
                Event::Completed {
                    id,
                    result: r.map(|bytes| Response::Artwork { bytes }),
                },
            );
        }
        Job::QueuePage(id, revision, page, total, entries, explicit, r) => {
            handles.remove(&id);
            if cancelled.remove(&id) {
                return;
            }
            match r {
                Err(e) => emit(events, Event::Completed { id, result: Err(e) }),
                Ok(xs) => {
                    insert_metadata(
                        metadata,
                        xs,
                        q.snapshot.current.as_ref().map(|e| &e.track_id),
                    );
                    if revision != state.player.queue_revision {
                        emit(
                            events,
                            Event::Completed {
                                id,
                                result: Err(safe(ErrorKind::StaleQueue, "queue changed")),
                            },
                        )
                    } else {
                        let next_offset: u64 = page.offset.saturating_add(entries.len() as u64);
                        let items = entries
                            .iter()
                            .map(|e| QueueItem {
                                entry: e.clone(),
                                track: metadata.get(&e.track_id).cloned(),
                                explicit: explicit.contains(&e.entry_id),
                            })
                            .collect();
                        emit(
                            events,
                            Event::Completed {
                                id,
                                result: Ok(Response::Page(PageData::Queue {
                                    revision,
                                    page: Page {
                                        offset: page.offset,
                                        total: Some(total),
                                        has_more: next_offset < total,
                                        items,
                                        next_offset,
                                    },
                                })),
                            },
                        )
                    }
                }
            }
        }
        Job::Source(id, epoch, revision, device, r) => {
            handles.remove(&id);
            if cancelled.remove(&id) {
                return;
            }
            if epoch != auth_epoch
                || revision != state.player.queue_revision
                || taken_over(&device, state)
            {
                emit(
                    events,
                    Event::Completed {
                        id,
                        result: Err(safe(
                            ErrorKind::StaleQueue,
                            "playback changed while the source was loading; retry",
                        )),
                    },
                );
                return;
            }
            match r {
                Err(e) => emit(events, Event::Completed { id, result: Err(e) }),
                Ok(s) => {
                    let selected = s.tracks.get(s.start).cloned();
                    insert_metadata(metadata, s.metadata, selected.as_ref());
                    let mut candidate = q.clone();
                    if let Err(e) =
                        candidate.activate(s.source_id, s.snapshot_id, s.tracks, s.start)
                    {
                        emit(
                            events,
                            Event::Completed {
                                id,
                                result: Err(safe(ErrorKind::InvalidInput, e)),
                            },
                        );
                        return;
                    }
                    if let Err(e) = store.save_session(&candidate.snapshot) {
                        emit(
                            events,
                            Event::Completed {
                                id,
                                result: Err(safe(
                                    ErrorKind::Internal,
                                    &format!("could not save playback session: {e}"),
                                )),
                            },
                        );
                        return;
                    }
                    *q = candidate;
                    sync_queue(state, q);
                    state.player.current = q
                        .snapshot
                        .current
                        .as_ref()
                        .and_then(|e| metadata.get(&e.track_id))
                        .cloned();
                    let r = start_current(id, auth_epoch, q, state, tokens, player, jobs, handles);
                    if let Some(result) = r {
                        emit(events, Event::Completed { id, result });
                    }
                }
            }
        }
        Job::Track(id, epoch, revision, device, track, r) => {
            handles.remove(&id);
            if cancelled.remove(&id) {
                return;
            }
            if epoch != auth_epoch
                || revision != state.player.queue_revision
                || taken_over(&device, state)
            {
                emit(
                    events,
                    Event::Completed {
                        id,
                        result: Err(safe(
                            ErrorKind::StaleQueue,
                            "playback changed while the source was loading; retry",
                        )),
                    },
                );
                return;
            }
            match r {
                Err(e) => emit(events, Event::Completed { id, result: Err(e) }),
                Ok(xs) => {
                    insert_metadata(metadata, xs, Some(&track));
                    if !metadata.contains_key(&track) {
                        emit(
                            events,
                            Event::Completed {
                                id,
                                result: Err(safe(
                                    ErrorKind::Unavailable,
                                    "Spotify track is unavailable",
                                )),
                            },
                        );
                        return;
                    }
                    let mut candidate = q.clone();
                    if let Err(e) = candidate.activate_track(track) {
                        emit(
                            events,
                            Event::Completed {
                                id,
                                result: Err(safe(ErrorKind::InvalidInput, e)),
                            },
                        );
                        return;
                    }
                    if let Err(e) = store.save_session(&candidate.snapshot) {
                        emit(
                            events,
                            Event::Completed {
                                id,
                                result: Err(safe(
                                    ErrorKind::Internal,
                                    &format!("could not save playback session: {e}"),
                                )),
                            },
                        );
                        return;
                    }
                    *q = candidate;
                    sync_queue(state, q);
                    state.player.current = q
                        .snapshot
                        .current
                        .as_ref()
                        .and_then(|e| metadata.get(&e.track_id))
                        .cloned();
                    if let Some(result) =
                        start_current(id, auth_epoch, q, state, tokens, player, jobs, handles)
                    {
                        emit(events, Event::Completed { id, result });
                    }
                }
            }
        }
        Job::Connect(id, epoch, device, r) => {
            handles.remove(&id);
            if cancelled.remove(&id) || epoch != auth_epoch {
                return;
            }
            if taken_over(&device, state) {
                emit(
                    events,
                    Event::Completed {
                        id,
                        result: Err(safe(
                            ErrorKind::StaleQueue,
                            "active device changed while connecting; retry",
                        )),
                    },
                );
                return;
            }
            // A quick second Play started its own connection; the first one already plays
            // the current song, so keep it instead of restarting on the newer session.
            if player.is_some() {
                if let Ok(extra) = r.playback {
                    extra.stop();
                }
                emit(
                    events,
                    Event::Completed {
                        id,
                        result: Ok(Response::Accepted),
                    },
                );
                return;
            }
            match install_playback(r, state, events) {
                Ok(mut p) => {
                    install_connect_state(&p, state, events);
                    *player_events = p.take_events();
                    *player = Some(p);
                    load_current(q, state, player, true);
                    emit(
                        events,
                        Event::Completed {
                            id,
                            result: Ok(Response::Accepted),
                        },
                    );
                }
                Err(e) => {
                    state.player.status = PlaybackStatus::Stopped;
                    emit(
                        events,
                        Event::Completed {
                            id,
                            result: Err(safe(ErrorKind::Unavailable, &e)),
                        },
                    );
                }
            }
        }
        Job::Reconnect(epoch, setup) => {
            // A login, play request or authorization may have installed a session meanwhile.
            if epoch != auth_epoch
                || player.is_some()
                || !matches!(state.connect.playback_auth, PlaybackAuth::Ready)
            {
                if let Ok(extra) = setup.playback {
                    extra.stop();
                }
                return;
            }
            if setup.playback.is_err() {
                // Usually offline; keep the consent and try again on a later tick. Spotify
                // may have rotated the refresh token, so the record is still saved.
                if let Some(record) = setup.record
                    && let Err(error) = auth::Vault::store_entry(auth::PLAYBACK_ENTRY, &record)
                {
                    log::warn!("could not save playback credentials: {error}");
                }
                log::info!("Spotify Connect reconnect failed; retrying shortly");
                return;
            }
            let resume =
                state.player.status == PlaybackStatus::Loading && !state.connect.is_remote();
            install_session(setup, q, state, events, player, player_events, resume);
        }
        Job::PlaybackAuthorization(id, epoch, setup) => {
            handles.remove(&id);
            if cancelled.remove(&id) || epoch != auth_epoch {
                return;
            }
            let result = install_playback(setup, state, events)
                .map(|mut p| {
                    install_connect_state(&p, state, events);
                    *player_events = p.take_events();
                    if let Some(old) = player.take() {
                        old.stop();
                    }
                    *player = Some(p);
                    Response::Accepted
                })
                .map_err(|e| safe(ErrorKind::Unavailable, &e));
            emit(events, Event::Completed { id, result });
        }
        Job::Login(id, epoch, r) => {
            handles.remove(&id);
            if cancelled.remove(&id) || epoch != auth_epoch {
                return;
            }
            apply_login(r, Some(id), events, state, tokens, player, player_events, q)
        }
        Job::Bootstrap(epoch, checked, r) => {
            if epoch == auth_epoch {
                match r {
                    // Offline, rate limited or Spotify unavailable: keep the saved sign-in,
                    // including tokens refreshed before the failure.
                    Err(e) if !needs_new_sign_in(e.kind) => {
                        let rotated = tokens
                            .as_ref()
                            .is_none_or(|old| old.access_token != checked.access_token);
                        if rotated {
                            match auth::Vault::store(&checked) {
                                Ok(()) => *tokens = Some(checked),
                                Err(e) => emit(
                                    events,
                                    Event::Notice(safe(ErrorKind::CredentialStore, &e)),
                                ),
                            }
                        }
                        state.auth = AuthState::Retrying {
                            reason: retry_reason(&e),
                        };
                    }
                    Err(e) => apply_login(
                        Err(e),
                        None,
                        events,
                        state,
                        tokens,
                        player,
                        player_events,
                        q,
                    ),
                    Ok((t, uid, p, tracks)) => {
                        insert_metadata(
                            metadata,
                            tracks,
                            q.snapshot.current.as_ref().map(|e| &e.track_id),
                        );
                        apply_login(
                            Ok((t, uid, p)),
                            None,
                            events,
                            state,
                            tokens,
                            player,
                            player_events,
                            q,
                        );
                        state.player.current = q
                            .snapshot
                            .current
                            .as_ref()
                            .and_then(|e| metadata.get(&e.track_id))
                            .cloned();
                    }
                }
            }
        }
        Job::Refresh(epoch, r) => {
            if epoch != auth_epoch {
                return;
            }
            match r {
                Err(e) => {
                    // Spotify revoked the sign-in; requests would only keep failing.
                    if e.kind == ErrorKind::Authentication {
                        state.auth = AuthState::SignedOut;
                    }
                    emit(events, Event::Notice(e))
                }
                Ok((t, identity)) => match auth::Vault::store(&t) {
                    Err(e) => emit(events, Event::Notice(safe(ErrorKind::CredentialStore, &e))),
                    Ok(()) => {
                        *tokens = Some(t);
                        match identity {
                            Ok(uid) => state.auth = AuthState::Ready { user_id: uid },
                            Err(e) => emit(events, Event::Notice(e)),
                        }
                    }
                },
            }
        }
    }
}

/// Starts Discover: gathers the first batch over the playback session, then plays it.
#[allow(clippy::too_many_arguments)]
fn start_discover(
    id: RequestId,
    auth_epoch: u64,
    discovery: &discover::State,
    api: &api::Api,
    store: &storage::Storage,
    state: &AppState,
    tokens: &Option<auth::Tokens>,
    player: &Option<playback::Playback>,
    jobs: &mut JoinSet<Job>,
    handles: &mut HashMap<RequestId, tokio::task::AbortHandle>,
) -> Option<Result<Response, AppError>> {
    let Some(session) = player.as_ref().map(|p| p.session()) else {
        return Some(Err(safe(
            ErrorKind::Authentication,
            "Enable playback & Spotify Connect in Settings → Account to use Discover",
        )));
    };
    if !matches!(state.auth, AuthState::Ready { .. }) {
        return Some(Err(safe(ErrorKind::Authentication, "sign in first")));
    }
    if jobs.len() >= 4 {
        return Some(Err(safe(ErrorKind::Unavailable, "backend is busy")));
    }
    let heard = match store.heard_tracks() {
        Ok(heard) => heard,
        Err(error) => return Some(Err(safe(ErrorKind::Internal, &error))),
    };
    let request = DiscoverRequest {
        api: api.clone(),
        session,
        token: tokens.as_ref().map(|t| t.access_token.clone()),
        exclude: heard,
        size: discover::FIRST_BATCH,
        queue_on: None,
    };
    let generation = discovery.generation;
    let h = jobs
        .spawn(async move { Job::Discover(Some(id), auth_epoch, generation, request.run().await) });
    handles.insert(id, h);
    None
}

/// Records heard tracks and keeps a playing Discover session supplied. Returns whether the
/// published state changed.
#[allow(clippy::too_many_arguments)]
fn follow_discovery(
    auth_epoch: u64,
    discovery: &mut discover::State,
    api: &api::Api,
    store: &storage::Storage,
    q: &Queue,
    state: &mut AppState,
    tokens: &Option<auth::Tokens>,
    player: &Option<playback::Playback>,
    jobs: &mut JoinSet<Job>,
) -> bool {
    let now = std::time::Instant::now();
    if let Some(heard) = discovery
        .listening
        .observe(&state.player, playback::position_at(&state.player, now))
        && let Err(error) = store.record_listens(&[heard])
    {
        log::warn!("could not record a heard track: {error}");
    }
    let Some(run) = discovery.run.as_mut() else {
        return false;
    };
    if !run.observe(state.player.current.as_ref().map(|t| &t.id)) {
        discovery.stop();
        state.discover_active = false;
        return true;
    }
    let connect = follows_connect(state, player);
    let upcoming: Vec<&SpotifyId> = if connect {
        state.connect.queue_preview.iter().map(|t| &t.id).collect()
    } else {
        q.snapshot
            .explicit_queue
            .iter()
            .chain(q.snapshot.remaining.iter())
            .map(|e| &e.track_id)
            .collect()
    };
    if jobs.len() >= 4 || !run.needs_more(upcoming.into_iter(), now) {
        return false;
    }
    let (Some(session), Some(token)) = (player.as_ref().map(|p| p.session()), tokens.as_ref())
    else {
        return false;
    };
    let mut exclude = match store.heard_tracks() {
        Ok(heard) => heard,
        Err(error) => {
            log::warn!("could not read listen history: {error}");
            return false;
        }
    };
    exclude.extend(run.served.iter().cloned());
    // This device's Connect playback is queued through Spirc once the batch arrives; another
    // device's through the Web API, one request per song.
    let queue_on = state.connect.is_remote().then(|| {
        state
            .connect
            .active_device_id
            .clone()
            .or_else(|| state.connect.this_device_id.clone())
    });
    let request = DiscoverRequest {
        api: api.clone(),
        session,
        token: Some(token.access_token.clone()),
        exclude,
        size: discover::REFILL_BATCH,
        queue_on,
    };
    run.refilling = true;
    let generation = discovery.generation;
    jobs.spawn(async move { Job::Discover(None, auth_epoch, generation, request.run().await) });
    false
}

/// Whether Spotify Connect, rather than the local fallback queue, owns what plays.
fn follows_connect(state: &AppState, player: &Option<playback::Playback>) -> bool {
    state.connect.is_remote() || player.as_ref().is_some_and(|p| p.connect.is_some())
}

/// Everything one Discover batch job needs, moved into its task.
struct DiscoverRequest {
    api: api::Api,
    session: librespot_core::Session,
    token: Option<String>,
    /// Heard and already queued tracks.
    exclude: HashSet<SpotifyId>,
    size: usize,
    /// Another Connect device whose queue receives the batch; `None` for the first batch,
    /// which is loaded as a whole, and for this device, which queues it through Spirc.
    queue_on: Option<Option<String>>,
}

impl DiscoverRequest {
    async fn run(mut self) -> Result<discover::Batch, AppError> {
        let recent = match &self.token {
            Some(token) => self.api.recently_played(token).await,
            None => Ok(Vec::new()),
        };
        let liked = discover::liked_tracks(&self.session).await?;
        self.exclude.extend(liked.iter().cloned());
        if let Ok(recent) = &recent {
            self.exclude.extend(recent.iter().cloned());
        }
        let tracks =
            discover::fresh_tracks(&self.session, &liked, &self.exclude, self.size).await?;
        if let (Some(device), Some(token)) = (&self.queue_on, &self.token) {
            let ids = tracks.iter().map(|t| t.id.clone()).collect();
            self.api
                .control(token, device.as_deref(), &Action::AddToQueue(ids))
                .await?;
        }
        Ok(discover::Batch { tracks, recent })
    }
}

/// Persists successful authorization and installs any connected player.
#[allow(
    clippy::too_many_arguments,
    reason = "Install auth and decoder state together on their single owner."
)]
fn apply_login(
    r: Result<(auth::Tokens, String, playback_auth::Setup), AppError>,
    id: Option<RequestId>,
    events: &tokio::sync::mpsc::Sender<Event>,
    state: &mut AppState,
    tokens: &mut Option<auth::Tokens>,
    player: &mut Option<playback::Playback>,
    player_events: &mut Option<librespot_playback::player::PlayerEventChannel>,
    q: &Queue,
) {
    match r {
        Err(e) => {
            state.auth = AuthState::SignedOut;
            if let Some(id) = id {
                emit(events, Event::Completed { id, result: Err(e) })
            } else {
                emit(events, Event::Notice(e))
            }
        }
        Ok((t, uid, p)) => {
            if let Err(e) = auth::Vault::store(&t) {
                let e = safe(ErrorKind::CredentialStore, &e);
                state.auth = AuthState::Blocked {
                    reason: e.message.clone(),
                };
                if let Some(id) = id {
                    emit(events, Event::Completed { id, result: Err(e) })
                } else {
                    emit(events, Event::Notice(e))
                }
                return;
            }
            *tokens = Some(t);
            state.auth = AuthState::Ready { user_id: uid };
            install_session(p, q, state, events, player, player_events, false);
            if let Some(id) = id {
                emit(
                    events,
                    Event::Completed {
                        id,
                        result: Ok(Response::Accepted),
                    },
                )
            }
        }
    }
}

/// Performs startup login and hydrates the restored current item before exposing state.
async fn bootstrap_ready(
    api: api::Api,
    client_id: String,
    mut t: auth::Tokens,
    current: Option<SpotifyId>,
) -> (auth::Tokens, BootstrapResult) {
    // Refresh here so a rotated refresh token survives a failed identity check.
    if auth::expiring(&t) {
        match auth::refresh(&client_id, &t).await {
            Ok(refreshed) => t = refreshed,
            Err(e) => return (t, Err(refresh_error(e))),
        }
    }
    let result = bootstrap_check(api, client_id, t.clone(), current).await;
    (t, result)
}

async fn bootstrap_check(
    api: api::Api,
    client_id: String,
    t: auth::Tokens,
    current: Option<SpotifyId>,
) -> BootstrapResult {
    let (t, uid, player) = login_ready(api.clone(), client_id, t).await?;
    let tracks = match current {
        Some(id) => api
            .hydrate_tracks(&t.access_token, &[id])
            .await
            .unwrap_or_default(),
        None => Vec::new(),
    };
    Ok((t, uid, player, tracks))
}

/// Checks saved credentials in the background, as at startup. `None` without credentials
/// or a Client ID.
fn spawn_bootstrap(
    api: &api::Api,
    epoch: u64,
    tokens: &Option<auth::Tokens>,
    state: &AppState,
    q: &Queue,
    jobs: &mut JoinSet<Job>,
) -> Option<tokio::task::AbortHandle> {
    let (Some(t), Some(cid)) = (tokens.clone(), state.settings.client_id.clone()) else {
        return None;
    };
    let api = api.clone();
    let current = q.snapshot.current.as_ref().map(|e| e.track_id.clone());
    Some(jobs.spawn(async move {
        let (t, result) = bootstrap_ready(api, cid, t, current).await;
        Job::Bootstrap(epoch, t, result)
    }))
}

/// Refreshes an expiring access token in the background, when nothing blocks it.
fn spawn_refresh(
    api: &api::Api,
    epoch: u64,
    tokens: &Option<auth::Tokens>,
    state: &AppState,
    jobs: &mut JoinSet<Job>,
) -> Option<tokio::task::AbortHandle> {
    if jobs.len() >= 4
        || api.identity_wait().is_some()
        || !matches!(state.auth, AuthState::Ready { .. })
    {
        return None;
    }
    let t = tokens.clone().filter(auth::expiring)?;
    let cid = state.settings.client_id.clone()?;
    let api = api.clone();
    Some(jobs.spawn(async move { Job::Refresh(epoch, refresh_ready(api, cid, t).await) }))
}

/// Reconnects a dropped playback session, so Spotify's playlists, Discover and this
/// device in Spotify Connect keep working without a play request first.
fn spawn_reconnect(
    epoch: u64,
    state: &AppState,
    q: &Queue,
    player: &Option<playback::Playback>,
    jobs: &mut JoinSet<Job>,
) -> Option<tokio::task::AbortHandle> {
    let AuthState::Ready { user_id } = &state.auth else {
        return None;
    };
    if player.is_some()
        || jobs.len() >= 4
        || !matches!(state.connect.playback_auth, PlaybackAuth::Ready)
    {
        return None;
    }
    let cid = state.settings.client_id.clone()?;
    let (user_id, volume) = (user_id.clone(), q.snapshot.volume);
    Some(jobs.spawn(async move {
        Job::Reconnect(
            epoch,
            playback_auth::connect(cid, user_id, volume, false).await,
        )
    }))
}

/// Answers `Action::RetryLogin`: checks saved credentials again now, rereading them first
/// when the credential store could not be read.
fn retry_login(
    api: &api::Api,
    epoch: u64,
    tokens: &mut Option<auth::Tokens>,
    state: &mut AppState,
    q: &Queue,
    jobs: &mut JoinSet<Job>,
    background_auth: &mut Option<tokio::task::AbortHandle>,
) -> Result<Response, AppError> {
    match &state.auth {
        AuthState::Retrying { .. } => {}
        AuthState::Blocked { .. } => match auth::Vault::load() {
            Ok(loaded) => *tokens = loaded,
            Err(reason) => {
                state.auth = AuthState::Blocked {
                    reason: reason.clone(),
                };
                return Err(safe(ErrorKind::CredentialStore, &reason));
            }
        },
        _ => return Ok(Response::Accepted),
    }
    if let Some(h) = background_auth.take() {
        h.abort();
    }
    *background_auth = spawn_bootstrap(api, epoch, tokens, state, q, jobs);
    state.auth = if background_auth.is_some() {
        AuthState::Restoring
    } else if state.settings.client_id.is_some() {
        AuthState::SignedOut
    } else {
        AuthState::NeedsClientId
    };
    Ok(Response::Accepted)
}

/// Whether a failed sign-in check means the saved authorization is no longer usable.
fn needs_new_sign_in(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::Authentication | ErrorKind::Permission | ErrorKind::CredentialStore
    )
}

/// What the account screen says while a saved sign-in waits to be checked again.
fn retry_reason(e: &AppError) -> String {
    match e.retry_after_seconds {
        Some(seconds) if e.kind == ErrorKind::RateLimited => {
            format!("{}; Spotify asked to wait {seconds}s", e.message)
        }
        _ => e.message.clone(),
    }
}

/// A rejected refresh needs a new sign-in; anything else may pass on a later attempt.
fn refresh_error(e: auth::RefreshError) -> AppError {
    let kind = if e.rejected {
        ErrorKind::Authentication
    } else {
        ErrorKind::Network
    };
    safe(kind, &e.message)
}

/// Refreshes credentials, verifies identity, and independently attempts audio connection.
pub(super) async fn login_ready(
    api: api::Api,
    client_id: String,
    mut t: auth::Tokens,
) -> Result<(auth::Tokens, String, playback_auth::Setup), AppError> {
    if auth::expiring(&t) {
        t = auth::refresh(&client_id, &t).await.map_err(refresh_error)?;
    }
    let identity = api.identity(&t.access_token).await?;
    let p = playback_auth::connect(client_id, identity.clone(), 1.0, false).await;
    Ok((t, identity, p))
}

/// Refreshes and verifies credentials without replacing a live decoder/output session.
/// Spotify may rotate the refresh token, so new tokens are returned even when the
/// identity check fails; dropping them would leave only the replaced refresh token.
async fn refresh_ready(
    api: api::Api,
    client_id: String,
    mut t: auth::Tokens,
) -> Result<(auth::Tokens, Result<String, AppError>), AppError> {
    if auth::expiring(&t) {
        t = auth::refresh(&client_id, &t).await.map_err(refresh_error)?;
    }
    let identity = api.identity(&t.access_token).await;
    Ok((t, identity))
}

/// Starts the selected occurrence or launches a cancellable session connection.
#[allow(clippy::too_many_arguments)]
pub(super) fn start_current(
    id: RequestId,
    auth_epoch: u64,
    q: &Queue,
    state: &mut AppState,
    tokens: &Option<auth::Tokens>,
    player: &mut Option<playback::Playback>,
    jobs: &mut JoinSet<Job>,
    handles: &mut HashMap<RequestId, tokio::task::AbortHandle>,
) -> Option<Result<Response, AppError>> {
    if player.is_some() {
        load_current(q, state, player, true);
        return Some(Ok(Response::Accepted));
    }
    let (Some(_), Some(cid)) = (tokens.as_ref(), state.settings.client_id.clone()) else {
        return Some(Err(safe(ErrorKind::Authentication, "sign in first")));
    };
    if !matches!(state.connect.playback_auth, PlaybackAuth::Ready) {
        return Some(Err(safe(
            ErrorKind::Authentication,
            "Enable playback & Spotify Connect in Settings → Account first",
        )));
    }
    state.player.status = PlaybackStatus::Loading;
    let user_id = match &state.auth {
        AuthState::Ready { user_id } => user_id.clone(),
        _ => return Some(Err(safe(ErrorKind::Authentication, "sign in first"))),
    };
    let volume = q.snapshot.volume;
    let device = state.connect.active_device_id.clone();
    let h = jobs.spawn(async move {
        Job::Connect(
            id,
            auth_epoch,
            device,
            playback_auth::connect(cid, user_id, volume, false).await,
        )
    });
    handles.insert(id, h);
    None
}
/// Loads the queue current occurrence and prefetches its successor.
pub(super) fn load_current(
    q: &Queue,
    state: &mut AppState,
    player: &mut Option<playback::Playback>,
    play: bool,
) {
    if let Some(connect) = player.as_ref().and_then(|p| p.connect.as_ref()) {
        let tracks = q
            .snapshot
            .current
            .iter()
            .chain(q.snapshot.explicit_queue.iter())
            .chain(q.snapshot.remaining.iter())
            .map(|e| e.track_id.clone())
            .collect::<Vec<_>>();
        if !tracks.is_empty() {
            let results = [
                connect.load(tracks, 0, q.snapshot.position_ms, play),
                connect.control(&Action::SetShuffle(q.snapshot.shuffle)),
                connect.control(&Action::SetRepeat(q.snapshot.repeat)),
            ];
            for error in results.into_iter().filter_map(Result::err) {
                log::warn!("Connect queue load failed: {error}");
            }
        }
        return;
    }
    if let Some(entry) = q.snapshot.current.as_ref() {
        if play {
            state.connect.active_device_id = state.connect.this_device_id.clone();
            for device in &mut state.connect.devices {
                device.is_active = device.is_this_app;
            }
        }
        state.player.current_entry_id = Some(entry.entry_id);
        state.player.position_ms = q.snapshot.position_ms;
        state.player.status = PlaybackStatus::Loading;
        if let Some(p) = player
            && p.load(&entry.track_id, q.snapshot.position_ms, play)
                .inspect_err(|error| log::warn!("track load failed: {error}"))
                .is_ok()
            && let Some(next) = q
                .snapshot
                .explicit_queue
                .first()
                .or_else(|| q.snapshot.remaining.first())
            && let Err(error) = p.preload(&next.track_id)
        {
            log::warn!("track preload failed: {error}");
        }
    } else {
        state.player.current_entry_id = None;
        state.player.current = None;
        state.player.status = PlaybackStatus::Stopped;
        if let Some(p) = player {
            p.stop();
        }
    }
    state.player.observed_at = std::time::Instant::now();
}
/// Reduces a librespot event and advances natural playback when required.
fn handle_player_event(
    event: librespot_playback::player::PlayerEvent,
    q: &mut Queue,
    state: &mut AppState,
    player: Option<&playback::Playback>,
    metadata: &HashMap<SpotifyId, Track>,
    events: &tokio::sync::mpsc::Sender<Event>,
) -> bool {
    // Drain timestamp metadata and update the generation gate even while remote.
    let Some((update, observed_at)) = player.and_then(|p| p.update(event)) else {
        return false;
    };
    let spirc = player.is_some_and(|p| p.connect.is_some());
    if state.connect.is_remote() {
        // Spirc decodes only as the active device, so a transfer here can start playing
        // before the account snapshot reports it. Without this the UI would stay on the
        // old device and send its controls there while this computer plays.
        let local_start = matches!(
            update,
            playback::Update::Loading(..)
                | playback::Update::Playing(_)
                | playback::Update::Track(_)
        );
        if !(spirc && local_start) {
            return false;
        }
        state.connect.activate_this_device();
    }
    // Spirc chooses tracks and options itself, and account snapshots lag behind it,
    // so its decoder is the source for what this device plays.
    match update {
        playback::Update::Track(track) if spirc => {
            state.player.current = Some(metadata.get(&track.id).cloned().unwrap_or(*track));
            return observe_spirc(state, q);
        }
        playback::Update::Shuffle(shuffle) if spirc => {
            state.player.shuffle = shuffle;
            return false;
        }
        playback::Update::Repeat(repeat) if spirc => {
            state.player.repeat = repeat;
            return false;
        }
        playback::Update::Volume(volume) if spirc => {
            state.player.volume = volume;
            q.snapshot.volume = volume;
            return false;
        }
        _ => {}
    }
    // Events queued before a local command must not undo its immediate anchor.
    if observed_at < state.player.observed_at {
        return false;
    }
    // A skip can wait on the network before the decoder reads metadata; show the track it
    // loads now when it is already known, rather than the previous one.
    if let playback::Update::Loading(_, id) = &update
        && spirc
        && state
            .player
            .current
            .as_ref()
            .is_none_or(|track| &track.id != id)
        && let Some(track) = metadata
            .get(id)
            .or_else(|| state.connect.queue_preview.iter().find(|t| &t.id == id))
    {
        state.player.current = Some(track.clone());
    }
    if playback::apply_anchor(&mut state.player, &update, observed_at) {
        q.snapshot.position_ms = state.player.position_ms;
        return false;
    }
    // Spirc owns queue advancement; only the fallback queue handles terminal events.
    if spirc {
        // When Spirc has nothing to play next it sends no further event, so the song
        // would stay "playing" at its end forever. A following track's Loading/Playing
        // replaces this.
        if matches!(update, playback::Update::End) {
            playback::advance_anchor(&mut state.player, observed_at);
            playback::show_finished(&mut state.player);
        }
        return false;
    }
    let mut queue_dirty = false;
    match update {
        // The last song stays on screen, paused at its end; Resume plays it again.
        playback::Update::End if !q.has_next() => {
            playback::advance_anchor(&mut state.player, observed_at);
            playback::show_finished(&mut state.player);
            q.snapshot.position_ms = state.player.position_ms;
            queue_dirty = true;
        }
        playback::Update::End => {
            queue_dirty = true;
            q.next(true);
            sync_queue(state, q);
            state.player.current = q
                .snapshot
                .current
                .as_ref()
                .and_then(|e| metadata.get(&e.track_id))
                .cloned();
            if let Some(p) = player {
                if let Some(e) = q.snapshot.current.as_ref() {
                    state.player.position_ms = 0;
                    state.player.status = PlaybackStatus::Loading;
                    state.player.observed_at = observed_at;
                    if let Err(error) = p.load(&e.track_id, 0, true) {
                        log::warn!("next track load failed: {error}");
                    }
                } else {
                    state.player.status = PlaybackStatus::Stopped;
                }
            }
        }
        playback::Update::Unavailable => {
            queue_dirty = true;
            emit(
                events,
                Event::Notice(safe(
                    ErrorKind::Unavailable,
                    "Spotify reported this track unavailable",
                )),
            );
            q.next(true);
            sync_queue(state, q);
            state.player.current = q
                .snapshot
                .current
                .as_ref()
                .and_then(|e| metadata.get(&e.track_id))
                .cloned();
            if let (Some(p), Some(e)) = (player, q.snapshot.current.as_ref()) {
                state.player.position_ms = 0;
                state.player.status = PlaybackStatus::Loading;
                state.player.observed_at = observed_at;
                if let Err(error) = p.load(&e.track_id, 0, true) {
                    log::warn!("track load after unavailable track failed: {error}");
                }
            } else {
                state.player.status = PlaybackStatus::Stopped;
            }
        }
        _ => {}
    }
    queue_dirty
}

/// Moves the local queue to what Spirc plays and shows its occurrence, so MPRIS gets a new
/// track ID and an open queue panel reloads. Returns whether the queue changed.
fn observe_spirc(state: &mut AppState, q: &mut Queue) -> bool {
    let changed: bool = q
        .observe_connect(&state.player, &state.connect.queue_preview)
        .unwrap_or(false);
    if changed {
        sync_queue(state, q);
    }
    changed
}
/// Copies queue membership/options without changing the playback position anchor.
pub(super) fn sync_queue(s: &mut AppState, q: &Queue) {
    s.player.current_entry_id = q.snapshot.current.as_ref().map(|x| x.entry_id);
    s.player.shuffle = q.snapshot.shuffle;
    s.player.repeat = q.snapshot.repeat;
    s.player.queue_revision = s.player.queue_revision.wrapping_add(1);
}
/// Persists queue state and emits an actionable notice on failure.
fn checkpoint(store: &storage::Storage, q: &Queue, events: &tokio::sync::mpsc::Sender<Event>) {
    if let Err(e) = store.save_session(&q.snapshot) {
        emit(
            events,
            Event::Notice(safe(
                ErrorKind::Internal,
                &format!("could not save playback session: {e}"),
            )),
        )
    }
}
/// Sends without blocking audio handling. Command intake is gated when the event queue is full,
/// bounding the number of short-lived completion sender tasks.
pub(super) fn emit(tx: &tokio::sync::mpsc::Sender<Event>, event: Event) {
    match &event {
        Event::Notice(e) => log::warn!("notice: {:?}: {}", e.kind, e.message),
        Event::Completed { id, result: Err(e) } => {
            log::warn!("request {id:?} failed: {:?}: {}", e.kind, e.message)
        }
        _ => {}
    }
    if let Err(tokio::sync::mpsc::error::TrySendError::Full(event)) = tx.try_send(event) {
        let tx = tx.clone();
        tokio::spawn(async move {
            let _ = tx.send(event).await;
        });
    }
}

/// Delivers completion and QuitReady in strict order after audio/jobs have stopped.
async fn emit_shutdown(tx: &tokio::sync::mpsc::Sender<Event>, id: RequestId) {
    let _ = tx
        .send(Event::Completed {
            id,
            result: Ok(Response::Accepted),
        })
        .await;
    let _ = tx.send(Event::QuitReady).await;
}

/// Returns whether an accepted command changes the durable playback checkpoint.
fn action_changes_session(action: &Action) -> bool {
    matches!(
        action,
        Action::Logout
            | Action::Next
            | Action::Previous
            | Action::Seek { .. }
            | Action::SetVolume(_)
            | Action::SetShuffle(_)
            | Action::SetRepeat(_)
            | Action::PlayNext(_)
            | Action::AddToQueue(_)
            | Action::RemoveQueued { .. }
            | Action::ClearQueue
    )
}

/// Adds hydrated tracks while keeping actor memory independent of library/source size.
fn insert_metadata(
    map: &mut HashMap<SpotifyId, Track>,
    tracks: Vec<Track>,
    protected: Option<&SpotifyId>,
) {
    const MAX_METADATA: usize = 512;
    for track in tracks {
        map.insert(track.id.clone(), track);
    }
    let mut remaining =
        MAX_METADATA - usize::from(protected.is_some_and(|id| map.contains_key(id)));
    map.retain(|id, _| {
        if protected == Some(id) {
            true
        } else if remaining > 0 {
            remaining -= 1;
            true
        } else {
            false
        }
    });
}

/// Downloads allowlisted artwork while bounding redirects and streamed bytes.
pub(super) async fn artwork(raw: &str) -> Result<Vec<u8>, AppError> {
    const MAX: usize = 2 * 1024 * 1024;
    let client = super::http_client()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(20))
        .build()
        .map_err(|_| safe(ErrorKind::Internal, "HTTP client unavailable"))?;
    let mut url =
        url::Url::parse(raw).map_err(|_| safe(ErrorKind::InvalidInput, "invalid artwork URL"))?;
    for redirects in 0..=3 {
        validate_artwork_url(&url)?;
        let mut r = client
            .get(url.clone())
            .send()
            .await
            .map_err(|_| safe(ErrorKind::Network, "artwork download failed"))?;
        if r.status().is_redirection() {
            if redirects == 3 {
                return Err(safe(ErrorKind::Network, "too many artwork redirects"));
            }
            let loc = r
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| safe(ErrorKind::Network, "invalid artwork redirect"))?;
            url = url
                .join(loc)
                .map_err(|_| safe(ErrorKind::Network, "invalid artwork redirect"))?;
            continue;
        }
        if !r.status().is_success() {
            return Err(safe(ErrorKind::Network, "artwork download failed"));
        }
        if r.content_length().is_some_and(|n| n > MAX as u64) {
            return Err(safe(ErrorKind::Unavailable, "artwork exceeds 2 MiB"));
        }
        let mut out = Vec::new();
        while let Some(chunk) = r
            .chunk()
            .await
            .map_err(|_| safe(ErrorKind::Network, "artwork download failed"))?
        {
            if out.len().saturating_add(chunk.len()) > MAX {
                return Err(safe(ErrorKind::Unavailable, "artwork exceeds 2 MiB"));
            }
            out.extend_from_slice(&chunk)
        }
        return Ok(out);
    }
    unreachable!()
}
/// Enforces the HTTPS Spotify CDN redirect allowlist.
fn validate_artwork_url(u: &url::Url) -> Result<(), AppError> {
    let host = u.host_str().unwrap_or("");
    if u.scheme() != "https"
        || u.port().is_some()
        || !(host == "i.scdn.co"
            || host.ends_with(".scdn.co")
            || host == "image-cdn-ak.spotifycdn.com"
            || host == "image-cdn-fa.spotifycdn.com"
            || super::discover::MIX_ART_HOSTS.contains(&host))
    {
        Err(safe(ErrorKind::InvalidInput, "artwork host is not allowed"))
    } else {
        Ok(())
    }
}
/// Whether another device took over playback since a local request captured `device`.
/// A reconnect can change this device's own ID meanwhile, which is no reason to fail.
fn taken_over(device: &Option<String>, state: &AppState) -> bool {
    *device != state.connect.active_device_id && state.connect.is_remote()
}

/// Drops a dead local player so the next playback request opens a fresh session. This
/// device's song and position are kept, paused, so play continues where the audio
/// stopped. Returns whether this device was playing.
fn release_playback(
    q: &mut Queue,
    player: &mut Option<playback::Playback>,
    player_events: &mut Option<librespot_playback::player::PlayerEventChannel>,
    state: &mut AppState,
) -> bool {
    *player_events = None;
    if let Some(p) = player.take() {
        p.stop();
    }
    state.connect.ensure_local_device(
        super::transfer::LOCAL_DEVICE_ID,
        super::connect::device_name(),
        state.player.volume,
    );
    if state.connect.is_remote() {
        return false;
    }
    let was_playing = state.player.status == PlaybackStatus::Playing;
    playback::advance_anchor(&mut state.player, std::time::Instant::now());
    q.snapshot.position_ms = state.player.position_ms;
    if state.player.status != PlaybackStatus::Stopped {
        state.player.status = PlaybackStatus::Paused;
    }
    was_playing
}

/// Constructs a display-safe application error without secret context.
pub(super) fn safe(kind: ErrorKind, message: &str) -> AppError {
    AppError {
        kind,
        message: message.into(),
        retry_after_seconds: None,
    }
}

/// Saves credentials on the actor after epoch validation, so logout cannot be undone
/// by an old authorization job finishing late.
/// Installs a playback session, replacing any older one. `play` resumes the current
/// song; otherwise only the local decoder loads it, paused.
fn install_session(
    setup: playback_auth::Setup,
    q: &Queue,
    state: &mut AppState,
    events: &tokio::sync::mpsc::Sender<Event>,
    player: &mut Option<playback::Playback>,
    player_events: &mut Option<librespot_playback::player::PlayerEventChannel>,
    play: bool,
) {
    let Ok(mut p) = install_playback(setup, state, events) else {
        return;
    };
    p.set_volume(q.snapshot.volume);
    install_connect_state(&p, state, events);
    *player_events = p.take_events();
    if let Some(old) = player.take() {
        old.stop();
    }
    *player = Some(p);
    if q.snapshot.current.is_some() && (play || player.as_ref().is_none_or(|p| p.connect.is_none()))
    {
        load_current(q, state, player, play);
    }
}

fn install_playback(
    setup: playback_auth::Setup,
    state: &mut AppState,
    events: &tokio::sync::mpsc::Sender<Event>,
) -> Result<playback::Playback, String> {
    if let Some(record) = setup.record
        && let Err(error) = auth::Vault::store_entry(auth::PLAYBACK_ENTRY, &record)
    {
        state.connect.playback_auth = PlaybackAuth::Failed(error.clone());
        emit(
            events,
            Event::Notice(safe(ErrorKind::CredentialStore, &error)),
        );
        return Err(error);
    }
    match setup.playback {
        Ok(player) => {
            state.connect.playback_auth = PlaybackAuth::Ready;
            Ok(player)
        }
        Err(auth) => {
            let message = match &auth {
                PlaybackAuth::Failed(error) => error.clone(),
                _ => "Enable playback & Spotify Connect in Settings → Account. Remote controls remain available.".into(),
            };
            state.connect.playback_auth = auth;
            state.connect.ensure_local_device(
                super::transfer::LOCAL_DEVICE_ID,
                super::connect::device_name(),
                state.player.volume,
            );
            Err(message)
        }
    }
}

fn install_connect_state(
    player: &playback::Playback,
    state: &mut AppState,
    events: &tokio::sync::mpsc::Sender<Event>,
) {
    let id = player
        .connect
        .as_ref()
        .map_or(super::transfer::LOCAL_DEVICE_ID, |c| c.device_id.as_str());
    state
        .connect
        .ensure_local_device(id, super::connect::device_name(), state.player.volume);
    if let Some(error) = &player.connect_error {
        log::warn!("{error}");
        emit(
            events,
            Event::Notice(safe(
                ErrorKind::Unavailable,
                "Spotify Connect unavailable. This computer can still play locally; device updates use polling. Enable RUST_LOG for details.",
            )),
        );
    }
}

/// Hydrates the playing track and the head of the queue preview when they are not cached.
fn request_observed_metadata(
    state: &AppState,
    metadata: &HashMap<SpotifyId, Track>,
    tokens: &Option<auth::Tokens>,
    api: &api::Api,
    auth_epoch: u64,
    jobs: &mut JoinSet<Job>,
) {
    let Some(token) = tokens.as_ref().filter(|_| jobs.len() < 4) else {
        return;
    };
    let ids = observation_ids(state, metadata);
    if !ids.is_empty() {
        let api = api.clone();
        let token = token.access_token.clone();
        jobs.spawn(async move {
            Job::ObservedMetadata(auth_epoch, api.hydrate_tracks(&token, &ids).await)
        });
    }
}

fn observation_ids(state: &AppState, metadata: &HashMap<SpotifyId, Track>) -> Vec<SpotifyId> {
    // Each track is its own request, so only the head of the queue preview is hydrated.
    const PREVIEW_HYDRATION: usize = 10;
    let mut ids = Vec::new();
    for track in state
        .player
        .current
        .iter()
        .chain(state.connect.queue_preview.iter().take(PREVIEW_HYDRATION))
    {
        if !metadata.contains_key(&track.id) && !ids.contains(&track.id) {
            ids.push(track.id.clone());
        }
    }
    ids
}

fn hydrate_observation(state: &mut AppState, metadata: &HashMap<SpotifyId, Track>) {
    if let Some(track) = state.player.current.as_mut()
        && let Some(full) = metadata.get(&track.id)
    {
        *track = full.clone();
    }
    for track in &mut state.connect.queue_preview {
        if let Some(full) = metadata.get(&track.id) {
            *track = full.clone();
        }
    }
}

#[cfg(test)]
mod regression_tests {
    use super::*;

    #[test]
    fn missing_playback_consent_keeps_web_sign_in_and_synthetic_device() {
        let mut state = super::super::initial_state();
        state.auth = AuthState::Ready {
            user_id: "user".into(),
        };
        let (events, _rx) = tokio::sync::mpsc::channel(4);
        let setup = playback_auth::Setup {
            playback: Err(PlaybackAuth::NeedsAuthorization),
            record: None,
        };
        assert!(install_playback(setup, &mut state, &events).is_err());
        assert!(matches!(state.auth, AuthState::Ready { .. }));
        assert_eq!(
            state.connect.playback_auth,
            PlaybackAuth::NeedsAuthorization
        );
        assert_eq!(state.connect.devices.len(), 1);
        assert!(state.connect.devices[0].is_this_app);
        assert_eq!(
            state.connect.this_device_id.as_deref(),
            Some(super::super::transfer::LOCAL_DEVICE_ID)
        );
    }

    /// Seen in the log: after Spotify closed the Connect session, the app showed "Playing on
    /// another device" and sent pause/next to its own dead device ID, which answered 404.
    #[test]
    fn dropped_session_stays_local_and_pauses_where_the_audio_stopped() {
        let mut state = super::super::initial_state();
        state.connect.playback_auth = PlaybackAuth::Ready;
        state
            .connect
            .ensure_local_device("spotify-id", "App".into(), 0.5);
        state.connect.activate_this_device();
        state.player.current = Some(Track {
            id: SpotifyId("song".into()),
            name: "Song".into(),
            artists: Vec::new(),
            album: None,
            duration_ms: 210_000,
            playable: true,
            source_index: None,
        });
        state.player.status = PlaybackStatus::Playing;
        state.player.position_ms = 190_000;
        state.player.observed_at = std::time::Instant::now() - std::time::Duration::from_secs(3);
        let mut q = Queue::empty(1);

        assert!(release_playback(&mut q, &mut None, &mut None, &mut state));
        assert!(!state.connect.is_remote());
        assert!(!super::super::remote::routes_remote(&state, &Action::Pause));
        assert_eq!(state.player.status, PlaybackStatus::Paused);
        assert!((193_000..195_000).contains(&state.player.position_ms));
        assert_eq!(q.snapshot.position_ms, state.player.position_ms);

        // The background reconnect registers the real ID again, still as the active device.
        state
            .connect
            .ensure_local_device("spotify-id", "App".into(), 0.5);
        assert_eq!(
            state.connect.active_device_id.as_deref(),
            Some("spotify-id")
        );
        assert!(!state.connect.is_remote());
        assert!(!taken_over(
            &Some(super::super::transfer::LOCAL_DEVICE_ID.into()),
            &state
        ));
    }

    #[test]
    fn dropped_session_leaves_another_devices_playback_alone() {
        let mut state = super::super::initial_state();
        state
            .connect
            .ensure_local_device("spotify-id", "App".into(), 0.5);
        state.connect.active_device_id = Some("phone".into());
        state.player.status = PlaybackStatus::Playing;
        let mut q = Queue::empty(1);

        assert!(!release_playback(&mut q, &mut None, &mut None, &mut state));
        assert_eq!(state.connect.active_device_id.as_deref(), Some("phone"));
        assert_eq!(state.player.status, PlaybackStatus::Playing);
        assert!(taken_over(&Some("spotify-id".into()), &state));
    }

    #[test]
    fn large_metadata_batches_keep_current_track_with_bounded_working_set() {
        let protected = SpotifyId("current".into());
        let tracks = (0..5000)
            .map(|index| Track {
                id: if index == 0 {
                    protected.clone()
                } else {
                    SpotifyId(index.to_string())
                },
                name: "Track".into(),
                artists: vec![],
                album: None,
                duration_ms: 1000,
                playable: true,
                source_index: None,
            })
            .collect();
        let mut metadata = HashMap::new();
        insert_metadata(&mut metadata, tracks, Some(&protected));
        assert_eq!(metadata.len(), 512);
        assert!(metadata.contains_key(&protected));
    }

    #[test]
    fn artwork_allowlist_rejects_suffix_tricks_ports_and_http() {
        for raw in [
            "https://i.scdn.co.evil.test/a",
            "https://i.scdn.co:444/a",
            "http://i.scdn.co/a",
            "https://image-cdn-ak.spotifycdn.com.evil.test/a",
            "https://image-cdn-fa.spotifycdn.com:444/a",
        ] {
            assert!(validate_artwork_url(&url::Url::parse(raw).unwrap()).is_err());
        }
        assert!(
            validate_artwork_url(
                &url::Url::parse("https://image-cdn-ak.spotifycdn.com/a").unwrap()
            )
            .is_ok()
        );
        assert!(
            validate_artwork_url(
                &url::Url::parse("https://image-cdn-fa.spotifycdn.com/a").unwrap()
            )
            .is_ok()
        );
        assert!(validate_artwork_url(&url::Url::parse("https://i.scdn.co/a").unwrap()).is_ok());
        assert!(
            validate_artwork_url(&url::Url::parse("https://pickasso.spotifycdn.com/a").unwrap())
                .is_ok()
        );
    }
    #[tokio::test]
    async fn saturated_event_queue_still_delivers_quit_terminal_events_in_order() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        tx.send(Event::Notice(safe(ErrorKind::Internal, "filler")))
            .await
            .unwrap();
        let task = tokio::spawn(async move { emit_shutdown(&tx, RequestId(41)).await });
        assert!(matches!(rx.recv().await, Some(Event::Notice(_))));
        assert!(matches!(
            rx.recv().await,
            Some(Event::Completed {
                id: RequestId(41),
                result: Ok(Response::Accepted)
            })
        ));
        assert!(matches!(rx.recv().await, Some(Event::QuitReady)));
        task.await.unwrap();
    }

    #[tokio::test]
    async fn temporary_sign_in_failures_keep_credentials_and_retry() {
        assert!(!needs_new_sign_in(ErrorKind::Network));
        assert!(!needs_new_sign_in(ErrorKind::RateLimited));
        assert!(needs_new_sign_in(ErrorKind::Authentication));

        let api = api::Api::new().unwrap();
        let mut state = super::super::initial_state();
        state.settings.client_id = Some("client".into());
        state.auth = AuthState::Retrying {
            reason: "offline".into(),
        };
        let mut tokens = Some(auth::Tokens {
            access_token: "a".into(),
            refresh_token: Some("r".into()),
            expires_at: u64::MAX,
        });
        let (q, mut jobs, mut background) = (Queue::empty(1), JoinSet::new(), None);
        let result = retry_login(
            &api,
            0,
            &mut tokens,
            &mut state,
            &q,
            &mut jobs,
            &mut background,
        );
        assert!(result.is_ok());
        assert!(matches!(state.auth, AuthState::Restoring));
        assert!(background.is_some() && tokens.is_some());
        jobs.abort_all();

        // Nothing to retry once signed in.
        state.auth = AuthState::Ready {
            user_id: "me".into(),
        };
        background = None;
        let result = retry_login(
            &api,
            0,
            &mut tokens,
            &mut state,
            &q,
            &mut jobs,
            &mut background,
        );
        assert!(result.is_ok() && background.is_none());
    }

    #[test]
    fn requested_decoder_policy_is_real_and_bounded() {
        let c = playback::player_config();
        assert!(c.gapless && c.normalisation);
        assert_eq!(
            c.position_update_interval,
            Some(std::time::Duration::from_secs(1))
        );
    }
}

#[cfg(test)]
mod position_tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn queue_options_and_membership_preserve_the_position_anchor() {
        let mut state = super::super::initial_state();
        let mut queue = Queue::empty(1);
        let observed_at = Instant::now();
        let later = observed_at + Duration::from_millis(875);
        state.player.status = PlaybackStatus::Playing;
        state.player.position_ms = 12_000;
        state.player.observed_at = observed_at;
        queue.set_shuffle(true);
        sync_queue(&mut state, &queue);
        assert!(state.player.shuffle);
        assert_eq!(state.player.position_ms, 12_000);
        assert_eq!(state.player.observed_at, observed_at);
        assert_eq!(playback::position_at(&state.player, later), 12_875);
    }
}
