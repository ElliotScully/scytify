//! The headless listening server: an always-on member of the Tailscale listening sync that
//! also records listening on devices that don't run Scytify, such as a phone.
//!
//! Scytify apps record their own playback. The server watches Spotify's player for the
//! rest: it asks what is playing every few seconds and times it with the same recorder the
//! app uses, skipping Scytify devices. Spotify's recently-played list then fills in what
//! the server could not watch, such as songs played offline or while it was down.
use super::{api::Api, auth, connect, playback, stats, storage, storage::Storage, sync};
use crate::{
    contracts::{AppError, ErrorKind},
    domain::*,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const PENDING_LOGIN: &str = "pending-login";
/// How often to ask Spotify what is playing, while something plays and otherwise.
const POLL_PLAYING: Duration = Duration::from_secs(5);
const POLL_IDLE: Duration = Duration::from_secs(15);
/// Wait after a failed poll that Spotify didn't give a time for.
const POLL_RETRY: Duration = Duration::from_secs(30);
const POLL_TIMEOUT: Duration = Duration::from_secs(4);
const BACKFILL_EVERY: Duration = Duration::from_secs(15 * 60);
/// Plays newer than this are left for the apps' own records to arrive through sync first.
const BACKFILL_SETTLE_SECONDS: i64 = 30 * 60;
/// How far a recorded listen may be from a recently-played entry and still be the same play.
const BACKFILL_SLACK_SECONDS: i64 = 10 * 60;
/// When the newest recently-played song already handled was played.
const BACKFILL_CURSOR: &str = "server_backfill_after";

/// The server's data directory: `$XDG_DATA_HOME/scytify-server` or its usual default.
pub fn default_dir() -> Option<PathBuf> {
    std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|home| Path::new(&home).join(".local/share")))
        .map(|data| data.join("scytify-server"))
}

/// Opens the server's storage, keeping credentials in files beside it.
fn open(dir: &Path) -> Result<Storage, String> {
    auth::use_file_vault(&dir.join("credentials"))?;
    Storage::open_at(dir)
}

fn client_id(store: &Storage) -> Result<String, String> {
    store
        .settings()?
        .client_id
        .ok_or_else(|| "sign in first: scytify-server login --client-id <id>".into())
}

/// Starts signing in with the developer app `client_id`; returns the page to open.
pub fn login_begin(dir: &Path, client_id: &str) -> Result<String, String> {
    let store = open(dir)?;
    let pending = auth::begin_login(client_id)?;
    let mut settings = store.settings()?;
    settings.client_id = Some(client_id.to_owned());
    store.save_settings(&settings)?;
    auth::Vault::store_entry(PENDING_LOGIN, &pending)?;
    Ok(pending.url)
}

/// Finishes signing in with the address the browser was sent back to; returns the user.
pub async fn login_finish(dir: &Path, callback: &str) -> Result<String, String> {
    let store = open(dir)?;
    let client_id = client_id(&store)?;
    let pending: auth::PendingLogin = auth::Vault::load_entry(PENDING_LOGIN)?
        .ok_or("start with: scytify-server login --client-id <id>")?;
    let callback =
        url::Url::parse(callback.trim()).map_err(|_| "that isn't the callback address")?;
    let code = auth::callback_code(&pending, &callback)?;
    let tokens = auth::finish_login(&client_id, &pending, &code).await?;
    let user = Api::new()
        .map_err(|e| e.message)?
        .identity(&tokens.access_token)
        .await
        .map_err(|e| e.message)?;
    auth::Vault::store(&tokens)?;
    auth::Vault::delete_entry(PENDING_LOGIN)?;
    Ok(user)
}

/// Joins the listening sync group of the device whose link code is `code`.
pub async fn join(dir: &Path, code: &str) -> Result<(), String> {
    sync::join(open(dir)?, code).await
}

/// A readable summary of sign-in, sync and recorded listening.
pub fn status(dir: &Path) -> Result<String, String> {
    let store = open(dir)?;
    let signed_in = auth::Vault::load()?.is_some();
    let mut out = format!(
        "Spotify: {}\n",
        if signed_in {
            "signed in"
        } else {
            "not signed in"
        }
    );
    out += &match sync::link_code(&store)? {
        Some(code) => format!("Sync: on; link code {code}\n"),
        None if store.sync_enabled()? => "Sync: on, but Tailscale isn't connected\n".into(),
        None => "Sync: off; join with: scytify-server join <link code>\n".into(),
    };
    for peer in store.sync_peers()? {
        let synced = peer
            .last_synced
            .map_or("never".into(), |at| format!("{}s ago", storage::now() - at));
        let error = peer.error.map(|e| format!(" ({e})")).unwrap_or_default();
        out += &format!(
            "  {} at {}: last synced {synced}{error}\n",
            peer.device_id, peer.address
        );
    }
    let totals = store.listen_totals(i64::MIN)?;
    let ms: u64 = totals.iter().map(|(_, ms, _)| ms).sum();
    let plays: u64 = totals.iter().map(|(_, _, plays)| plays).sum();
    out += &format!(
        "Listening: {:.1} hours, {plays} plays, {} songs, across all devices\n",
        ms as f64 / 3_600_000.0,
        totals.len()
    );
    Ok(out)
}

/// Runs the server until it is asked to stop.
pub async fn run(dir: &Path) -> Result<(), String> {
    let store = open(dir)?;
    // Keep the sender: dropping it stops sync.
    let (_sync, _) = sync::start(store.reopen()?);
    let mut watcher = Watcher::new(store)?;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|e| e.to_string())?;
    log::info!("scytify-server watching Spotify; data in {}", dir.display());
    loop {
        tokio::select! {
            _ = tick.tick() => watcher.tick().await,
            _ = terminate.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    watcher.recorder.finish(&watcher.store, Instant::now());
    log::info!("scytify-server stopped");
    Ok(())
}

/// Follows Spotify's player and records what plays on devices without Scytify.
struct Watcher {
    store: Storage,
    api: Api,
    tokens: Option<auth::Tokens>,
    /// What plays on a watched device; nothing while a Scytify device plays.
    player: PlayerState,
    recorder: stats::Recorder,
    next_poll: Instant,
    next_refresh: Instant,
    next_backfill: Instant,
    /// The last problem logged, so a lasting one is logged once.
    problem: Option<String>,
}

impl Watcher {
    fn new(store: Storage) -> Result<Self, String> {
        let now = Instant::now();
        Ok(Self {
            store,
            api: Api::new().map_err(|e| e.message)?,
            tokens: auth::Vault::load()?,
            player: PlayerState {
                status: PlaybackStatus::Stopped,
                current: None,
                current_entry_id: None,
                position_ms: 0,
                observed_at: now,
                volume: 1.0,
                shuffle: false,
                repeat: RepeatMode::Off,
                queue_revision: 0,
                seek_revision: 0,
            },
            recorder: stats::Recorder::default(),
            next_poll: now,
            next_refresh: now,
            next_backfill: now,
            problem: None,
        })
    }

    async fn tick(&mut self) {
        let now = Instant::now();
        if now >= self.next_poll
            && let Some(token) = self.token().await
        {
            self.poll(&token).await;
        }
        let now = Instant::now();
        let position = playback::position_at(&self.player, now);
        self.recorder
            .observe(&self.player, position, now, &self.store);
        if now >= self.next_backfill
            && let Some(token) = self.token().await
        {
            self.next_backfill = now + BACKFILL_EVERY;
            if let Err(error) = self.backfill(&token).await {
                self.report(format!("could not read recently played songs: {error}"));
            }
        }
    }

    /// A current access token, refreshed when it is about to expire.
    async fn token(&mut self) -> Option<String> {
        if self.tokens.is_none() && Instant::now() >= self.next_refresh {
            // Picks up a sign-in made while the server runs.
            self.next_refresh = Instant::now() + Duration::from_secs(60);
            self.tokens = auth::Vault::load().unwrap_or_else(|error| {
                self.report(error);
                None
            });
            if self.tokens.is_none() {
                self.report("not signed in; run: scytify-server login --client-id <id>".into());
            }
        }
        let tokens = self.tokens.clone()?;
        if !auth::expiring(&tokens) {
            return Some(tokens.access_token.clone());
        }
        if Instant::now() < self.next_refresh {
            return None;
        }
        self.next_refresh = Instant::now() + Duration::from_secs(60);
        let client_id = match client_id(&self.store) {
            Ok(id) => id,
            Err(error) => {
                self.report(error);
                return None;
            }
        };
        match auth::refresh(&client_id, &tokens).await {
            Ok(fresh) => {
                if let Err(error) = auth::Vault::store(&fresh) {
                    self.report(error);
                }
                let token = fresh.access_token.clone();
                self.tokens = Some(fresh);
                Some(token)
            }
            Err(error) => {
                if error.rejected {
                    self.tokens = None;
                    if let Err(e) = auth::Vault::clear() {
                        self.report(e);
                    }
                }
                self.report(format!(
                    "could not refresh the Spotify sign-in: {}",
                    error.message
                ));
                None
            }
        }
    }

    async fn poll(&mut self, token: &str) {
        let result = tokio::time::timeout(POLL_TIMEOUT, self.api.observe(token, false))
            .await
            .unwrap_or_else(|_| {
                Err(AppError {
                    kind: ErrorKind::Network,
                    message: "Spotify took too long to answer".into(),
                    retry_after_seconds: None,
                })
            });
        let now = Instant::now();
        match result {
            Ok(observation) => {
                self.problem = None;
                let watched = observation
                    .active
                    .as_ref()
                    .is_none_or(|device| !connect::is_scytify_device(&device.name));
                self.player.current = observation.track.filter(|_| watched);
                self.player.status = observation.status;
                self.player.position_ms = observation.position_ms;
                self.player.observed_at = observation.observed_at;
                let playing =
                    self.player.current.is_some() && self.player.status == PlaybackStatus::Playing;
                self.next_poll = now + if playing { POLL_PLAYING } else { POLL_IDLE };
            }
            Err(error) => {
                // Unknown playback isn't counted; recently played fills it in later.
                self.player.status = PlaybackStatus::Paused;
                self.next_poll = now
                    + error
                        .retry_after_seconds
                        .map_or(POLL_RETRY, Duration::from_secs);
                if error.kind == ErrorKind::Authentication
                    && let Some(tokens) = self.tokens.as_mut()
                {
                    // Refresh on the next tick instead of waiting for the expiry time.
                    tokens.expires_at = 0;
                    self.next_refresh = now;
                }
                self.report(format!("could not read the player: {}", error.message));
            }
        }
    }

    /// Records recently played songs that no device recorded.
    async fn backfill(&mut self, token: &str) -> Result<(), String> {
        let plays = self.api.recent_plays(token).await.map_err(|e| e.message)?;
        let added = record_missed(&self.store, plays, storage::now())?;
        if added > 0 {
            log::info!("recorded {added} songs from recently played");
        }
        Ok(())
    }

    fn report(&mut self, problem: String) {
        if self.problem.as_ref() != Some(&problem) {
            log::warn!("{problem}");
            self.problem = Some(problem);
        }
    }
}

/// Saves each settled play in `plays` (oldest first) that no device recorded, as a full
/// listen ending when Spotify says it was played. Returns how many it saved.
fn record_missed(store: &Storage, plays: Vec<(Track, i64)>, now: i64) -> Result<usize, String> {
    let after = store
        .text(BACKFILL_CURSOR)?
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);
    let settled = now - BACKFILL_SETTLE_SECONDS;
    let fresh = plays
        .into_iter()
        .filter(|(_, at)| *at > after)
        .take_while(|(_, at)| *at <= settled);
    let mut added = 0;
    for (track, played_at) in fresh {
        let seconds = (track.duration_ms / 1000) as i64;
        // Spotify's time is near the end of the play; allow either end.
        let recorded = store.has_listen_between(
            &track.id,
            played_at - seconds - BACKFILL_SLACK_SECONDS,
            played_at + BACKFILL_SLACK_SECONDS,
        )?;
        if !recorded && track.duration_ms > 0 {
            store.save_listen(None, &track, played_at - seconds, track.duration_ms, true)?;
            added += 1;
        }
        store.set_text(BACKFILL_CURSOR, &played_at.to_string())?;
    }
    Ok(added)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track(letter: char) -> Track {
        serde_json::from_value(serde_json::json!({
            "id": letter.to_string().repeat(22), "name": "Song", "artists": [], "album": null,
            "duration_ms": 180_000, "playable": true, "source_index": null
        }))
        .unwrap()
    }

    /// Recently played fills in only songs no device recorded, once each, and leaves the
    /// newest plays until the apps' own records have had time to sync.
    #[test]
    fn backfill_adds_only_unrecorded_settled_plays() {
        let root = std::env::temp_dir().join(format!("scytify-server-{}", rand::random::<u64>()));
        let store = Storage::open_at(&root).unwrap();
        let now = 1_800_000_000;
        // A computer recorded song a itself, a little before Spotify's time for it.
        store
            .save_listen(None, &track('a'), now - 7_400, 175_000, true)
            .unwrap();
        let plays = vec![
            (track('a'), now - 7_200),
            (track('b'), now - 3_600),
            (track('c'), now - 60),
        ];
        assert_eq!(record_missed(&store, plays.clone(), now).unwrap(), 1);
        assert!(
            store
                .has_listen_between(&track('b').id, now - 3_780, now - 3_780)
                .unwrap()
        );
        assert!(!store.has_listen_between(&track('c').id, 0, now).unwrap());
        // Seen plays are not counted again; c is added once it has settled.
        assert_eq!(record_missed(&store, plays.clone(), now).unwrap(), 0);
        assert_eq!(record_missed(&store, plays, now + 3_600).unwrap(), 1);
        let _ = std::fs::remove_dir_all(root);
    }
}
