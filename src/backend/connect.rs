//! Internal Spotify Connect transport. Spirc and observation share the decoder's Session.
use super::remote::{self, Observation};
use crate::{
    contracts::{Action, PlaySource},
    domain::*,
};
use futures_util::StreamExt;
use librespot_connect::{
    ConnectConfig, LoadContextOptions, LoadRequest, LoadRequestOptions, Options, PlayingTrack,
    Spirc,
};
use librespot_core::{Session, authentication::Credentials, dealer::protocol::Message};
use librespot_playback::{mixer::Mixer, player::Player};
use librespot_protocol::connect::ClusterUpdate;
use std::{
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::watch, task::JoinHandle};

pub(super) struct Connect {
    pub spirc: Spirc,
    pub device_id: String,
    pub observations: watch::Receiver<Option<Observation>>,
    runner: JoinHandle<()>,
    observer: JoinHandle<()>,
    session: Session,
}

impl Connect {
    pub async fn new(
        session: Session,
        credentials: Credentials,
        player: Arc<Player>,
        mixer: Arc<dyn Mixer>,
        volume: u16,
    ) -> Result<Self, String> {
        let mut updates = session
            .dealer()
            .listen_for::<ClusterUpdate>("hm://connect-state/v1/cluster", Message::from_raw)
            .map_err(|e| format!("Connect subscription failed: {e}"))?;
        let config = ConnectConfig {
            name: device_name(),
            device_type: librespot_core::config::DeviceType::Computer,
            initial_volume: volume,
            ..ConnectConfig::default()
        };
        let (spirc, task) = Spirc::new(config, session.clone(), credentials, player, mixer)
            .await
            .map_err(|e| format!("Connect initialization failed: {e}"))?;
        let (sender, observations) = watch::channel(None);
        let device_id = session.device_id().to_owned();
        let observer = tokio::spawn(async move {
            while let Some(update) = updates.next().await {
                match update {
                    Ok(update) => {
                        if let Some(cluster) = update.cluster.as_ref() {
                            sender.send_replace(Some(parse_cluster(cluster)));
                        }
                    }
                    Err(error) => {
                        log::warn!("Connect cluster updates failed: {error}");
                        break;
                    }
                }
            }
            log::warn!("Connect cluster update stream ended");
        });
        Ok(Self {
            spirc,
            device_id,
            observations,
            runner: tokio::spawn(async move {
                task.await;
                log::warn!("Spirc task exited");
            }),
            observer,
            session,
        })
    }

    pub fn healthy(&self) -> bool {
        let healthy = !self.runner.is_finished()
            && !self.observer.is_finished()
            && !self.session.is_invalid();
        if !healthy {
            log::warn!(
                "Connect unhealthy: spirc_finished={} observer_finished={} session_invalid={}",
                self.runner.is_finished(),
                self.observer.is_finished(),
                self.session.is_invalid()
            );
        }
        healthy
    }

    /// Local transport is serialized through Spirc so its queue and published state agree.
    pub fn control(&self, action: &Action) -> Result<(), String> {
        let result = match action {
            Action::Resume => self.spirc.play(),
            Action::Pause => self.spirc.pause(),
            Action::Next => self.spirc.next(),
            Action::Previous => self.spirc.prev(),
            Action::Seek { position_ms } => self
                .spirc
                .set_position_ms((*position_ms).min(u32::MAX as u64) as u32),
            Action::SetVolume(volume) => {
                if !volume.is_finite() || !(0.0..=1.0).contains(volume) {
                    return Err("volume must be between zero and one".into());
                }
                self.spirc
                    .set_volume((volume * u16::MAX as f32).round() as u16)
            }
            Action::SetShuffle(value) => self.spirc.shuffle(*value),
            Action::SetRepeat(value) => {
                self.spirc
                    .repeat(*value == RepeatMode::Queue)
                    .map_err(|e| e.to_string())?;
                self.spirc.repeat_track(*value == RepeatMode::One)
            }
            _ => return Err("unsupported local Connect command".into()),
        };
        result.map_err(|e| format!("Connect command failed: {e}"))
    }

    /// Queues `tracks` after anything already queued, in one Spirc update.
    pub fn queue(&self, tracks: &[SpotifyId]) -> Result<(), String> {
        let uris = tracks
            .iter()
            .map(remote::track_uri)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.message)?;
        self.spirc.add_to_queue(uris).map_err(|e| e.to_string())
    }

    pub fn load(
        &self,
        tracks: Vec<SpotifyId>,
        start: usize,
        position_ms: u64,
        play: bool,
    ) -> Result<(), String> {
        let tracks = tracks
            .iter()
            .map(remote::track_uri)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.message)?;
        let options = LoadRequestOptions {
            start_playing: play,
            seek_to: position_ms.min(u32::MAX as u64) as u32,
            playing_track: Some(PlayingTrack::Index(start.min(u32::MAX as usize) as u32)),
            ..LoadRequestOptions::default()
        };
        self.spirc.activate().map_err(|e| e.to_string())?;
        self.spirc
            .load(LoadRequest::from_tracks(tracks, options))
            .map_err(|e| e.to_string())
    }

    /// Starts a playlist, album, artist, or collection context at `start`. Spirc resolves the
    /// context itself, so playback starts without gathering membership through the Web API.
    pub fn load_context(
        &self,
        context_uri: String,
        start: ContextStart,
        shuffle: bool,
        repeat: RepeatMode,
    ) -> Result<(), String> {
        let playing_track = match start {
            ContextStart::Index(index) => PlayingTrack::Index(index.min(u32::MAX as u64) as u32),
            ContextStart::Uri(uri) => PlayingTrack::Uri(uri),
        };
        let options = LoadRequestOptions {
            start_playing: true,
            playing_track: Some(playing_track),
            // Loading resets Spirc's options, so the current ones travel with the request.
            context_options: Some(LoadContextOptions::Options(Options {
                shuffle,
                repeat: repeat == RepeatMode::Queue,
                repeat_track: repeat == RepeatMode::One,
            })),
            ..LoadRequestOptions::default()
        };
        self.spirc.activate().map_err(|e| e.to_string())?;
        self.spirc
            .load(LoadRequest::from_context_uri(context_uri, options))
            .map_err(|e| e.to_string())
    }
}

/// Where playback starts in a Spotify context.
#[derive(Debug, PartialEq)]
pub(super) enum ContextStart {
    /// Raw item index.
    Index(u64),
    /// The first item with this track URI.
    Uri(String),
}

/// Spotify context URI for a collection source; `None` for a single track or an explicit
/// list.
pub(super) fn context_uri(source: &PlaySource, user_id: &str) -> Option<(String, ContextStart)> {
    match source {
        PlaySource::Playlist {
            playlist_id,
            start_offset,
        } => Some((
            format!("spotify:playlist:{}", playlist_id.0),
            ContextStart::Index(*start_offset),
        )),
        PlaySource::Album {
            album_id,
            start_offset,
        } => Some((
            format!("spotify:album:{}", album_id.0),
            ContextStart::Index(*start_offset),
        )),
        PlaySource::LikedSongs { start_offset } => Some((
            format!("spotify:user:{user_id}:collection"),
            ContextStart::Index(*start_offset),
        )),
        // The artist context starts with the popular songs, though not necessarily in the
        // order the page shows them, so the clicked song is found by URI.
        PlaySource::Artist {
            artist_id,
            tracks,
            start,
        } => Some((
            format!("spotify:artist:{}", artist_id.0),
            ContextStart::Uri(remote::track_uri(&tracks.get(*start)?.id).ok()?),
        )),
        PlaySource::Track(_) | PlaySource::Tracks { .. } => None,
    }
}

impl Drop for Connect {
    fn drop(&mut self) {
        let _ = self.spirc.shutdown();
        self.runner.abort();
        self.observer.abort();
        self.session.shutdown();
    }
}

/// Whether a Spotify Connect device is a Scytify app, which records its own listening.
pub(super) fn is_scytify_device(name: &str) -> bool {
    name.starts_with("Scytify (")
}

pub(super) fn device_name() -> String {
    let hostname = std::fs::read_to_string("/etc/hostname").unwrap_or_else(|_| "Computer".into());
    format!(
        "Scytify ({})",
        hostname.trim().chars().take(64).collect::<String>()
    )
}

fn parse_cluster(cluster: &librespot_protocol::connect::Cluster) -> Observation {
    let observed_at = Instant::now();
    let player = &cluster.player_state;
    let devices: Vec<_> = cluster
        .device
        .iter()
        .take(100)
        .map(|(id, info)| PlaybackDevice {
            id: Some(id.clone()),
            name: info.name.clone(),
            device_type: remote::device_type(&format!(
                "{:?}",
                info.device_type.enum_value_or_default()
            )),
            is_active: id == &cluster.active_device_id,
            is_this_app: false,
            volume_percent: Some(
                ((info.volume.min(u16::MAX as u32) * 100) / u16::MAX as u32) as u8,
            ),
            supports_volume: !info.capabilities.disable_volume,
            is_restricted: !info.disallow_transfer_reasons.is_empty()
                || info.capabilities.restrict_to_local,
        })
        .collect();
    let active = devices
        .iter()
        .find(|device| device.is_active)
        .cloned()
        .or_else(|| {
            (!cluster.active_device_id.is_empty()).then(|| PlaybackDevice {
                id: Some(cluster.active_device_id.clone()),
                name: "Spotify device".into(),
                device_type: DeviceType::Other("unknown".into()),
                is_active: true,
                is_this_app: false,
                volume_percent: None,
                supports_volume: false,
                is_restricted: false,
            })
        });
    let status = if active.is_none() || (!player.is_playing && !player.is_paused) {
        PlaybackStatus::Stopped
    } else if player.is_paused {
        PlaybackStatus::Paused
    } else if player.is_buffering {
        PlaybackStatus::Loading
    } else {
        PlaybackStatus::Playing
    };
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    // The cluster carries server time, avoiding dependence on the workstation clock.
    let server_ms = if cluster.server_timestamp_ms > 0 {
        cluster.server_timestamp_ms
    } else {
        now_ms
    };
    let elapsed = if status == PlaybackStatus::Playing && player.timestamp > 0 {
        server_ms.saturating_sub(player.timestamp).max(0) as u64
    } else {
        0
    };
    let track = player
        .track
        .as_ref()
        .and_then(|t| parse_track(t, player.duration.max(0) as u64));
    // Spirc keeps the tracks the user queued ahead of the context's.
    let next: Vec<(Track, bool)> = player
        .next_tracks
        .iter()
        .take(remote::QUEUE_PREVIEW_LIMIT)
        .filter_map(|track| Some((parse_track(track, 0)?, track.provider == "queue")))
        .collect();
    let queued: usize = next.iter().take_while(|(_, queued)| *queued).count();
    let queue: Vec<Track> = next.into_iter().map(|(track, _)| track).collect();
    Observation {
        devices: Some(devices),
        active,
        track,
        position_ms: (player.position_as_of_timestamp.max(0) as u64).saturating_add(elapsed),
        observed_at,
        status,
        shuffle: player.options.shuffling_context,
        repeat: if player.options.repeating_track {
            RepeatMode::One
        } else if player.options.repeating_context {
            RepeatMode::Queue
        } else {
            RepeatMode::Off
        },
        context_uri: (!player.context_uri.is_empty()).then(|| player.context_uri.clone()),
        queue: Some(queue),
        queued: Some(queued),
    }
}

fn parse_track(
    track: &librespot_protocol::player::ProvidedTrack,
    duration_ms: u64,
) -> Option<Track> {
    let id = SpotifyId(track.uri.strip_prefix("spotify:track:")?.into());
    remote::track_uri(&id).ok()?;
    let name = track
        .metadata
        .get("title")
        .cloned()
        .unwrap_or_else(|| "Spotify track".into());
    let artists = track
        .metadata
        .get("artist_name")
        .map(|name| {
            vec![Artist {
                id: SpotifyId(
                    track
                        .artist_uri
                        .strip_prefix("spotify:artist:")
                        .unwrap_or_default()
                        .into(),
                ),
                name: name.clone(),
                artwork_url: None,
            }]
        })
        .unwrap_or_default();
    Some(Track {
        id,
        name,
        artists,
        album: None,
        duration_ms,
        playable: track.disallow_reasons.is_empty(),
        source_index: None,
    })
}

/// The dealer pushes every cluster change, so silence while idle is not staleness:
/// once one update has arrived, a healthy Connect stays the live source.
pub(super) fn live_recent(last: Option<Instant>, healthy: bool) -> bool {
    healthy && last.is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    #[test]
    fn collection_sources_map_to_context_uris_at_their_raw_offset() {
        let id = || SpotifyId("0123456789012345678901".into());
        let playlist = PlaySource::Playlist {
            playlist_id: id(),
            start_offset: 7,
        };
        assert_eq!(
            context_uri(&playlist, "me"),
            Some((
                "spotify:playlist:0123456789012345678901".into(),
                ContextStart::Index(7)
            ))
        );
        let album = PlaySource::Album {
            album_id: id(),
            start_offset: 2,
        };
        assert_eq!(
            context_uri(&album, "me"),
            Some((
                "spotify:album:0123456789012345678901".into(),
                ContextStart::Index(2)
            ))
        );
        assert_eq!(
            context_uri(&PlaySource::LikedSongs { start_offset: 40 }, "me"),
            Some(("spotify:user:me:collection".into(), ContextStart::Index(40)))
        );
        let track = |id: &str, playable| Track {
            id: SpotifyId(id.into()),
            name: "Song".into(),
            artists: vec![],
            album: None,
            duration_ms: 1000,
            playable,
            source_index: None,
        };
        let artist = PlaySource::Artist {
            artist_id: id(),
            tracks: vec![
                track("1123456789012345678901", true),
                track("2123456789012345678901", true),
            ],
            start: 1,
        };
        assert_eq!(
            context_uri(&artist, "me"),
            Some((
                "spotify:artist:0123456789012345678901".into(),
                ContextStart::Uri("spotify:track:2123456789012345678901".into())
            ))
        );
        assert_eq!(context_uri(&PlaySource::Track(id()), "me"), None);
    }
    #[test]
    fn cluster_projects_device_options_position_and_duplicate_queue() {
        let mut cluster = librespot_protocol::connect::Cluster {
            active_device_id: "phone".into(),
            server_timestamp_ms: 12000,
            ..Default::default()
        };
        let mut player = librespot_protocol::player::PlayerState {
            is_playing: true,
            timestamp: 10000,
            position_as_of_timestamp: 3000,
            duration: 90000,
            ..Default::default()
        };
        let track = librespot_protocol::player::ProvidedTrack {
            uri: "spotify:track:0123456789012345678901".into(),
            ..Default::default()
        };
        player.track = Some(track.clone()).into();
        let queued = librespot_protocol::player::ProvidedTrack {
            provider: "queue".into(),
            ..track.clone()
        };
        player.next_tracks = vec![queued, track];
        player.options.mut_or_insert_default().repeating_context = true;
        cluster.player_state = Some(player).into();
        let observation = parse_cluster(&cluster);
        assert_eq!(observation.position_ms, 5000);
        assert_eq!(observation.repeat, RepeatMode::Queue);
        assert_eq!(observation.queue.unwrap().len(), 2);
        assert_eq!(observation.queued, Some(1));
        assert_eq!(observation.active.unwrap().id.as_deref(), Some("phone"));
        cluster.player_state.mut_or_insert_default().timestamp = 0;
        assert_eq!(parse_cluster(&cluster).position_ms, 3000);
        cluster.player_state.mut_or_insert_default().is_paused = true;
        cluster.player_state.mut_or_insert_default().is_buffering = true;
        assert_eq!(parse_cluster(&cluster).status, PlaybackStatus::Paused);
        assert!(live_recent(Some(Instant::now()), true));
        // A long idle silence stays live; only a missing first update or an unhealthy
        // Connect falls back to polling.
        assert!(live_recent(
            Some(Instant::now() - Duration::from_secs(600)),
            true
        ));
        assert!(!live_recent(None, true));
        assert!(!live_recent(Some(Instant::now()), false));
    }
}
