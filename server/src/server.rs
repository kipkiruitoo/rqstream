use std::{
    collections::HashSet,
    io::SeekFrom,
    net::{Ipv6Addr, SocketAddr},
    num::NonZeroU32,
    path::PathBuf,
    sync::{atomic::AtomicU64, Arc},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    Json, Router,
};
use librqbit::{
    api::TorrentIdOrHash,
    dht::DhtPersistenceConfig,
    storage::{ram::RamStorageFactory, StorageFactoryExt},
    AddTorrent, AddTorrentOptions, AddTorrentResponse, Api, ConnectionOptions, DhtSessionConfig,
    ListenerMode, ListenerOptions, PeerConnectionOptions, Session, SessionOptions,
    SessionPersistenceConfig,
};
use serde::Deserialize;
use serde_json::json;
use tokio::{io::AsyncSeekExt, sync::{oneshot, RwLock}};
use tower_http::cors::{Any, CorsLayer};

// ---------------------------------------------------------------------------
// Streaming tuning
// ---------------------------------------------------------------------------

/// Extensions we consider playable when picking a file out of a multi-file
/// torrent (a season pack, or a release with samples and artwork alongside).
const VIDEO_EXTS: &[&str] = &[
    "mp4", "mkv", "avi", "m4v", "mov", "webm", "ts", "m2ts", "mpg", "mpeg", "wmv", "flv", "ogv",
];

/// Files whose name contains one of these is never auto-picked — release
/// groups ship short "sample" clips that would otherwise win on extension.
const JUNK_MARKERS: &[&str] = &["sample", "trailer", "rarbg", "proof"];

// STREAMS HELD IN MEMORY
//
// A stream's torrent is stored in RAM (librqbit's `storage::ram`, our patch)
// instead of on disk: pieces are hashed and served straight from memory and a
// 10 GB film never lands on storage. Memory stays bounded because such a
// torrent downloads only a window ahead of each read position, and the
// supervisor evicts pieces the player has moved past. Downloads to keep
// ("/torrents/download") still go to disk.

/// Share of total RAM a stream may hold, and the bounds on it.
const RAM_SHARE_DIVISOR: u64 = 8;
const RAM_BUDGET_MIN: u64 = 128 * 1024 * 1024;
const RAM_BUDGET_MAX: u64 = 1024 * 1024 * 1024;
/// When total RAM can't be read.
const RAM_BUDGET_FALLBACK: u64 = 256 * 1024 * 1024;
/// Kept at each end of the file: players re-read the container header and
/// index (MKV Cues, MP4 moov) on every seek.
const EDGE_BYTES: u64 = 4 * 1024 * 1024;
/// Read-ahead for a stream stored on disk.
const DISK_STREAM_AHEAD: u64 = 256 * 1024 * 1024;
/// A read-ahead window is never smaller than this many pieces.
const MIN_AHEAD_PIECES: u64 = 4;
/// Eviction starts when streams hold more than this share of the budget
/// (per mille), and stops once they're back under the second.
const EVICT_ABOVE_PERMILLE: u64 = 900;
const EVICT_DOWN_TO_PERMILLE: u64 = 750;
/// How often the supervisor evicts and checks for idleness.
const SUPERVISE_EVERY: Duration = Duration::from_secs(1);
/// After the last stream closes, upload drops to a trickle once this passes:
/// peers stay connected (so the next episode starts at once) but we stop
/// seeding at full speed.
const IDLE_BEFORE_TRICKLE: Duration = Duration::from_secs(30);
const TRICKLE_UPLOAD_BPS: u32 = 16 * 1024;

/// Bytes a stream held in RAM may use, from the device's total memory.
/// `STREAM_SERVER_RAM_BUDGET_MB` overrides it (for testing eviction).
fn ram_budget() -> u64 {
    if let Some(mb) = std::env::var("STREAM_SERVER_RAM_BUDGET_MB")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return mb * 1024 * 1024;
    }
    total_ram()
        .map(|t| (t / RAM_SHARE_DIVISOR).clamp(RAM_BUDGET_MIN, RAM_BUDGET_MAX))
        .unwrap_or(RAM_BUDGET_FALLBACK)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn total_ram() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kb: u64 = meminfo
        .lines()
        .find(|l| l.starts_with("MemTotal:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()?;
    Some(kb * 1024)
}

#[cfg(target_os = "macos")]
fn total_ram() -> Option<u64> {
    let out = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .ok()?;
    String::from_utf8(out.stdout).ok()?.trim().parse().ok()
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
fn total_ram() -> Option<u64> {
    None
}

// ---------------------------------------------------------------------------
// Shared state passed to every handler
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct AppState {
    api: Arc<Api>,
    download_dir: String,
    port: u16,
    /// Info-hashes of torrents that are actively being downloaded to permanent
    /// storage.  The streaming endpoint (`POST /torrents`) will NOT delete these
    /// when it purges existing torrents for a new stream.
    protected_hashes: Arc<RwLock<HashSet<String>>>,
    /// Path to the file that persists protected_hashes across restarts.
    protected_path: PathBuf,
    /// Audio-proxy session store shared with the audio-proxy sub-router.
    #[allow(dead_code)]
    audio_store: crate::audio_proxy::Store,
    /// Storage for streams; tracks the bytes all of them hold.
    ram: RamStorageFactory,
    /// Bytes one stream may hold in RAM.
    ram_budget: u64,
    /// Streams the server holds open itself (index and resume prefetch), by
    /// (info hash, stream id): not the player's, so not what's "ready".
    internal_streams: InternalStreams,
}

type InternalStreams = Arc<parking_lot::Mutex<HashSet<(String, usize)>>>;

impl AppState {
    /// Write the current protected set to disk so it survives a process restart.
    async fn flush_protected(&self) {
        let set = self.protected_hashes.read().await;
        let content: String = set.iter().map(|h| format!("{h}\n")).collect();
        drop(set);
        if let Err(e) = std::fs::write(&self.protected_path, content) {
            log::warn!("failed to persist protected hashes: {e}");
        }
    }
}

// ---------------------------------------------------------------------------
// Public entry-point called from lib.rs
// ---------------------------------------------------------------------------

/// Port to accept peers on (TCP and uTP). If it's taken a random one is used.
const LISTEN_PORT: u16 = 42000;

/// Per-peer outstanding chunk requests. librqbit's default is 128 (2 MiB); a
/// piece needed after a seek is requested only behind those, so a smaller
/// queue makes seeks land sooner. 64 still covers ~5 MB/s per peer at 200 ms.
const MAX_REQUEST_WINDOW: usize = 64;

fn session_options(
    download_dir: &str,
    trackers: HashSet<url::Url>,
    listen_port: Option<u16>,
) -> SessionOptions {
    SessionOptions {
        // Persist the DHT routing table inside the download dir (Android has
        // no home/config dir, so the default location is unusable). Without
        // this every launch bootstraps the DHT from scratch, and the first
        // torrent of a session waits through 60s find_node timeouts before
        // it sees any peers — the single biggest delay before playback.
        dht: Some(DhtSessionConfig {
            persistence: Some(DhtPersistenceConfig {
                config_filename: Some(PathBuf::from(download_dir).join(".dht.json")),
                ..Default::default()
            }),
            ..Default::default()
        }),
        persistence: Some(SessionPersistenceConfig::Json {
            folder: Some(PathBuf::from(download_dir)),
        }),
        fastresume: true,
        // Listening lets peers connect to us as well as us to them; uTP
        // reaches peers that only take uTP, and UPnP opens the port on a home
        // router. Outgoing connections try TCP first and uTP after a second.
        listen: listen_port.map(|port| ListenerOptions {
            mode: ListenerMode::TcpAndUtp,
            listen_addr: (Ipv6Addr::UNSPECIFIED, port).into(),
            enable_upnp_port_forwarding: true,
            ..Default::default()
        }),
        connect: Some(ConnectionOptions {
            peer_opts: Some(PeerConnectionOptions {
                // Dead peers are common in public swarms; give up on them
                // sooner so live ones are reached first.
                connect_timeout: Some(Duration::from_secs(6)),
                read_write_timeout: Some(Duration::from_secs(30)),
                max_request_window: Some(MAX_REQUEST_WINDOW),
                ..Default::default()
            }),
            ..Default::default()
        }),
        // Added to every torrent's own trackers.
        trackers,
        ..Default::default()
    }
}

pub async fn run(
    download_dir: String,
    port: u16,
    shutdown_rx: oneshot::Receiver<()>,
    ready_tx: oneshot::Sender<bool>,
) -> Result<()> {
    // Create download directory if it doesn't exist.
    std::fs::create_dir_all(&download_dir)
        .with_context(|| format!("create download dir: {download_dir}"))?;

    let trackers = crate::trackers::load(&download_dir);
    // Our port, then any port, then none: dialling out alone still works.
    let mut session = None;
    for listen in [Some(LISTEN_PORT), Some(0), None] {
        match Session::new_with_opts(
            PathBuf::from(&download_dir),
            session_options(&download_dir, trackers.clone(), listen),
        )
        .await
        {
            Ok(s) => {
                session = Some(s);
                break;
            }
            Err(e) if listen.is_some() => {
                log::warn!("session listening on {listen:?} failed: {e:#}");
            }
            Err(e) => return Err(e).context("create librqbit session"),
        }
    }
    let session = session.context("create librqbit session")?;
    crate::trackers::refresh_in_background(download_dir.clone());

    // Session::new_with_opts already returns Arc<Session>
    let api = Arc::new(Api::new(session, None));

    // Restore protected hashes that survived a previous run.
    // Written to download_dir/.protected_hashes (one hash per line).
    let protected_path = PathBuf::from(&download_dir).join(".protected_hashes");
    let initial_protected: HashSet<String> = std::fs::read_to_string(&protected_path)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.trim().to_owned())
        .collect();
    if !initial_protected.is_empty() {
        log::info!("restored {} protected hash(es) from disk", initial_protected.len());
    }

    // Any other torrent restored from the last run was a stream. One held in
    // RAM lost its data with the process (while its saved state still says it
    // has pieces), and none of them is wanted again: the next stream would
    // purge it anyway. Remove them now.
    let stale: Vec<usize> = api.session().with_torrents(|it| {
        it.filter(|(_, h)| !initial_protected.contains(&h.info_hash().as_string()))
            .map(|(id, _)| id)
            .collect()
    });
    for id in stale {
        if let Err(e) = api.session().delete(TorrentIdOrHash::Id(id), true).await {
            log::warn!("remove stale stream torrent {id}: {e:#}");
        }
    }

    let audio_store = crate::audio_proxy::new_store();

    let state = AppState {
        api,
        download_dir,
        port,
        protected_hashes: Arc::new(RwLock::new(initial_protected)),
        protected_path,
        audio_store: audio_store.clone(),
        ram: RamStorageFactory::new(Arc::new(AtomicU64::new(0))),
        ram_budget: ram_budget(),
        internal_streams: Default::default(),
    };
    log::info!("streams may hold {} MiB in RAM", state.ram_budget / (1024 * 1024));

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    // Audio-proxy sub-router with its own state (avoids threading it through AppState handlers)
    let audio_proxy_router = Router::new()
        .route("/audio-proxy", post(crate::audio_proxy::create))
        .route("/audio-proxy/:id", get(crate::audio_proxy::stream))
        .with_state(crate::audio_proxy::ProxyState {
            store: audio_store,
            port,
        });

    let router = Router::new()
        // Health / status
        .route("/", get(health))
        // Torrent management REST API
        .route("/torrents", post(add_torrent))
        .route("/torrents", get(list_torrents))
        .route("/torrents", delete(stop_all_torrents))
        // Download endpoints (static segments must be registered before :hash param routes)
        .route("/torrents/download", post(add_torrent_download))
        .route("/torrents/download/:hash", delete(unprotect_torrent))
        // Per-torrent operations
        .route("/torrents/:hash", delete(remove_torrent))
        .route("/torrents/:hash/stats", get(get_stats))
        .route("/torrents/:hash/files", get(list_torrent_files))
        // Streaming — /:hash/:file_id[/:filename]
        .route("/:hash/:file_id", get(stream_file))
        .route("/:hash/:file_id/*filename", get(stream_file_named))
        .merge(audio_proxy_router)
        .layer(cors)
        .with_state(state);

    let addr: SocketAddr = format!("127.0.0.1:{port}").parse()?;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind {addr}"))?;

    log::info!("stream-server listening on http://{addr}");
    let _ = ready_tx.send(true);

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
            log::info!("stream-server shutdown signal received");
        })
        .await
        .context("axum serve")?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn health(State(s): State<AppState>) -> impl IntoResponse {
    Json(json!({
        "status": "running",
        "port":   s.port,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

// ---- POST /torrents --------------------------------------------------------

#[derive(Deserialize)]
struct AddTorrentBody {
    magnet_uri: String,
    /// File index to stream. -1 (or omitted) means "first file" (index 0).
    /// Sent as signed so callers can pass -1 as a sentinel without a parse error.
    #[serde(default = "default_file_index")]
    file_index: i64,
    /// Restrict download to specific file indices within the torrent.
    /// Without this, rqbit downloads every file (e.g. all episodes in a
    /// season pack), filling storage in minutes during streaming.
    #[serde(default)]
    only_files: Option<Vec<usize>>,
    /// Streams only: "disk" stores the torrent on disk the old way instead
    /// of in RAM.
    #[serde(default)]
    storage: Option<String>,
    /// Streams only: where playback will resume, as a share (0..1) of the
    /// running time. The server starts fetching there at once.
    #[serde(default)]
    resume_fraction: Option<f64>,
}

fn default_file_index() -> i64 {
    0
}

async fn add_torrent(
    State(s): State<AppState>,
    Json(body): Json<AddTorrentBody>,
) -> Response {
    // Stop and delete all UNPROTECTED torrents before starting a new stream.
    // Protected torrents (active downloads) are left untouched.
    let protected = s.protected_hashes.read().await;
    let unprotected_ids: Vec<usize> = s
        .api
        .session()
        .with_torrents(|it| {
            it.filter_map(|(id, h)| {
                if !protected.contains(&h.info_hash().as_string()) {
                    Some(id)
                } else {
                    None
                }
            })
            .collect()
        });
    drop(protected);

    for id in unprotected_ids {
        use librqbit::api::TorrentIdOrHash;
        if let Err(e) = s.api.session().delete(TorrentIdOrHash::Id(id), true).await {
            log::warn!("purge unprotected torrent {id} before new stream: {e:#}");
        }
    }

    let requested_only_files = body.only_files.clone();
    let in_ram = body.storage.as_deref() != Some("disk");
    let opts = AddTorrentOptions {
        overwrite: true,
        output_folder: Some(s.download_dir.clone()),
        only_files: body.only_files,
        storage_factory: in_ram.then(|| s.ram.clone().boxed()),
        ..Default::default()
    };
    let only_files = opts.only_files.clone();
    let make_opts = || AddTorrentOptions {
        overwrite: true,
        output_folder: Some(s.download_dir.clone()),
        only_files: only_files.clone(),
        storage_factory: in_ram.then(|| s.ram.clone().boxed()),
        ..Default::default()
    };
    drop(opts);

    let resp = match add_with_saved_metadata(&s, &body.magnet_uri, make_opts).await {
        Ok(r) => r,
        Err(e) => {
            return api_error(StatusCode::BAD_REQUEST, &format!("{e:#}"));
        }
    };

    let (torrent_id, handle) = match resp {
        AddTorrentResponse::Added(id, h) => (id, h),
        AddTorrentResponse::AlreadyManaged(id, h) => (id, h),
        AddTorrentResponse::ListOnly(_) => {
            return api_error(StatusCode::BAD_REQUEST, "list-only response");
        }
    };

    let info_hash = handle.info_hash().as_string();

    // Resolve which file to actually play. A caller that knows the index (e.g.
    // Torrentio's fileIdx) wins; otherwise pick the biggest real video file.
    // Falling back to index 0 the way this used to is wrong for almost every
    // multi-file torrent, where index 0 is a subtitle, poster or sample — the
    // player would be handed a 2 KB .srt and sit there forever while the whole
    // pack downloaded behind it.
    let file_index = resolve_file_index(&s, TorrentIdOrHash::Id(torrent_id), body.file_index);

    // Restrict the download to that one file (the client sends only_files
    // too, but only when it already knew the index — doing it here as well
    // means a season pack never downloads 19 episodes to play one), then
    // look after the stream for as long as the torrent lives.
    let restrict = requested_only_files.as_deref() != Some(&[file_index]);
    let resume = body.resume_fraction.filter(|f| (0.005..0.98).contains(f));
    spawn_stream_supervisor(
        s.clone(),
        torrent_id,
        info_hash.clone(),
        file_index,
        restrict,
        in_ram,
        resume,
    );

    let stream_url = format!(
        "http://127.0.0.1:{}/{}/{}",
        s.port, info_hash, file_index
    );

    (
        StatusCode::OK,
        Json(json!({
            "info_hash":  info_hash,
            "torrent_id": torrent_id,
            "file_index": file_index,
            "stream_url": stream_url,
            "status":     "downloading",
        })),
    )
        .into_response()
}

/// Picks the file to stream: the requested index when it is valid, otherwise
/// the largest video file that isn't a sample. Returns 0 if the torrent has no
/// resolvable file list, which preserves the old behaviour as a last resort.
fn resolve_file_index(s: &AppState, id: TorrentIdOrHash, requested: i64) -> usize {
    let details = match s.api.api_torrent_details(id) {
        Ok(d) => d,
        Err(e) => {
            log::warn!("resolve file index: no details ({e:#})");
            return requested.max(0) as usize;
        }
    };
    let files = details.files.unwrap_or_default();

    if requested >= 0 && (requested as usize) < files.len() {
        return requested as usize;
    }

    let best = files
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            let name = f.name.to_ascii_lowercase();
            let is_video = name
                .rsplit_once('.')
                .map(|(_, ext)| VIDEO_EXTS.contains(&ext))
                .unwrap_or(false);
            is_video && !JUNK_MARKERS.iter().any(|j| name.contains(j))
        })
        .max_by_key(|(_, f)| f.length)
        // No video file at all (or all of them looked like samples): take the
        // biggest file of any kind rather than giving up.
        .or_else(|| files.iter().enumerate().max_by_key(|(_, f)| f.length));

    match best {
        Some((idx, f)) => {
            log::info!("auto-picked file {idx} ({}, {} bytes)", f.name, f.length);
            idx
        }
        None => 0,
    }
}

/// Looks after a streamed torrent until it's removed: pins it to the file
/// being streamed (`only_files` can't be applied while the torrent is still
/// initializing, which it normally is when the add handler returns), sizes
/// its read-ahead, evicts pieces the player has moved past (RAM only), and
/// drops upload to a trickle once nothing has streamed from it for a while.
fn spawn_stream_supervisor(
    s: AppState,
    torrent_id: usize,
    info_hash: String,
    file_index: usize,
    restrict: bool,
    in_ram: bool,
    resume: Option<f64>,
) {
    tokio::spawn(async move {
        let id = TorrentIdOrHash::Id(torrent_id);
        let handle = match s.api.mgr_handle(id) {
            Ok(h) => h,
            Err(e) => return log::warn!("handle {info_hash}: {e:#}"),
        };

        match tokio::time::timeout(Duration::from_secs(60), handle.wait_until_initialized()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return log::warn!("init {info_hash}: {e:#}"),
            Err(_) => return log::warn!("init {info_hash}: timed out"),
        }

        save_metadata(&s.download_dir, &handle);

        // The window first: until it's set the torrent downloads the whole
        // file in order, with nothing to say what the player needs.
        // RAM: three quarters of the budget ahead of the player, an eighth
        // behind it (a short seek back stays instant), the rest for the file's
        // edges and pieces in flight.
        let behind = s.ram_budget / 8;
        if in_ram {
            let piece_len = handle
                .metadata
                .load_full()
                .map(|m| m.lengths().default_piece_length() as u64)
                .unwrap_or(0);
            let ahead = (s.ram_budget * 3 / 4).max(piece_len * MIN_AHEAD_PIECES);
            if let Err(e) = handle.set_stream_window(ahead, false) {
                log::warn!("stream window {info_hash}: {e:#}");
            }
            log::info!(
                "{info_hash} streams from RAM: {} MiB ahead, {} MiB behind",
                ahead >> 20,
                behind >> 20
            );
        } else {
            // On disk too, download what the player needs rather than the
            // whole file in order from its first byte, which competes with
            // the resume point for every peer.
            if let Err(e) = handle.set_stream_window(DISK_STREAM_AHEAD, false) {
                log::warn!("stream window {info_hash}: {e:#}");
            }
        }

        // First, so the index downloads while the rest is being set up.
        prefetch_file_index(
            handle.clone(),
            file_index,
            info_hash.clone(),
            s.internal_streams.clone(),
        );
        if let Some(fraction) = resume {
            prefetch_resume_point(
                handle.clone(),
                file_index,
                info_hash.clone(),
                s.internal_streams.clone(),
                fraction,
            );
        }

        if restrict {
            let only: HashSet<usize> = HashSet::from([file_index]);
            match s.api.api_torrent_action_update_only_files(id, &only).await {
                Ok(_) => log::info!("restricted {info_hash} to file {file_index}"),
                Err(e) => log::warn!("restrict {info_hash} to file {file_index}: {e:#}"),
            }
        }

        let mut idle_since: Option<Instant> = None;
        let mut trickling = false;
        loop {
            tokio::time::sleep(SUPERVISE_EVERY).await;
            // Gone once the torrent is removed (a new stream purges it).
            let Ok(handle) = s.api.mgr_handle(id) else { break };
            if handle.info_hash().as_string() != info_hash {
                break;
            }

            // Only under memory pressure. While a player opens a file it reads
            // the header, the index at the end and the resume point in turn;
            // evicting on every move would throw away what it reads next.
            if in_ram {
                // This torrent's own bytes: a removed torrent's storage can
                // linger and must not make a live stream evict.
                let used = s.ram.used_bytes_of(torrent_id);
                if used > s.ram_budget * EVICT_ABOVE_PERMILLE / 1000 {
                    let target = used - s.ram_budget * EVICT_DOWN_TO_PERMILLE / 1000;
                    match handle.evict_unneeded_stream_pieces(behind, EDGE_BYTES, target) {
                        Ok(freed) if freed > 0 => log::info!(
                            "{info_hash}: RAM {} MiB, evicted {} MiB",
                            used >> 20,
                            freed >> 20
                        ),
                        Ok(_) => {}
                        Err(e) => log::debug!("evict {info_hash}: {e:#}"),
                    }
                }
            }

            let streaming = !handle.stream_buffers().is_empty();
            let Some(live) = handle.live() else { continue };
            if streaming {
                idle_since = None;
                if trickling {
                    live.set_upload_bps(None);
                    trickling = false;
                    log::info!("{info_hash}: streaming again, upload unlimited");
                }
            } else if !trickling
                && idle_since.get_or_insert_with(Instant::now).elapsed() >= IDLE_BEFORE_TRICKLE
            {
                live.set_upload_bps(NonZeroU32::new(TRICKLE_UPLOAD_BPS));
                trickling = true;
                log::info!("{info_hash}: idle, upload trickling");
            }
        }
    });
}

/// How long the end of a file is held open after the torrent starts.
const INDEX_PREFETCH_HOLD: Duration = Duration::from_secs(30);
/// How long the estimated resume point is held open.
const RESUME_PREFETCH_HOLD: Duration = Duration::from_secs(60);
/// The resume estimate assumes an even bitrate; start this much before it.
const RESUME_LEAD_BYTES: u64 = 4 * 1024 * 1024;

/// Fetches the end of the file alongside its start. Players read the
/// container's index there (MKV Cues, an MP4 moov placed last) before they
/// play, and otherwise only ask for it once the header has arrived: one more
/// wait, often on pieces nobody else has requested yet. A stream held at the
/// last EDGE_BYTES makes those pieces wanted from the start; the supervisor
/// never evicts them.
fn prefetch_file_index(
    handle: Arc<librqbit::ManagedTorrent>,
    file_index: usize,
    info_hash: String,
    internal: InternalStreams,
) {
    hold_stream_at(handle, file_index, info_hash, internal, INDEX_PREFETCH_HOLD, |len| {
        // Small file: the start's window covers it.
        (len > EDGE_BYTES * 4).then(|| len - EDGE_BYTES)
    });
}

/// Fetches around where playback will resume while the player is still
/// reading the file's header, so the seek that follows finds data waiting.
/// The byte position is estimated from the share of running time.
fn prefetch_resume_point(
    handle: Arc<librqbit::ManagedTorrent>,
    file_index: usize,
    info_hash: String,
    internal: InternalStreams,
    fraction: f64,
) {
    hold_stream_at(handle, file_index, info_hash, internal, RESUME_PREFETCH_HOLD, move |len| {
        let at = (len as f64 * fraction) as u64;
        Some(at.saturating_sub(RESUME_LEAD_BYTES))
    });
}

/// Holds a stream open at `position(file_len)` for `hold`: its window becomes
/// wanted like any player's.
fn hold_stream_at(
    handle: Arc<librqbit::ManagedTorrent>,
    file_index: usize,
    info_hash: String,
    internal: InternalStreams,
    hold: Duration,
    position: impl FnOnce(u64) -> Option<u64> + Send + 'static,
) {
    tokio::spawn(async move {
        let mut st = match handle.stream(file_index).await {
            Ok(st) => st,
            Err(e) => return log::debug!("prefetch {info_hash}: {e:#}"),
        };
        let key = (info_hash.clone(), st.id());
        internal.lock().insert(key.clone());
        // Off the list however this task ends.
        struct Unlist(InternalStreams, (String, usize));
        impl Drop for Unlist {
            fn drop(&mut self) {
                self.0.lock().remove(&self.1);
            }
        }
        let _unlist = Unlist(internal, key);
        let Some(at) = position(st.len()) else { return };
        if let Err(e) = st.seek(SeekFrom::Start(at)).await {
            return log::debug!("prefetch {info_hash}: {e:#}");
        }
        log::info!("{info_hash}: prefetching from byte {at}");
        tokio::time::sleep(hold).await;
        drop(st);
    });
}

// ---------------------------------------------------------------------------
// Saved metadata
// ---------------------------------------------------------------------------

/// A magnet carries only the info hash: before anything can play, the
/// torrent's metadata (file list, piece hashes) is fetched from peers, which
/// takes seconds and on a quiet swarm much longer. Once fetched it's kept here
/// by info hash, so resuming a title, retrying or switching back to a source
/// starts from the saved file instead.
const SAVED_METADATA_MAX: usize = 300;

fn metadata_dir(download_dir: &str) -> PathBuf {
    PathBuf::from(download_dir).join(".meta")
}

fn info_hash_of(magnet: &str) -> Option<String> {
    librqbit::Magnet::parse(magnet)
        .ok()?
        .as_id20()
        .map(|h| h.as_string())
}

/// Adds the torrent from its saved metadata when there is some, else from the
/// magnet. A saved file that won't load is deleted and the magnet used.
async fn add_with_saved_metadata(
    s: &AppState,
    magnet: &str,
    make_opts: impl Fn() -> AddTorrentOptions,
) -> anyhow::Result<AddTorrentResponse> {
    let saved = info_hash_of(magnet)
        .map(|h| metadata_dir(&s.download_dir).join(format!("{h}.torrent")))
        .filter(|p| p.exists());
    if let Some(path) = saved {
        match tokio::fs::read(&path).await {
            Ok(bytes) => {
                let mut opts = make_opts();
                // The magnet's own trackers, as adding from it would use.
                if let Ok(m) = librqbit::Magnet::parse(magnet) {
                    if !m.trackers.is_empty() {
                        opts.trackers = Some(m.trackers.clone());
                    }
                }
                match s.api.session().add_torrent(AddTorrent::from_bytes(bytes), Some(opts)).await {
                    Ok(r) => {
                        log::info!("added from saved metadata: {}", path.display());
                        return Ok(r);
                    }
                    Err(e) => log::warn!("saved metadata {} unusable: {e:#}", path.display()),
                }
            }
            Err(e) => log::warn!("read saved metadata {}: {e:#}", path.display()),
        }
        let _ = tokio::fs::remove_file(&path).await;
    }
    s.api
        .session()
        .add_torrent(AddTorrent::from_url(magnet), Some(make_opts()))
        .await
}

/// Keeps the torrent's metadata for next time, and the folder to its newest
/// [SAVED_METADATA_MAX] files.
fn save_metadata(download_dir: &str, handle: &librqbit::ManagedTorrent) {
    let Some(meta) = handle.metadata.load_full() else { return };
    if meta.torrent_bytes.is_empty() {
        return;
    }
    let dir = metadata_dir(download_dir);
    let path = dir.join(format!("{}.torrent", handle.info_hash().as_string()));
    if path.exists() {
        return;
    }
    let bytes = meta.torrent_bytes.clone();
    tokio::task::spawn_blocking(move || {
        if let Err(e) = std::fs::create_dir_all(&dir).and_then(|_| std::fs::write(&path, &bytes)) {
            return log::warn!("save metadata {}: {e}", path.display());
        }
        let Ok(entries) = std::fs::read_dir(&dir) else { return };
        let mut files: Vec<_> = entries
            .flatten()
            .filter_map(|e| Some((e.metadata().ok()?.modified().ok()?, e.path())))
            .collect();
        if files.len() > SAVED_METADATA_MAX {
            files.sort();
            for (_, old) in &files[..files.len() - SAVED_METADATA_MAX] {
                let _ = std::fs::remove_file(old);
            }
        }
    });
}

// ---- POST /torrents/download -----------------------------------------------
// Add a torrent for permanent download. Does NOT stop existing torrents and
// marks the new torrent as protected so streaming won't clobber it.

async fn add_torrent_download(
    State(s): State<AppState>,
    Json(body): Json<AddTorrentBody>,
) -> Response {
    // If the caller didn't specify only_files but did give a file_index,
    // restrict rqbit to that single file so we don't pull an entire season pack.
    let only_files = body.only_files.or_else(|| {
        let idx = body.file_index;
        if idx >= 0 { Some(vec![idx as usize]) } else { None }
    });

    let opts = AddTorrentOptions {
        overwrite: true,
        output_folder: Some(s.download_dir.clone()),
        only_files,
        ..Default::default()
    };
    let only_files = opts.only_files.clone();
    let make_opts = || AddTorrentOptions {
        overwrite: true,
        output_folder: Some(s.download_dir.clone()),
        only_files: only_files.clone(),
        ..Default::default()
    };
    drop(opts);

    let resp = match add_with_saved_metadata(&s, &body.magnet_uri, make_opts).await {
        Ok(r) => r,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, &format!("{e:#}")),
    };

    let (torrent_id, handle) = match resp {
        AddTorrentResponse::Added(id, h) => (id, h),
        AddTorrentResponse::AlreadyManaged(id, h) => (id, h),
        AddTorrentResponse::ListOnly(_) => {
            return api_error(StatusCode::BAD_REQUEST, "list-only response");
        }
    };

    let info_hash = handle.info_hash().as_string();
    save_metadata(&s.download_dir, &handle);
    // Same file resolution as the streaming path — index 0 is rarely the video.
    let file_index = resolve_file_index(&s, TorrentIdOrHash::Id(torrent_id), body.file_index);
    let stream_url = format!("http://127.0.0.1:{}/{}/{}", s.port, info_hash, file_index);

    // Mark as protected and persist immediately so a restart restores the flag.
    {
        let mut set = s.protected_hashes.write().await;
        set.insert(info_hash.clone());
    }
    s.flush_protected().await;
    log::info!("download torrent protected: {info_hash}");

    (
        StatusCode::OK,
        Json(json!({
            "info_hash":  info_hash,
            "torrent_id": torrent_id,
            "stream_url": stream_url,
            "status":     "downloading",
        })),
    )
        .into_response()
}

// ---- DELETE /torrents/download/:hash ---------------------------------------
// Called by the Dart layer once the file has been relocated to permanent
// storage.  Removes the protection flag and deletes the torrent + its cached
// pieces from the streaming directory so disk space is reclaimed.

#[derive(Deserialize)]
struct UnprotectQuery {
    #[serde(default = "default_true")]
    delete_files: bool,
}

fn default_true() -> bool { true }

async fn unprotect_torrent(
    State(s): State<AppState>,
    Path(hash): Path<String>,
    Query(q): Query<UnprotectQuery>,
) -> Response {
    {
        let mut set = s.protected_hashes.write().await;
        set.remove(&hash);
    }
    s.flush_protected().await;
    log::info!("torrent unprotected: {hash} (delete_files={})", q.delete_files);

    if q.delete_files {
        let id = match parse_torrent_id(&hash) {
            Ok(id) => id,
            Err(e) => return api_error(StatusCode::BAD_REQUEST, &e),
        };
        if let Err(e) = s.api.session().delete(id, true).await {
            log::warn!("delete torrent {hash} after unprotect: {e:#}");
        }
    }

    Json(json!({ "ok": true })).into_response()
}

// ---- GET /torrents ---------------------------------------------------------

async fn list_torrents(State(s): State<AppState>) -> Response {
    let details = s
        .api
        .session()
        .with_torrents(|it| {
            it.map(|(id, h)| {
                json!({
                    "id":        id,
                    "info_hash": h.info_hash().as_string(),
                })
            })
            .collect::<Vec<_>>()
        });
    Json(json!({ "torrents": details })).into_response()
}

// ---- DELETE /torrents (stop all) -------------------------------------------

async fn stop_all_torrents(State(s): State<AppState>) -> Response {
    let ids: Vec<usize> = s
        .api
        .session()
        .with_torrents(|it| it.map(|(id, _)| id).collect());

    let mut deleted = 0usize;
    for id in ids {
        use librqbit::api::TorrentIdOrHash;
        if let Err(e) = s
            .api
            .session()
            .delete(TorrentIdOrHash::Id(id), false)
            .await
        {
            log::warn!("delete torrent {id}: {e:#}");
        } else {
            deleted += 1;
        }
    }

    Json(json!({ "deleted": deleted })).into_response()
}

// ---- DELETE /torrents/:hash ------------------------------------------------

#[derive(Deserialize)]
struct DeleteQuery {
    #[serde(default)]
    delete_files: bool,
}

async fn remove_torrent(
    State(s): State<AppState>,
    Path(hash): Path<String>,
    Query(q): Query<DeleteQuery>,
) -> Response {
    let id = match parse_torrent_id(&hash) {
        Ok(id) => id,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, &e),
    };
    match s.api.session().delete(id, q.delete_files).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("{e:#}")),
    }
}

// ---- GET /torrents/:hash/stats ---------------------------------------------

async fn get_stats(State(s): State<AppState>, Path(hash): Path<String>) -> Response {
    let id = match parse_torrent_id(&hash) {
        Ok(id) => id,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, &e),
    };
    let player_buffers: Vec<librqbit::StreamBufferInfo> = s
        .api
        .mgr_handle(id.clone())
        .map(|h| {
            let internal = s.internal_streams.lock();
            let hash = h.info_hash().as_string();
            h.stream_buffers()
                .into_iter()
                .filter(|b| !internal.contains(&(hash.clone(), b.stream_id)))
                .collect()
        })
        .unwrap_or_default();
    match s.api.api_stats_v1(id) {
        Ok(stats) => Json(json!({
            "state":           format!("{}", stats.state),
            "total_bytes":     stats.total_bytes,
            "progress_bytes":  stats.progress_bytes,
            "uploaded_bytes":  stats.uploaded_bytes,
            // Fetched from peers this session; only grows. "progress_bytes"
            // can fall as a stream held in RAM evicts what's been watched.
            "fetched_bytes":   stats.live.as_ref().map(|l| l.snapshot.fetched_bytes),
            "finished":        stats.finished,
            // Bytes per second.
            "download_speed":  stats.live.as_ref().map(|l| bytes_per_second(l.download_speed.mbps)),
            // Enough to tell a dead torrent from a slow one.
            "live_peers":      stats.live.as_ref().map(|l| l.snapshot.peer_stats.live),
            "seen_peers":      stats.live.as_ref().map(|l| l.snapshot.peer_stats.seen),
            "connecting_peers": stats.live.as_ref().map(|l| l.snapshot.peer_stats.connecting),
            "upload_speed":    stats.live.as_ref().map(|l| bytes_per_second(l.upload_speed.mbps)),
            // Per open stream: read position and bytes ready after it.
            // The player's streams only, not the server's own prefetching.
            "buffers":         player_buffers.clone(),
            // What's ready where the player is reading: on the stream it read
            // last, else its newest (it hasn't read yet).
            "ready_bytes":     player_buffers
                .iter()
                .find(|b| b.current)
                .or_else(|| player_buffers.iter().max_by_key(|b| b.stream_id))
                .map(|b| b.contiguous_bytes_ahead),
            "ram_used_bytes":  s.ram.used_bytes(),
            "ram_budget_bytes": s.ram_budget,
        }))
        .into_response(),
        Err(e) => api_error(StatusCode::NOT_FOUND, &format!("{e:#}")),
    }
}

/// librqbit's speeds are in MiB/s.
fn bytes_per_second(mib_per_second: f64) -> u64 {
    (mib_per_second * 1024.0 * 1024.0).max(0.0) as u64
}

// ---- GET /torrents/:hash/files ---------------------------------------------
// Returns every file in the torrent with its absolute path on disk.
// The Dart layer calls this once `finished: true` to learn where the file
// landed so it can rename() it into the permanent downloads directory.

async fn list_torrent_files(State(s): State<AppState>, Path(hash): Path<String>) -> Response {
    let id = match parse_torrent_id(&hash) {
        Ok(id) => id,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, &e),
    };

    match s.api.api_torrent_details(id) {
        Ok(details) => {
            let files: Vec<_> = details
                .files
                .unwrap_or_default()
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    // Reconstruct absolute path: download_dir / components...
                    let mut abs = PathBuf::from(&s.download_dir);
                    for c in &f.components {
                        abs.push(c);
                    }
                    json!({
                        "index":         i,
                        "name":          f.name,
                        "length":        f.length,
                        "included":      f.included,
                        "absolute_path": abs.to_string_lossy(),
                    })
                })
                .collect();
            Json(json!({ "files": files })).into_response()
        }
        Err(e) => api_error(StatusCode::NOT_FOUND, &format!("{e:#}")),
    }
}

// ---- GET /:hash/:file_id[/*filename] ---------------------------------------

#[derive(Deserialize)]
struct StreamPath {
    hash: String,
    file_id: usize,
}

async fn stream_file(
    State(s): State<AppState>,
    Path(p): Path<StreamPath>,
    headers: HeaderMap,
) -> Response {
    do_stream(s, p.hash, p.file_id, headers).await
}

// Extra route captures optional player-appended filename segment.
async fn stream_file_named(
    State(s): State<AppState>,
    Path((hash, file_id, _filename)): Path<(String, usize, String)>,
    headers: HeaderMap,
) -> Response {
    do_stream(s, hash, file_id, headers).await
}

/// How long a stream request waits for a newly added torrent's file check.
const STREAM_INIT_WAIT: Duration = Duration::from_secs(30);

async fn do_stream(s: AppState, hash: String, file_id: usize, headers: HeaderMap) -> Response {
    let id = match parse_torrent_id(&hash) {
        Ok(id) => id,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, &e),
    };

    // librqbit waits out a newly added torrent's file check before streaming.
    let mut stream = match tokio::time::timeout(STREAM_INIT_WAIT, s.api.api_stream(id, file_id)).await {
        Ok(Ok(st)) => st,
        Ok(Err(e)) => {
            let message = format!("{e:#}");
            log::warn!("stream {hash}/{file_id}: {message}");
            return api_error(StatusCode::NOT_FOUND, &message);
        }
        Err(_) => {
            log::warn!("stream {hash}/{file_id}: not ready after {STREAM_INIT_WAIT:?}");
            return api_error(StatusCode::SERVICE_UNAVAILABLE, "torrent not ready");
        }
    };

    let file_len = stream.len();
    log::info!(
        "stream {hash}/{file_id}: range {:?} of {file_len}",
        headers.get("range").and_then(|v| v.to_str().ok())
    );
    let mut resp_headers = HeaderMap::new();
    resp_headers.insert("Accept-Ranges", HeaderValue::from_static("bytes"));
    resp_headers.insert("Connection", HeaderValue::from_static("keep-alive"));
    resp_headers.insert("Cache-Control", HeaderValue::from_static("no-cache"));

    // DLNA hints (media renderers / smart TVs)
    const DLNA_TRANSFER_MODE: &str = "transferMode.dlna.org";
    const DLNA_GET_CONTENT_FEATURES: &str = "getcontentFeatures.dlna.org";
    const DLNA_CONTENT_FEATURES: &str = "contentFeatures.dlna.org";

    if headers
        .get(DLNA_TRANSFER_MODE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("Streaming"))
        .unwrap_or(false)
    {
        resp_headers.insert(DLNA_TRANSFER_MODE, HeaderValue::from_static("Streaming"));
    }
    if headers
        .get(DLNA_GET_CONTENT_FEATURES)
        .and_then(|v| v.to_str().ok())
        .map(|v| v == "1")
        .unwrap_or(false)
    {
        resp_headers.insert(
            DLNA_CONTENT_FEATURES,
            HeaderValue::from_static("DLNA.ORG_OP=01"),
        );
    }

    // MIME type (best-effort from file extension)
    if let Ok(mime) = s.api.torrent_file_mime_type(id, file_id) {
        if let Ok(v) = HeaderValue::from_str(mime) {
            resp_headers.insert("Content-Type", v);
        }
    }

    // Parse Range header: "bytes=START-" or "bytes=START-END"
    let range = headers.get("range").and_then(|v| v.to_str().ok()).and_then(|s| {
        let s = s.strip_prefix("bytes=")?;
        let mut parts = s.splitn(2, '-');
        let start: u64 = parts.next()?.parse().ok()?;
        let end: u64 = match parts.next()? {
            "" => file_len.saturating_sub(1),
            e => e.parse().ok().unwrap_or(file_len.saturating_sub(1)),
        };
        Some((start, end.min(file_len.saturating_sub(1))))
    });

    let status;
    if let Some((start, end)) = range {
        status = StatusCode::PARTIAL_CONTENT;
        if let Err(e) = stream.seek(SeekFrom::Start(start)).await {
            log::warn!("seek {hash}/{file_id} to {start}: {e:#}");
            return api_error(StatusCode::INTERNAL_SERVER_ERROR, "seek error");
        }
        let content_len = end - start + 1;
        resp_headers.insert(
            "Content-Length",
            HeaderValue::from_str(&content_len.to_string()).unwrap(),
        );
        resp_headers.insert(
            "Content-Range",
            HeaderValue::from_str(&format!("bytes {start}-{end}/{file_len}")).unwrap(),
        );
    } else {
        status = StatusCode::OK;
        resp_headers.insert(
            "Content-Length",
            HeaderValue::from_str(&file_len.to_string()).unwrap(),
        );
    }

    let body_stream = tokio_util::io::ReaderStream::with_capacity(stream, 65_536);
    (status, resp_headers, axum::body::Body::from_stream(body_stream)).into_response()
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn parse_torrent_id(s: &str) -> std::result::Result<librqbit::api::TorrentIdOrHash, String> {
    use librqbit::api::TorrentIdOrHash;

    // Numeric ID first
    if let Ok(n) = s.parse::<usize>() {
        return Ok(TorrentIdOrHash::Id(n));
    }
    // 40-char hex infohash
    if s.len() == 40 {
        let bytes = hex::decode(s).map_err(|e| format!("invalid infohash hex: {e}"))?;
        let arr: [u8; 20] = bytes
            .try_into()
            .map_err(|_| "infohash must be 20 bytes".to_string())?;
        use librqbit::dht::Id20;
        return Ok(TorrentIdOrHash::Hash(Id20::new(arr)));
    }
    Err(format!("cannot parse torrent id/hash from '{s}'"))
}

fn api_error(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({ "error": msg }))).into_response()
}
