//! rqstream: stream torrents over local HTTP.
//!
//! The server is meant to be embedded. Hosts start and stop it through one of:
//!
//! - the C ABI (`stream_server_start` / `stream_server_stop`), for dart:ffi
//!   and any other FFI;
//! - JNI (`com.rqbit.streamserver.StreamServer`), on Android;
//! - [`serve`], from Rust, on a tokio runtime you own.
//!
//! Everything else goes through its HTTP API; see `docs/API.md`.

use std::sync::OnceLock;

use parking_lot::Mutex;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;

mod server;
mod trackers;
mod audio_proxy;

struct AppState {
    _runtime: Runtime,
    shutdown_tx: Option<oneshot::Sender<()>>,
}

static STATE: OnceLock<Mutex<Option<AppState>>> = OnceLock::new();

fn state() -> &'static Mutex<Option<AppState>> {
    STATE.get_or_init(|| Mutex::new(None))
}

/// Minimal stderr logger for non-Android hosts, which have no logcat to write
/// to and otherwise drop every warning the server produces on the floor.
#[cfg(not(target_os = "android"))]
struct StderrLogger;

#[cfg(not(target_os = "android"))]
impl log::Log for StderrLogger {
    fn enabled(&self, m: &log::Metadata) -> bool {
        // Only our own messages. librqbit routes its tracing spans through
        // `log` at ERROR level, which would otherwise bury everything useful.
        m.level() <= log::Level::Info && m.target().starts_with("stream_server")
    }

    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            eprintln!(
                "[stream-server {} {}] {}",
                record.level(),
                record.target(),
                record.args()
            );
        }
    }

    fn flush(&self) {}
}

/// Platform-specific logger setup. Runs at most once per process.
/// Off Android it logs this crate's messages to stderr.
pub fn init_logging() {
    #[cfg(target_os = "android")]
    // Our own messages at info; librqbit and the network crates only when
    // something's wrong. At debug they log every piece and peer, flooding
    // logcat (a TV keeps ~2,600 lines) and costing a slow CPU real time.
    android_logger::init_once(
        android_logger::Config::default()
            .with_max_level(log::LevelFilter::Info)
            .with_filter(
                android_logger::FilterBuilder::new()
                    .parse("warn,stream_server=info")
                    .build(),
            )
            .with_tag("stream-server"),
    );

    #[cfg(not(target_os = "android"))]
    {
        static LOGGER: StderrLogger = StderrLogger;
        // Errors here just mean a logger was already installed.
        if log::set_logger(&LOGGER).is_ok() {
            log::set_max_level(log::LevelFilter::Info);
        }
    }
}

/// Start the server, blocking until the listener is bound. Idempotent.
fn start_server(dir: String, port: u16) -> bool {
    init_logging();

    let mut guard = state().lock();
    if guard.is_some() {
        // Already running — idempotent.
        return true;
    }

    let runtime = match Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            log::error!("tokio runtime: {e:?}");
            return false;
        }
    };

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    // ready_tx fires once the TCP listener is bound.
    let (ready_tx, ready_rx) = oneshot::channel::<bool>();

    runtime.spawn(async move {
        if let Err(e) = server::run(dir, port, shutdown_rx, ready_tx).await {
            log::error!("server exited: {e:#}");
        }
    });

    // Block until the server signals it's listening (or has failed).
    let started = runtime.block_on(async { ready_rx.await.unwrap_or(false) });

    if started {
        *guard = Some(AppState {
            _runtime: runtime,
            shutdown_tx: Some(shutdown_tx),
        });
    }
    started
}

/// Run the server on the current tokio runtime until `shutdown` fires (or is
/// dropped). It listens on `127.0.0.1:port` and keeps torrent data, the DHT
/// table and saved metadata in `download_dir`.
pub async fn serve(
    download_dir: String,
    port: u16,
    shutdown: oneshot::Receiver<()>,
) -> anyhow::Result<()> {
    let (ready_tx, _ready_rx) = oneshot::channel::<bool>();
    server::run(download_dir, port, shutdown, ready_tx).await
}

fn stop_server() {
    let mut guard = state().lock();
    if let Some(ref mut app) = *guard {
        if let Some(tx) = app.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
    *guard = None;
    log::info!("stream-server stopped");
}

// ---------------------------------------------------------------------------
// JNI entry points (Android)
// ---------------------------------------------------------------------------

#[cfg(target_os = "android")]
mod android_jni {
    use jni::objects::{JClass, JString};
    use jni::sys::{jboolean, jint, JNI_FALSE, JNI_TRUE};
    use jni::JNIEnv;

    #[no_mangle]
    pub extern "C" fn Java_com_rqbit_streamserver_StreamServer_start(
        mut env: JNIEnv,
        _class: JClass,
        download_dir: JString,
        port: jint,
    ) -> jboolean {
        let dir: String = match env.get_string(&download_dir) {
            Ok(s) => s.into(),
            Err(e) => {
                log::error!("get download_dir: {e:?}");
                return JNI_FALSE;
            }
        };

        if super::start_server(dir, port as u16) {
            JNI_TRUE
        } else {
            JNI_FALSE
        }
    }

    #[no_mangle]
    pub extern "C" fn Java_com_rqbit_streamserver_StreamServer_stop(_env: JNIEnv, _class: JClass) {
        super::stop_server();
    }

    /// Hands rustls-platform-verifier the app's Context. librqbit's HTTPS
    /// (trackers, .torrent downloads) verifies certificates through Android's
    /// trust store, and aborts the process if this hasn't run first. Called
    /// once, before start().
    #[no_mangle]
    pub extern "system" fn Java_com_rqbit_streamserver_StreamServer_initTls<'caller>(
        mut unowned_env: jni22::EnvUnowned<'caller>,
        _class: jni22::objects::JClass<'caller>,
        context: jni22::objects::JObject<'caller>,
    ) {
        unowned_env
            .with_env(|env| rustls_platform_verifier::android::init_with_env(env, context))
            .resolve::<jni22::errors::ThrowRuntimeExAndDefault>();
    }
}

// ---------------------------------------------------------------------------
// C entry points (dart:ffi — macOS, and any other non-JNI host)
// ---------------------------------------------------------------------------

/// Start the HTTP torrent streaming server.
///
/// `download_dir` must be a NUL-terminated UTF-8 path to a writable directory.
/// Returns `1` on success (or if already running), `0` on failure.
///
/// # Safety
/// `download_dir` must be a valid pointer to a NUL-terminated C string that
/// stays alive for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn stream_server_start(
    download_dir: *const std::os::raw::c_char,
    port: u16,
) -> u8 {
    if download_dir.is_null() {
        return 0;
    }

    let dir = match std::ffi::CStr::from_ptr(download_dir).to_str() {
        Ok(s) => s.to_owned(),
        Err(e) => {
            log::error!("download_dir is not valid UTF-8: {e:?}");
            return 0;
        }
    };

    start_server(dir, port) as u8
}

/// Stop the server and release its resources. Safe to call when not running.
#[no_mangle]
pub extern "C" fn stream_server_stop() {
    stop_server();
}
