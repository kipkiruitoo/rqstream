//! `/audio-proxy` — fetch a remote audio/container stream with custom headers,
//! demux with Symphonia, decode to PCM, and stream back as WAV.
//!
//! Flow:
//!   POST /audio-proxy        → create a session (url + headers + hint) → { proxy_url }
//!   GET  /audio-proxy/:id    → stream decoded WAV

use std::{
    collections::HashMap,
    io::Cursor,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use axum::{
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use symphonia::core::{
    audio::SampleBuffer,
    codecs::DecoderOptions,
    errors::Error as SymphoniaError,
    formats::FormatOptions,
    io::{MediaSourceStream, MediaSourceStreamOptions},
    meta::MetadataOptions,
    probe::Hint,
};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Session store
// ---------------------------------------------------------------------------

const SESSION_TTL: Duration = Duration::from_secs(1800); // 30 min

#[derive(Clone)]
pub struct Session {
    pub url: String,
    /// Upstream HTTP headers (e.g. Referer, Authorization, Cookie …)
    pub headers: HashMap<String, String>,
    /// Optional container hint ("mkv", "mp4", "mp3" …).  Inferred from URL if absent.
    pub hint: Option<String>,
    created_at: Instant,
}

pub type Store = Arc<Mutex<HashMap<String, Session>>>;

pub fn new_store() -> Store {
    Arc::new(Mutex::new(HashMap::new()))
}

// ---------------------------------------------------------------------------
// Axum state wrapper
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct ProxyState {
    pub store: Store,
    pub port: u16,
}

// ---------------------------------------------------------------------------
// POST /audio-proxy
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
pub struct CreateBody {
    pub url: String,
    /// Headers the Rust server should forward to the upstream URL.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// Container extension hint — omit to auto-detect from the URL path.
    pub hint: Option<String>,
}

#[derive(Serialize)]
pub struct CreateResponse {
    pub session_id: String,
    /// Ready-to-use URL for ExoPlayer / just_audio.
    pub proxy_url: String,
}

pub async fn create(
    State(s): State<ProxyState>,
    Json(body): Json<CreateBody>,
) -> impl IntoResponse {
    // Evict stale sessions
    {
        let now = Instant::now();
        s.store
            .lock()
            .retain(|_, v| now.duration_since(v.created_at) < SESSION_TTL);
    }

    // Auto-detect format hint from URL path (before the query string)
    let hint = body.hint.or_else(|| {
        body.url
            .split('?')
            .next()
            .and_then(|path| path.rsplit('.').next())
            .filter(|ext| !ext.contains('/') && ext.len() <= 8)
            .map(|ext| ext.to_lowercase())
    });

    let id = Uuid::new_v4().to_string();
    s.store.lock().insert(
        id.clone(),
        Session {
            url: body.url,
            headers: body.headers,
            hint,
            created_at: Instant::now(),
        },
    );

    let proxy_url = format!("http://127.0.0.1:{}/audio-proxy/{}", s.port, id);
    Json(CreateResponse {
        session_id: id,
        proxy_url,
    })
}

// ---------------------------------------------------------------------------
// GET /audio-proxy/:id
// ---------------------------------------------------------------------------

pub async fn stream(
    State(s): State<ProxyState>,
    Path(id): Path<String>,
) -> Response {
    let session = match s.store.lock().get(&id).cloned() {
        Some(v) => v,
        None => {
            return (StatusCode::NOT_FOUND, "audio-proxy: session not found").into_response()
        }
    };

    // Build upstream request
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("http client: {e}"),
            )
                .into_response()
        }
    };

    let mut builder = client.get(&session.url);
    for (k, v) in &session.headers {
        builder = builder.header(k.as_str(), v.as_str());
    }

    let upstream = match builder.send().await {
        Ok(r) => r,
        Err(e) => {
            return (StatusCode::BAD_GATEWAY, format!("upstream fetch: {e}")).into_response()
        }
    };

    if !upstream.status().is_success() {
        return (
            StatusCode::BAD_GATEWAY,
            format!("upstream returned {}", upstream.status()),
        )
            .into_response();
    }

    let bytes = match upstream.bytes().await {
        Ok(b) => b,
        Err(e) => {
            return (StatusCode::BAD_GATEWAY, format!("upstream read: {e}")).into_response()
        }
    };

    // Pipe through Symphonia in a blocking thread → stream WAV chunks
    let hint = session.hint.clone();
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(256);

    tokio::task::spawn_blocking(move || {
        if let Err(e) = decode_to_wav(bytes.to_vec(), hint, &tx) {
            log::error!("audio-proxy decode: {e:#}");
        }
    });

    let mut headers = HeaderMap::new();
    headers.insert("Content-Type", HeaderValue::from_static("audio/x-wav"));
    headers.insert("Accept-Ranges", HeaderValue::from_static("none"));
    headers.insert("Cache-Control", HeaderValue::from_static("no-cache"));

    (
        StatusCode::OK,
        headers,
        Body::from_stream(ReceiverStream::new(rx)),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Symphonia: demux → decode → PCM → WAV chunks
// ---------------------------------------------------------------------------

fn decode_to_wav(
    data: Vec<u8>,
    hint_ext: Option<String>,
    tx: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
) -> Result<()> {
    let cursor = Cursor::new(data);
    let mut hint = Hint::new();
    if let Some(ext) = &hint_ext {
        hint.with_extension(ext.as_str());
    }

    let mss =
        MediaSourceStream::new(Box::new(cursor), MediaSourceStreamOptions::default());

    let probed = symphonia::default::get_probe()
        .format(
            &hint,
            mss,
            &FormatOptions::default(),
            &MetadataOptions::default(),
        )
        .context("symphonia: probe format")?;

    let mut format = probed.format;

    // Pick the first track whose codec Symphonia can decode.
    // This naturally skips EAC3/AC3/DTS (unsupported) and prefers AAC/MP3/FLAC.
    let codecs = symphonia::default::get_codecs();
    let track = format
        .tracks()
        .iter()
        .find(|t| {
            t.codec_params.codec != symphonia::core::codecs::CODEC_TYPE_NULL
                && codecs
                    .make(&t.codec_params, &DecoderOptions::default())
                    .is_ok()
        })
        .context("symphonia: no decodable audio track (EAC3/AC3/DTS not supported)")?;

    let sample_rate = track.codec_params.sample_rate.unwrap_or(48_000);
    let channels = track
        .codec_params
        .channels
        .map_or(2, |c| c.count() as u16)
        .clamp(1, 8);
    let track_id = track.id;

    let mut decoder = codecs.make(&track.codec_params, &DecoderOptions::default())?;

    // Streaming WAV header — size fields set to u32::MAX (unknown length).
    tx.blocking_send(Ok(Bytes::from(wav_header(
        sample_rate,
        channels,
        16,
    ))))
    .ok();

    let mut sample_buf: Option<SampleBuffer<i16>> = None;

    loop {
        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(SymphoniaError::IoError(e))
                if e.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                break
            }
            Err(SymphoniaError::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(e) => {
                log::warn!("audio-proxy: next_packet: {e}");
                break;
            }
        };

        if packet.track_id() != track_id {
            continue;
        }

        let decoded = match decoder.decode(&packet) {
            Ok(d) => d,
            Err(SymphoniaError::DecodeError(msg)) => {
                log::warn!("audio-proxy: decode error (skipping packet): {msg}");
                continue;
            }
            Err(e) => {
                log::warn!("audio-proxy: decode fatal: {e}");
                break;
            }
        };

        let spec = *decoded.spec();
        if sample_buf.is_none() {
            sample_buf = Some(SampleBuffer::new(decoded.capacity() as u64, spec));
        }
        let buf = sample_buf.as_mut().unwrap();
        buf.copy_interleaved_ref(decoded);

        // i16 samples → little-endian bytes for WAV PCM
        let le_bytes: Vec<u8> = buf
            .samples()
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();

        if tx
            .blocking_send(Ok(Bytes::from(le_bytes)))
            .is_err()
        {
            break; // client disconnected
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// WAV header helpers
// ---------------------------------------------------------------------------

/// Builds a 44-byte RIFF/WAV header.  Both the outer RIFF size and the `data`
/// chunk size are set to `u32::MAX` — the "streaming WAV" convention that tells
/// parsers the length is unknown.  ExoPlayer handles this correctly.
fn wav_header(sample_rate: u32, channels: u16, bits_per_sample: u16) -> Vec<u8> {
    let byte_rate = sample_rate * u32::from(channels) * u32::from(bits_per_sample) / 8;
    let block_align = channels * bits_per_sample / 8;

    let mut h = Vec::with_capacity(44);
    // RIFF chunk
    h.extend_from_slice(b"RIFF");
    h.extend_from_slice(&u32::MAX.to_le_bytes()); // total size unknown
    h.extend_from_slice(b"WAVE");
    // fmt sub-chunk
    h.extend_from_slice(b"fmt ");
    h.extend_from_slice(&16u32.to_le_bytes()); // sub-chunk size (PCM = 16)
    h.extend_from_slice(&1u16.to_le_bytes()); // PCM format
    h.extend_from_slice(&channels.to_le_bytes());
    h.extend_from_slice(&sample_rate.to_le_bytes());
    h.extend_from_slice(&byte_rate.to_le_bytes());
    h.extend_from_slice(&block_align.to_le_bytes());
    h.extend_from_slice(&bits_per_sample.to_le_bytes());
    // data sub-chunk
    h.extend_from_slice(b"data");
    h.extend_from_slice(&u32::MAX.to_le_bytes()); // data size unknown
    h
}
