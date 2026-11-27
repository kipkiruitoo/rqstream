//! Run the stream server from a terminal, without an app around it.
//!
//!     rqstream [--dir PATH] [--port PORT]
//!
//! Then, for example:
//!
//!     curl -s localhost:11470/torrents -d '{"magnet_uri":"magnet:?xt=..."}' \
//!          -H 'content-type: application/json'
//!     mpv "$(…stream_url from the reply…)"

use std::process::ExitCode;

const DEFAULT_PORT: u16 = 11470;

fn usage() -> ExitCode {
    eprintln!("usage: rqstream [--dir PATH] [--port PORT]");
    eprintln!();
    eprintln!("  --dir   where torrent data and state are kept (default: ./rqstream-data)");
    eprintln!("  --port  HTTP port on 127.0.0.1 (default: {DEFAULT_PORT})");
    ExitCode::from(2)
}

fn main() -> ExitCode {
    let mut dir = String::from("rqstream-data");
    let mut port = DEFAULT_PORT;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" => match args.next() {
                Some(v) => dir = v,
                None => return usage(),
            },
            "--port" => match args.next().and_then(|v| v.parse().ok()) {
                Some(v) => port = v,
                None => return usage(),
            },
            "-h" | "--help" => {
                usage();
                return ExitCode::SUCCESS;
            }
            _ => return usage(),
        }
    }

    stream_server::init_logging();

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("rqstream: tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    let result = runtime.block_on(async move {
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = shutdown_tx.send(());
        });
        stream_server::serve(dir, port, shutdown_rx).await
    });

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rqstream: {e:#}");
            ExitCode::FAILURE
        }
    }
}
