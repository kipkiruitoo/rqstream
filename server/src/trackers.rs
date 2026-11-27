//! Trackers added to every torrent, from ngosang/trackerslist's "best" list:
//! a curated few that answer, rather than every tracker known. A magnet's own
//! trackers are kept as well.
//!
//! The list is cached in the download dir and refreshed in the background at
//! most daily, so startup never waits on the network. Without a cache, the
//! built-in copy below is used.

use std::collections::HashSet;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

const LIST_URL: &str =
    "https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_best.txt";
const CACHE_FILE: &str = ".trackers_best.txt";
const MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// trackers_best.txt as of 2026-11-08.
const BUILT_IN: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://open.tracker.cl:1337/announce",
    "udp://tracker.qu.ax:6969/announce",
    "udp://tracker.ducks.party:1984/announce",
    "udp://tracker.tryhackx.org:6969/announce",
    "udp://tracker.corpscorp.online:80/announce",
    "udp://explodie.org:6969/announce",
    "udp://tracker.nyaa.vc:6969/announce",
    "udp://retracker01-msk-virt.corbina.net:80/announce",
    "udp://tracker-udp.gbitt.info:80/announce",
    "http://tracker2.dler.org:80/announce",
    "udp://tracker.dler.org:6969/announce",
    "udp://tracker.gmi.gd:6969/announce",
    "http://tracker.dler.com:6969/announce",
    "http://tracker.renfei.net:8080/announce",
    "udp://tracker.farted.net:6969/announce",
];

fn cache_path(download_dir: &str) -> PathBuf {
    PathBuf::from(download_dir).join(CACHE_FILE)
}

fn parse(text: &str) -> HashSet<url::Url> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(|l| url::Url::parse(l).ok())
        .collect()
}

/// The cached list if there is one, otherwise the built-in copy.
pub fn load(download_dir: &str) -> HashSet<url::Url> {
    let cached = std::fs::read_to_string(cache_path(download_dir))
        .map(|t| parse(&t))
        .unwrap_or_default();
    if cached.len() >= 5 {
        return cached;
    }
    parse(&BUILT_IN.join("\n"))
}

/// Fetches a fresh list for the next start, if the cache is a day old.
pub fn refresh_in_background(download_dir: String) {
    tokio::spawn(async move {
        let path = cache_path(&download_dir);
        let fresh = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| SystemTime::now().duration_since(t).ok())
            .is_some_and(|age| age < MAX_AGE);
        if fresh {
            return;
        }
        let fetched = async {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .build()?;
            client.get(LIST_URL).send().await?.error_for_status()?.text().await
        }
        .await;
        match fetched {
            // A short or garbled answer mustn't replace a working list.
            Ok(text) if parse(&text).len() >= 5 => {
                if let Err(e) = std::fs::write(&path, text) {
                    log::warn!("saving tracker list: {e}");
                }
            }
            Ok(_) => log::warn!("tracker list looked wrong, keeping the old one"),
            Err(e) => log::warn!("fetching tracker list: {e}"),
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn built_in_list_parses() {
        assert_eq!(parse(&BUILT_IN.join("\n")).len(), BUILT_IN.len());
    }

    #[test]
    fn blank_lines_and_junk_are_skipped() {
        let list = parse("udp://a.example:1/announce\n\nnot a url\n# comment\n");
        assert_eq!(list.len(), 1);
    }

    #[test]
    fn a_missing_cache_falls_back_to_the_built_in_list() {
        assert_eq!(load("/nonexistent").len(), BUILT_IN.len());
    }
}
