//! Scoped validator bodies are only served after an origin 304. FIFO eviction bounds retained
//! payload bytes separately from parsed application facts.
use crate::io::Retention;
use reqwest::header::HeaderMap;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

#[derive(Clone)]
pub(crate) struct Entry {
    pub tag: String,
    pub body: Arc<[u8]>,
}
pub(crate) type Key = (String, &'static str);
#[derive(Default)]
pub(crate) struct Validators {
    values: BTreeMap<Key, (u64, Entry)>,
    sequence: u64,
    bytes: usize,
}
impl Validators {
    pub fn get(&self, k: &Key) -> Option<Entry> {
        self.values.get(k).map(|(_, v)| v.clone())
    }
    pub fn replace(&mut self, k: Key, entry: Option<Entry>, budget: usize) {
        if let Some((_, v)) = self.values.remove(&k) {
            self.bytes -= v.body.len()
        }
        let Some(entry) = entry else { return };
        if entry.body.len() > budget || entry.body.is_empty() {
            return;
        }
        while self.bytes > budget - entry.body.len() || self.values.len() >= 1024 {
            let Some(old) = self
                .values
                .iter()
                .min_by_key(|(_, v)| v.0)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            self.bytes -= self.values.remove(&old).unwrap().1.body.len();
        }
        self.bytes += entry.body.len();
        self.sequence = self.sequence.wrapping_add(1);
        self.values.insert(k, (self.sequence, entry));
    }
}
pub(crate) fn retention(headers: &HeaderMap) -> Retention {
    let mut seconds = None;
    for h in headers.get_all("cache-control") {
        let Ok(s) = h.to_str() else {
            return Retention::Never;
        };
        for directive in s.split(',') {
            let mut parts = directive.trim().splitn(2, '=');
            match parts.next().unwrap().trim().to_ascii_lowercase().as_str() {
                "no-store" => return Retention::Never,
                "no-cache" => seconds = Some(0),
                "max-age" => {
                    let n = parts
                        .next()
                        .unwrap_or("")
                        .trim()
                        .trim_matches('"')
                        .parse::<u64>()
                        .unwrap_or(0);
                    seconds = Some(seconds.map_or(n, |v: u64| v.min(n)))
                }
                _ => {}
            }
        }
    }
    for h in headers.get_all("vary") {
        if h.to_str().unwrap_or("*").split(',').any(|s| {
            !matches!(
                s.trim().to_ascii_lowercase().as_str(),
                "accept" | "accept-encoding"
            )
        }) {
            return Retention::Never;
        }
    }
    let age = headers
        .get("age")
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(u64::MAX)
        })
        .unwrap_or(0);
    seconds.map_or(Retention::Caller, |v| {
        Retention::AtMost(Duration::from_secs(v.saturating_sub(age)))
    })
}
