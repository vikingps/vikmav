//! Async transport boundary. A session owns one authority and one shared concurrency budget.
use crate::{
    Error,
    validators::{self, Entry, Validators},
};
use async_trait::async_trait;
use futures::StreamExt;
use reqwest::Url;
use serde::Serialize;
use serde_json::Value;
use std::{
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{sync::Semaphore, time::Instant};

#[derive(Debug, Clone)]
pub struct Request {
    pub url: Url,
    pub json: Option<Value>,
    pub accept: &'static str,
    pub if_none_match: Option<String>,
}
#[derive(Debug, Clone, Copy)]
pub enum Retention {
    Never,
    AtMost(Duration),
    Caller,
}
#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub body: Vec<u8>,
    pub retry_after: Option<Duration>,
    pub etag: Option<String>,
    pub retention: Retention,
}
/// Implementations must perform a single read, respect the body limit and release resources on drop.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn send(&self, request: Request, limit: usize) -> Result<Response, Error>;
}
pub struct Http(reqwest::Client);
impl Http {
    pub fn new() -> Result<Self, Error> {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .user_agent(concat!("vikmav/", env!("CARGO_PKG_VERSION")))
            .build()
            .map(Self)
            .map_err(network)
    }
}
fn network(e: reqwest::Error) -> Error {
    Error::Transport(e.without_url().to_string())
}
#[async_trait]
impl Transport for Http {
    async fn send(&self, r: Request, limit: usize) -> Result<Response, Error> {
        let builder = match r.json {
            Some(v) => self
                .0
                .post(r.url)
                .header("Content-Type", "application/json")
                .body(v.to_string()),
            None => self.0.get(r.url),
        };
        let builder = if let Some(tag) = r.if_none_match {
            builder.header("If-None-Match", tag)
        } else {
            builder
        };
        let response = builder
            .header("Accept", r.accept)
            .send()
            .await
            .map_err(network)?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get("Retry-After")
            .and_then(|h| h.to_str().ok())
            .and_then(|s| {
                s.parse::<u64>().ok().map(Duration::from_secs).or_else(|| {
                    httpdate::parse_http_date(s)
                        .ok()
                        .map(|t| t.duration_since(SystemTime::now()).unwrap_or_default())
                })
            });
        let retention = validators::retention(response.headers());
        let etag = response
            .headers()
            .get("etag")
            .and_then(|s| s.to_str().ok())
            .map(String::from);
        let mut body = Vec::new();
        if status == 200 {
            let mut stream = response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(network)?;
                if chunk.len() > limit - body.len() {
                    return Err(Error::Limit("response bytes"));
                }
                body.extend_from_slice(&chunk);
            }
        }
        Ok(Response {
            status,
            body,
            retry_after,
            etag,
            retention,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct Metrics {
    pub requests: u64,
    pub sent_body_bytes: u64,
    pub received_body_bytes: u64,
    pub revalidated: u64,
}
pub(crate) struct Access {
    pub transport: Arc<dyn Transport>,
    pub permits: Semaphore,
    pub max_body: usize,
    pub validator_bytes: usize,
    pub validators: Mutex<Validators>,
    pub max_pages: usize,
    pub interval: Duration,
    pub next: Mutex<Instant>,
    pub blocked: Mutex<Option<Instant>>,
}
/// Metered I/O for one physical operation. Each page consumes admission and request budget.
pub struct Reader<'a> {
    pub(crate) access: &'a Access,
    pub(crate) metrics: Metrics,
    pub(crate) expires: Option<Instant>,
}
impl Reader<'_> {
    pub async fn json(&mut self, mut request: Request) -> Result<Value, Error> {
        let a = self.access;
        if self.metrics.requests >= a.max_pages as u64 {
            return Err(Error::Limit("pages per operation"));
        }
        let _permit = a
            .permits
            .acquire()
            .await
            .map_err(|_| Error::Transport("closed".into()))?;
        loop {
            let now = Instant::now();
            if let Some(end) = *a.blocked.lock().unwrap()
                && end > now
            {
                return Err(Error::RateLimited(end - now));
            }
            let wake = {
                let mut next = a.next.lock().unwrap();
                if *next <= now {
                    *next = now
                        .checked_add(a.interval)
                        .ok_or_else(|| Error::Invalid("request spacing too large".into()))?;
                    None
                } else {
                    Some(*next)
                }
            };
            match wake {
                Some(t) => tokio::time::sleep_until(t).await,
                None => break,
            }
        }
        self.metrics.requests += 1;
        self.metrics.sent_body_bytes +=
            request.json.as_ref().map_or(0, |v| v.to_string().len()) as u64;
        let key = (a.validator_bytes > 0 && request.json.is_none())
            .then(|| (request.url.to_string(), request.accept));
        let saved = key
            .as_ref()
            .and_then(|k| a.validators.lock().unwrap().get(k));
        request.if_none_match = saved.as_ref().map(|v| v.tag.clone());
        let r = a.transport.send(request, a.max_body).await?;
        self.metrics.received_body_bytes += r.body.len() as u64;
        if r.status == 429 || (r.status == 503 && r.retry_after.is_some()) {
            let d = r.retry_after.unwrap_or(Duration::from_secs(1));
            let until = Instant::now()
                .checked_add(d)
                .ok_or(Error::Protocol("invalid Retry-After".into()))?;
            let mut blocked = a.blocked.lock().unwrap();
            *blocked = Some(blocked.map_or(until, |t| t.max(until)));
            return Err(Error::RateLimited(d));
        }
        let now = Instant::now();
        let expires = match r.retention {
            Retention::Never => Some(now),
            Retention::AtMost(d) => now.checked_add(d),
            Retention::Caller => None,
        };
        if let Some(t) = expires {
            self.expires = Some(self.expires.map_or(t, |v| v.min(t)));
        }
        if r.status == 304 {
            let previous = saved.ok_or_else(|| Error::Protocol("unsolicited 304".into()))?;
            if r.etag.as_ref().is_some_and(|tag| {
                tag.trim_start_matches("W/") != previous.tag.trim_start_matches("W/")
            }) {
                return Err(Error::Protocol("304 validator mismatch".into()));
            }
            if let Some(key) = key
                && matches!(r.retention, Retention::Never)
            {
                a.validators
                    .lock()
                    .unwrap()
                    .replace(key, None, a.validator_bytes)
            }
            // A 304 may omit the original max-age or no-cache directive. Require validation again.
            self.expires = Some(now);
            self.metrics.revalidated += 1;
            return serde_json::from_slice(&previous.body)
                .map_err(|e| Error::Protocol(e.to_string()));
        }
        if r.status != 200 {
            return Err(Error::Http(r.status));
        }
        if r.body.len() > a.max_body {
            return Err(Error::Limit("response bytes"));
        }
        let parsed = serde_json::from_slice(&r.body).map_err(|e| Error::Protocol(e.to_string()))?;
        if let Some(key) = key {
            let entry = r
                .etag
                .filter(|_| {
                    !matches!(r.retention, Retention::Never) && r.body.len() <= a.validator_bytes
                })
                .map(|tag| Entry {
                    tag,
                    body: r.body.into(),
                });
            a.validators
                .lock()
                .unwrap()
                .replace(key, entry, a.validator_bytes)
        }
        Ok(parsed)
    }
}
