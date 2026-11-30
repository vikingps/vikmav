//! JSON-lines driver. Loopback redirection exists only in this benchmark binary.
mod baseline;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    io::{self as stdio, BufRead},
    sync::Arc,
    time::Duration,
};
use vikmav::{
    io::*,
    planner::Weights,
    providers::{
        osv::*,
        pypi::{Pypi, Release},
    },
    *,
};

struct Loopback(Http, u16);
#[async_trait::async_trait]
impl Transport for Loopback {
    async fn send(&self, mut r: Request, limit: usize) -> Result<Response, Error> {
        r.url.set_scheme("http").unwrap();
        r.url.set_host(Some("127.0.0.1")).unwrap();
        r.url.set_port(Some(self.1)).unwrap();
        self.0.send(r, limit).await
    }
}
#[derive(Deserialize)]
struct Task {
    provider: String,
    keys: Vec<(String, String)>,
    #[serde(default)]
    cached: bool,
    #[serde(default)]
    bytes_only: bool,
    #[serde(default)]
    ids: bool,
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let http = Http::new()?;
    let t: Arc<dyn Transport> = match std::env::args().nth(1).as_deref() {
        Some("live") => Arc::new(http),
        Some(port) => Arc::new(Loopback(http, port.parse()?)),
        None => return Err("expected loopback port or live".into()),
    };
    let limit = Limits {
        concurrency: 3,
        ..Limits::default()
    };
    let mode = std::env::args().nth(2).unwrap_or_else(|| "planned".into());
    assert!(["planned", "ordered", "id", "optimistic-index", "spaced"].contains(&mode.as_str()));
    let learning_trial = mode == "optimistic-index";
    let spacing_trial = mode == "spaced";
    let osv = Session::new(baseline::Compared(mode), t.clone(), limit.clone())?;
    let mut provider = Pypi::default();
    let mut pypi_limits = limit;
    if learning_trial {
        // Deliberately optimistic project-index estimate. Isolate cost learning from 304s.
        provider.project_bytes = 1;
        pypi_limits.validator_bytes = 0;
    }
    if spacing_trial {
        pypi_limits.min_request_spacing = Duration::from_millis(300);
    }
    let pypi = Session::new(provider, t, pypi_limits)?;
    for line in stdio::stdin().lock().lines() {
        let task: Task = serde_json::from_str(&line?)?;
        let policy = Policy {
            timeout: if spacing_trial {
                Duration::from_millis(850)
            } else {
                Policy::default().timeout
            },
            max_cache_age: if task.cached {
                Duration::from_secs(3600)
            } else {
                Duration::ZERO
            },
            weights: if task.bytes_only {
                Weights {
                    request: 0,
                    byte: 1,
                    unit: 0,
                }
            } else {
                Weights::default()
            },
            ..Policy::default()
        };
        let (result, explain) = match task.provider.as_str() {
            "osv" => {
                let q = Query {
                    packages: task
                        .keys
                        .into_iter()
                        .map(|(n, v)| Package::new("Go", n, v))
                        .collect(),
                    projection: if task.ids {
                        Projection::Ids
                    } else {
                        Projection::Full
                    },
                };
                let a = osv.execute(&q, policy).await?;
                let m: serde_json::Map<_, _> = a
                    .value
                    .matches
                    .into_iter()
                    .map(|(p, ids)| (format!("{}@{}", p.name, p.version), json!(ids)))
                    .collect();
                (
                    json!({"matches":m,"documents":a.value.documents}),
                    a.explain,
                )
            }
            "pypi" => {
                let q = task
                    .keys
                    .into_iter()
                    .map(|(n, v)| Release::new(&n, &v))
                    .collect::<Result<BTreeSet<_>, _>>()?;
                let a = pypi.execute(&q, policy).await?;
                let m: serde_json::Map<_, _> = a
                    .value
                    .into_iter()
                    .map(|(r, files)| (format!("{}@{}", r.project(), r.version()), json!(files)))
                    .collect();
                (Value::Object(m), a.explain)
            }
            _ => return Err("unknown provider".into()),
        };
        println!("{}", json!({"result":result,"explain":explain}));
    }
    Ok(())
}
