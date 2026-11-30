use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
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
type Action = Box<dyn Fn(Request) -> Response + Send + Sync>;
struct Fake {
    action: Action,
    calls: AtomicUsize,
    lag: Duration,
}
impl Fake {
    fn new(action: impl Fn(Request) -> Response + Send + Sync + 'static) -> Self {
        Self {
            action: Box::new(action),
            calls: 0.into(),
            lag: Duration::ZERO,
        }
    }
}
#[async_trait::async_trait]
impl Transport for Fake {
    async fn send(&self, r: Request, _: usize) -> Result<Response, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.lag).await;
        Ok((self.action)(r))
    }
}
fn ok(v: Value) -> Response {
    Response {
        status: 200,
        body: serde_json::to_vec(&v).unwrap(),
        retry_after: None,
        etag: None,
        retention: Retention::Caller,
    }
}
fn query(names: &[&str], p: Projection) -> Query {
    Query {
        projection: p,
        packages: names.iter().map(|n| Package::new("Go", *n, "v1")).collect(),
    }
}
fn doc(id: &str) -> Value {
    json!({"id":id,"modified":"2025-03-02T01:02:03.123456789Z","details":"body"})
}
fn session(fake: Fake) -> (Arc<Fake>, Session<Osv>) {
    let io = Arc::new(fake);
    (
        io.clone(),
        Session::new(Osv, io, Limits::default()).unwrap(),
    )
}
fn reuse() -> Policy {
    Policy {
        max_cache_age: Duration::from_secs(10),
        ..Policy::default()
    }
}
#[tokio::test]
async fn empty_page_continues_only_its_item() {
    let (io, s) = session(Fake::new(|r| {
        let body = r.json.unwrap();
        let qs = body["queries"].as_array().unwrap();
        if qs.len() == 2 {
            ok(json!({"results":[{"next_page_token":"p"},{}]}))
        } else {
            assert_eq!(qs[0]["package"]["name"], "a");
            assert_eq!(qs[0]["page_token"], "p");
            ok(json!({"results":[{"vulns":[doc("A")]}]}))
        }
    }));
    let q = query(&["a", "b"], Projection::Ids);
    let a = s.execute(&q, reuse()).await.unwrap();
    assert_eq!(a.value.matches[&Package::new("Go", "a", "v1")], ["A"]);
    assert_eq!(a.explain.steps[0].io.requests, 2);
    assert!(
        s.execute(&q, reuse())
            .await
            .unwrap()
            .explain
            .steps
            .is_empty()
    );
    assert_eq!(io.calls.load(Ordering::SeqCst), 2)
}
#[tokio::test]
async fn repeat_token_or_truncated_batch_is_error() {
    for value in [
        json!({"results":[{"next_page_token":"loop"}]}),
        json!({"results":[]}),
        json!({"results":[{"vulns":null}]}),
    ] {
        let (_, s) = session(Fake::new(move |_| ok(value.clone())));
        assert!(matches!(
            s.execute(&query(&["a"], Projection::Ids), reuse()).await,
            Err(Error::Protocol(_))
        ))
    }
}
#[tokio::test]
async fn full_package_follows_pages() {
    let (_, s) = session(Fake::new(|r| {
        if r.json.unwrap().get("page_token").is_none() {
            ok(json!({"next_page_token":"p","vulns":[doc("A")]}))
        } else {
            ok(json!({"vulns":[doc("B")]}))
        }
    }));
    let a = s
        .execute(&query(&["a"], Projection::Full), reuse())
        .await
        .unwrap();
    assert_eq!(a.value.documents.len(), 2);
    assert_eq!(a.explain.steps[0].io.requests, 2)
}
#[tokio::test]
async fn snapshot_fails_before_io_and_mutation_discards_staged_results() {
    let (io, s) = session(Fake::new(|r| match r.url.path() {
        "/v1/querybatch" => ok(json!({"results":[{"vulns":[doc("A"),doc("B")]},{}]})),
        "/v1/query" => ok(json!({"vulns":[doc("A")]})),
        _ => unreachable!(),
    }));
    let q = query(&["foo", "bar"], Projection::Full);
    assert!(matches!(
        s.execute(
            &q,
            Policy {
                consistency: Consistency::AtomicSnapshot,
                ..reuse()
            }
        )
        .await,
        Err(Error::SnapshotUnavailable)
    ));
    assert_eq!(io.calls.load(Ordering::SeqCst), 0);
    for _ in 0..2 {
        assert!(matches!(
            s.execute(&q, reuse()).await,
            Err(Error::Changed(_))
        ))
    }
    assert_eq!(io.calls.load(Ordering::SeqCst), 4)
}
#[tokio::test]
async fn deadlines_cancel_singleflight_leader_without_poisoning_other_callers() {
    let mut fake = Fake::new(|_| ok(json!({"results":[{}]})));
    fake.lag = Duration::from_millis(55);
    let (io, s) = session(fake);
    let q = query(&["a"], Projection::Ids);
    let (early, long) = tokio::join!(
        s.execute(
            &q,
            Policy {
                timeout: Duration::from_millis(15),
                ..reuse()
            }
        ),
        s.execute(&q, reuse())
    );
    assert!(matches!(early, Err(Error::Deadline)));
    assert!(long.is_ok());
    assert_eq!(io.calls.load(Ordering::SeqCst), 2);
    let (a, b) = tokio::join!(
        s.execute(&q, Policy::default()),
        s.execute(&q, Policy::default())
    );
    assert_ne!(
        a.unwrap().explain.steps[0].shared_inflight,
        b.unwrap().explain.steps[0].shared_inflight
    );
    assert_eq!(io.calls.load(Ordering::SeqCst), 3)
}
#[tokio::test]
async fn rate_limit_is_shared_and_sessions_are_isolated() {
    let (io, s) = session(Fake::new(|_| Response {
        status: 429,
        body: vec![],
        retry_after: Some(Duration::from_secs(20)),
        etag: None,
        retention: Retention::Caller,
    }));
    for _ in 0..2 {
        assert!(matches!(
            s.execute(&query(&["a"], Projection::Ids), reuse()).await,
            Err(Error::RateLimited(_))
        ))
    }
    assert_eq!(io.calls.load(Ordering::SeqCst), 1);
    let (_, other) = session(Fake::new(|_| ok(json!({"results":[{}]}))));
    assert!(
        other
            .execute(&query(&["a"], Projection::Ids), reuse())
            .await
            .is_ok()
    )
}
#[tokio::test]
async fn partial_cache_accounts_for_overfetch() {
    let big = "x".repeat(90000);
    let (io, s) = session(Fake::new(move |r| match r.url.path() {
        "/v1/querybatch" => ok(json!({"results":[{"vulns":[doc("A"),doc("B"),doc("C")]}]})),
        "/v1/query" => {
            let mut a = doc("A");
            a["details"] = json!(big);
            ok(json!({"vulns":[a]}))
        }
        "/v1/vulns/B" => ok(doc("B")),
        "/v1/vulns/C" => ok(doc("C")),
        _ => unreachable!(),
    }));
    s.execute(&query(&["a"], Projection::Full), reuse())
        .await
        .unwrap();
    let a = s
        .execute(&query(&["a", "b"], Projection::Full), reuse())
        .await
        .unwrap();
    assert!(a.explain.steps.iter().any(|s| s.operation == "advisory B"));
    assert_eq!(io.calls.load(Ordering::SeqCst), 4)
}
#[tokio::test]
async fn pypi_ambiguous_index_falls_back_to_validated_release() {
    let paths = Arc::new(Mutex::new(Vec::new()));
    let seen = paths.clone();
    let io = Fake::new(move |r| {
        let p = r.url.path();
        seen.lock().unwrap().push(p.to_string());
        if p.starts_with("/simple") {
            ok(
                json!({"name":"a","meta":{"api-version":"1.4"},"versions":["1","2"],"files":[{"filename":"opaque.egg"}]}),
            )
        } else {
            let v = p.split('/').nth(3).unwrap();
            ok(json!({"info":{"name":"a","version":v},"urls":[]}))
        }
    });
    let s = Session::new(Pypi::default(), Arc::new(io), Limits::default()).unwrap();
    let q: BTreeSet<_> = ["1", "2"].map(|v| Release::new("A", v).unwrap()).into();
    let a = s
        .execute(
            &q,
            Policy {
                weights: Weights {
                    request: 1,
                    byte: 0,
                    unit: 0,
                },
                ..reuse()
            },
        )
        .await
        .unwrap();
    assert_eq!(a.value.len(), 2);
    assert_eq!(a.explain.steps[0].outcome, "fallback");
    assert_eq!(paths.lock().unwrap().len(), 3)
}

#[tokio::test]
async fn document_revision_guard_uses_the_common_provider_precision() {
    let (_, s) = session(Fake::new(|r| {
        if r.url.path() == "/v1/querybatch" {
            ok(
                json!({"results":[{"vulns":[{"id":"A","modified":"2025-03-02T01:02:03.123456Z"}]},{}]}),
            )
        } else {
            ok(doc("A"))
        }
    }));
    assert_eq!(
        s.execute(&query(&["a", "b"], Projection::Full), reuse())
            .await
            .unwrap()
            .value
            .documents
            .len(),
        1
    );
    let (_, s) = session(Fake::new(|r| {
        if r.url.path() == "/v1/querybatch" {
            ok(json!({"results":[{"vulns":[{"id":"A","modified":"2020-01-01T00:00:00Z"}]},{}]}))
        } else {
            ok(doc("A"))
        }
    }));
    assert!(matches!(
        s.execute(&query(&["a", "b"], Projection::Full), reuse())
            .await,
        Err(Error::Changed(_))
    ));
}

#[tokio::test]
async fn partial_status_or_provider_error_cannot_establish_empty_membership() {
    for status in [200, 206] {
        let (_, s) = session(Fake::new(move |_| {
            let mut r = ok(if status == 200 {
                json!({"results":[{"error":"incomplete"}]})
            } else {
                json!({"results":[{}]})
            });
            r.status = status;
            r
        }));
        assert!(
            s.execute(&query(&["a"], Projection::Ids), reuse())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn tight_deadline_can_change_the_access_path_under_request_spacing() {
    let query: BTreeSet<_> = ["1", "2"].map(|v| Release::new("a", v).unwrap()).into();
    for (spacing, expected_calls) in [(Duration::ZERO, 2), (Duration::from_secs(2), 1)] {
        let origin = Fake::new(|r| {
            let file = |v: &str| {
                json!({
                    "filename": format!("a-{v}.tar.gz"),
                    "digests": {"sha256":"a".repeat(64)}, "hashes": {"sha256":"a".repeat(64)},
                    "yanked": false
                })
            };
            if r.url.path() == "/simple/a/" {
                ok(json!({"name":"a", "meta":{"api-version":"1.1"},
                    "versions":["1","2"], "files":[file("1"),file("2")]}))
            } else {
                let version = r.url.path().split('/').nth(3).unwrap();
                ok(json!({"info":{"name":"a", "version":version}, "urls":[file(version)]}))
            }
        });
        let session = Session::new(
            Pypi::default(),
            Arc::new(origin),
            Limits {
                min_request_spacing: spacing,
                ..Limits::default()
            },
        )
        .unwrap();
        let result = session
            .execute(
                &query,
                Policy {
                    weights: Weights {
                        request: 0,
                        byte: 1,
                        unit: 0,
                    },
                    timeout: Duration::from_millis(300),
                    ..Policy::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.explain.steps.len(), expected_calls);
        assert_eq!(
            result.explain.steps[0].deadline_adjusted,
            !spacing.is_zero()
        );
        for (release, files) in result.value {
            assert_eq!(files[0].filename, format!("a-{}.tar.gz", release.version()));
        }
    }
}
