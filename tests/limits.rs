use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use vikmav::{io::*, providers::osv::*, *};

struct Monitor {
    active: AtomicUsize,
    peak: AtomicUsize,
    starts: Mutex<Vec<tokio::time::Instant>>,
}
#[async_trait::async_trait]
impl Transport for Monitor {
    async fn send(&self, _: Request, _: usize) -> Result<Response, Error> {
        self.starts
            .lock()
            .unwrap()
            .push(tokio::time::Instant::now());
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(14)).await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        Ok(Response {
            status: 200,
            body: json!({"results":[{}]}).to_string().into_bytes(),
            retention: Retention::Caller,
            etag: None,
            retry_after: None,
        })
    }
}
fn queries() -> Vec<Query> {
    (0..8)
        .map(|i| Query {
            packages: [Package::new("Go", format!("pkg{i}"), "v1")].into(),
            projection: Projection::Ids,
        })
        .collect()
}
#[tokio::test]
async fn independent_queries_share_the_same_admission_budget() {
    let io = Arc::new(Monitor {
        active: 0.into(),
        peak: 0.into(),
        starts: Mutex::default(),
    });
    let s = Session::new(
        Osv,
        io.clone(),
        Limits {
            concurrency: 2,
            min_request_spacing: Duration::from_millis(2),
            ..Limits::default()
        },
    )
    .unwrap();
    let qs = queries();
    let results =
        futures::future::join_all(qs.iter().map(|q| s.execute(q, Policy::default()))).await;
    assert!(results.iter().all(Result::is_ok));
    assert!(io.peak.load(Ordering::SeqCst) <= 2);
    let starts = io.starts.lock().unwrap();
    assert_eq!(starts.len(), qs.len());
    assert!(starts.last().unwrap().duration_since(starts[0]) >= Duration::from_millis(14));
}
#[tokio::test]
async fn expired_and_oversize_facts_are_never_returned_as_cache_hits() {
    for bytes in [1, 4096] {
        let io = Arc::new(Monitor {
            active: 0.into(),
            peak: 0.into(),
            starts: Mutex::default(),
        });
        let s = Session::new(
            Osv,
            io.clone(),
            Limits {
                cache_payload_bytes: bytes,
                ..Limits::default()
            },
        )
        .unwrap();
        let q = queries().remove(0);
        let warm = Policy {
            max_cache_age: Duration::from_secs(60),
            ..Policy::default()
        };
        s.execute(&q, warm.clone()).await.unwrap();
        let next = s.execute(&q, warm).await.unwrap();
        assert_eq!(next.explain.cache_hits, usize::from(bytes > 1));
        let age = Policy {
            max_cache_age: Duration::from_millis(1),
            ..Policy::default()
        };
        tokio::time::sleep(Duration::from_millis(4)).await;
        assert_eq!(s.execute(&q, age).await.unwrap().explain.cache_hits, 0);
    }
}
