use serde_json::json;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use vikmav::{
    io::*,
    providers::pypi::{Pypi, Release},
    *,
};
struct Origin {
    tags: Mutex<Vec<Option<String>>>,
    mode: Retention,
}
#[async_trait::async_trait]
impl Transport for Origin {
    async fn send(&self, r: Request, _: usize) -> Result<Response, Error> {
        self.tags.lock().unwrap().push(r.if_none_match.clone());
        let cached = r.if_none_match.is_some();
        Ok(Response {
            status: if cached { 304 } else { 200 },
            body: if cached {
                vec![]
            } else {
                json!({
            "info":{"name":"test","version":"1.0"},"urls":[]})
                .to_string()
                .into_bytes()
            },
            etag: Some("\"original\"".into()),
            retry_after: None,
            retention: self.mode,
        })
    }
}
fn q() -> BTreeSet<Release> {
    [Release::new("test", "1.0").unwrap()].into()
}
#[tokio::test]
async fn revalidate_304_has_zero_body_and_remains_scoped() {
    let io = Arc::new(Origin {
        tags: Mutex::new(vec![]),
        mode: Retention::AtMost(Duration::ZERO),
    });
    let a = Session::new(Pypi::default(), io.clone(), Limits::default()).unwrap();
    let b = Session::new(Pypi::default(), io.clone(), Limits::default()).unwrap();
    let settings = Policy {
        max_cache_age: Duration::from_secs(60),
        ..Policy::default()
    };
    for (s, expected) in [(&a, false), (&a, true), (&a, true), (&b, false)] {
        let x = s.execute(&q(), settings.clone()).await.unwrap();
        assert_eq!(x.explain.cache_hits, 0);
        assert_eq!(x.explain.steps[0].io.revalidated, u64::from(expected));
        assert_eq!(x.explain.steps[0].io.received_body_bytes == 0, expected);
        // A 304 saved transfer on this call. The next plan should still price the full response.
        assert!(x.explain.steps[0].estimated.bytes > 0);
    }
    assert_eq!(io.tags.lock().unwrap().len(), 4);
}
#[tokio::test]
async fn no_store_disables_both_caches() {
    let io = Arc::new(Origin {
        tags: Mutex::new(vec![]),
        mode: Retention::Never,
    });
    let s = Session::new(Pypi::default(), io.clone(), Limits::default()).unwrap();
    for _ in 0..2 {
        let x = s
            .execute(
                &q(),
                Policy {
                    max_cache_age: Duration::from_secs(60),
                    ..Policy::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(x.explain.cache_hits, 0);
    }
    assert_eq!(*io.tags.lock().unwrap(), vec![None, None]);
}
#[tokio::test]
async fn validators_larger_than_budget_are_not_retained() {
    let io = Arc::new(Origin {
        tags: Mutex::new(vec![]),
        mode: Retention::Caller,
    });
    let s = Session::new(
        Pypi::default(),
        io.clone(),
        Limits {
            validator_bytes: 1,
            ..Limits::default()
        },
    )
    .unwrap();
    for _ in 0..2 {
        s.execute(&q(), Policy::default()).await.unwrap();
    }
    assert_eq!(*io.tags.lock().unwrap(), vec![None, None]);
}
