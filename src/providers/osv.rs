//! OSV matches exact ecosystem/name/version triples. The API guarantees querybatch order.
//! Per-item page tokens are independent. Full hydration validates membership and the provider's
//! advertised revision at microsecond resolution. Reads can observe different source instants.
use super::request;
use crate::{
    Demand, Error, Facts, Provider,
    io::Reader,
    planner::{Estimate, Path},
};
use chrono::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
const BASE: &str = "https://api.osv.dev/v1/";
const JSON: &str = "application/json";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Package {
    pub ecosystem: String,
    pub name: String,
    pub version: String,
}
impl Package {
    pub fn new(
        ecosystem: impl Into<String>,
        name: impl Into<String>,
        version: impl Into<String>,
    ) -> Self {
        Self {
            ecosystem: ecosystem.into(),
            name: name.into(),
            version: version.into(),
        }
    }
    fn query(&self, token: Option<&String>) -> Value {
        let mut v =
            json!({"package":{"ecosystem":self.ecosystem,"name":self.name},"version":self.version});
        if let Some(t) = token {
            v["page_token"] = json!(t)
        }
        v
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Projection {
    Ids,
    Full,
}
pub struct Query {
    pub packages: BTreeSet<Package>,
    pub projection: Projection,
}
/// Documents occur once per ID even when they affect several requested packages.
#[derive(Debug)]
pub struct Advisories {
    pub matches: BTreeMap<Package, Vec<String>>,
    pub documents: BTreeMap<String, Arc<Value>>,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Revision {
    pub id: String,
    pub micros: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Key {
    Matches(Package),
    Document(Revision),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fact {
    Matches(BTreeSet<Revision>),
    Document(Arc<Value>, usize),
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Operation {
    Batch(Vec<Package>),
    Package(Package, Option<BTreeSet<Revision>>),
    Document(Revision),
}
#[derive(Default)]
pub struct Osv;
type Store = Facts<Key, Fact>;
fn protocol(s: &str) -> Error {
    Error::Protocol(s.into())
}
fn revision(v: &Value) -> Result<Revision, Error> {
    let id = v["id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| protocol("missing advisory ID"))?;
    let modified = v["modified"]
        .as_str()
        .ok_or_else(|| protocol("missing advisory revision"))?;
    let dt = DateTime::parse_from_rfc3339(modified)
        .map_err(|_| protocol("invalid advisory revision"))?;
    Ok(Revision {
        id: id.into(),
        micros: dt.timestamp_micros(),
    })
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    #[serde(default)]
    vulns: Vec<Value>,
    next_page_token: Option<String>,
}
fn decode<T: serde::de::DeserializeOwned>(v: Value) -> Result<T, Error> {
    if !v.is_object() {
        return Err(protocol("expected an OSV object"));
    }
    serde_json::from_value(v).map_err(|e| Error::Protocol(e.to_string()))
}
fn insert_ref(refs: &mut BTreeMap<String, Revision>, r: Revision) -> Result<(), Error> {
    if let Some(old) = refs.insert(r.id.clone(), r.clone())
        && old != r
    {
        return Err(Error::Changed(r.id));
    }
    Ok(())
}
fn next(token: Option<String>, seen: &mut BTreeSet<String>) -> Result<Option<String>, Error> {
    if let Some(t) = token.filter(|s| !s.is_empty()) {
        if !seen.insert(t.clone()) {
            return Err(protocol("repeated continuation token"));
        }
        Ok(Some(t))
    } else {
        Ok(None)
    }
}
fn new_doc(v: Value) -> Arc<Fact> {
    let size = v.to_string().len();
    Arc::new(Fact::Document(Arc::new(v), size))
}
#[async_trait::async_trait]
impl Provider for Osv {
    type Query = Query;
    type Answer = Advisories;
    type Key = Key;
    type Value = Fact;
    type Op = Operation;
    fn demand(&self, q: &Query, f: &Store) -> Result<Demand<Key, Advisories>, Error> {
        let mut need = BTreeSet::new();
        for p in &q.packages {
            if [&p.ecosystem, &p.name, &p.version]
                .iter()
                .any(|s| s.trim().is_empty())
            {
                return Err(Error::Invalid("empty OSV package field".into()));
            }
            if !f.contains_key(&Key::Matches(p.clone())) {
                need.insert(Key::Matches(p.clone()));
            }
        }
        if !need.is_empty() {
            return Ok(Demand::Need(need));
        }
        let mut matches = BTreeMap::new();
        let mut documents = BTreeMap::new();
        let mut revisions = BTreeMap::new();
        for p in &q.packages {
            let Fact::Matches(refs) = &*f[&Key::Matches(p.clone())] else {
                return Err(protocol("unexpected membership type"));
            };
            matches.insert(p.clone(), refs.iter().map(|r| r.id.clone()).collect());
            if q.projection == Projection::Full {
                for r in refs {
                    insert_ref(&mut revisions, r.clone())?;
                    let k = Key::Document(r.clone());
                    match f.get(&k).map(AsRef::as_ref) {
                        Some(Fact::Document(d, _)) => {
                            documents.insert(r.id.clone(), d.clone());
                        }
                        Some(_) => return Err(protocol("unexpected document type")),
                        None => {
                            need.insert(k);
                        }
                    }
                }
            }
        }
        if need.is_empty() {
            Ok(Demand::Ready(Advisories { matches, documents }))
        } else {
            Ok(Demand::Need(need))
        }
    }
    fn paths(&self, q: &Query, need: &BTreeSet<Key>, known: &Store) -> Vec<Path<Key, Operation>> {
        let mut paths = Vec::new();
        let estimate = |bytes| Estimate {
            requests: 1,
            bytes,
            units: None,
        };
        let packages: Vec<_> = need
            .iter()
            .filter_map(|k| {
                if let Key::Matches(p) = k {
                    Some(p.clone())
                } else {
                    None
                }
            })
            .collect();
        if !packages.is_empty() {
            for chunk in packages.chunks(1000) {
                let op = if q.packages.len() == 1 && q.projection == Projection::Full {
                    Operation::Package(chunk[0].clone(), None)
                } else {
                    Operation::Batch(chunk.to_vec())
                };
                paths.push(Path {
                    op,
                    covers: chunk.iter().cloned().map(Key::Matches).collect(),
                    estimate: estimate(chunk.len() as u64 * 128),
                });
            }
            return paths;
        }
        let size = |k: &Key| match known.get(k).map(AsRef::as_ref) {
            Some(Fact::Document(_, n)) => *n as u64,
            _ => 4096,
        };
        for k in need {
            if let Key::Document(r) = k {
                paths.push(Path {
                    op: Operation::Document(r.clone()),
                    covers: BTreeSet::from([k.clone()]),
                    estimate: estimate(size(k)),
                })
            }
        }
        for p in &q.packages {
            if let Some(Fact::Matches(refs)) =
                known.get(&Key::Matches(p.clone())).map(AsRef::as_ref)
            {
                let keys: Vec<_> = refs.iter().cloned().map(Key::Document).collect();
                let covers: BTreeSet<_> =
                    keys.iter().filter(|k| need.contains(k)).cloned().collect();
                if covers.len() > 1 {
                    paths.push(Path {
                        op: Operation::Package(p.clone(), Some(refs.clone())),
                        covers,
                        estimate: estimate(16 + keys.iter().map(size).sum::<u64>()),
                    })
                }
            }
        }
        paths
    }
    fn retained_bytes(&self, k: &Key, v: &Fact) -> usize {
        let key = match k {
            Key::Matches(p) => p.ecosystem.len() + p.name.len() + p.version.len(),
            Key::Document(r) => r.id.len() + 8,
        };
        key + match v {
            Fact::Matches(rs) => rs.iter().map(|r| r.id.len() + 8).sum(),
            Fact::Document(_, n) => *n,
        }
    }
    fn describe(&self, op: &Operation) -> String {
        match op {
            Operation::Batch(p) => format!("querybatch({} packages)", p.len()),
            Operation::Package(p, _) => format!("package {} @ {}", p.name, p.version),
            Operation::Document(r) => format!("advisory {}", r.id),
        }
    }
    async fn read(&self, op: &Operation, io: &mut Reader<'_>) -> Result<Store, Error> {
        let mut out = Store::new();
        match op {
            Operation::Document(r) => {
                let body = io
                    .json(request(BASE, &["vulns", &r.id], None, JSON)?)
                    .await?;
                if revision(&body)? != *r {
                    return Err(Error::Changed(r.id.clone()));
                }
                out.insert(Key::Document(r.clone()), new_doc(body));
            }
            Operation::Package(p, expected) => {
                let mut token = None;
                let mut seen = BTreeSet::new();
                let mut refs = BTreeMap::new();
                loop {
                    let page: Page = decode(
                        io.json(request(
                            BASE,
                            &["query"],
                            Some(p.query(token.as_ref())),
                            JSON,
                        )?)
                        .await?,
                    )?;
                    for v in page.vulns {
                        let r = revision(&v)?;
                        insert_ref(&mut refs, r.clone())?;
                        let val = new_doc(v);
                        if let Some(old) = out.insert(Key::Document(r.clone()), val.clone())
                            && old != val
                        {
                            return Err(Error::Changed(r.id));
                        }
                    }
                    token = next(page.next_page_token, &mut seen)?;
                    if token.is_none() {
                        break;
                    }
                }
                let refs = refs.into_values().collect();
                if expected.as_ref().is_some_and(|x| *x != refs) {
                    return Err(Error::Changed(p.name.clone()));
                }
                out.insert(Key::Matches(p.clone()), Arc::new(Fact::Matches(refs)));
            }
            Operation::Batch(pkgs) => {
                #[derive(Deserialize)]
                struct Batch {
                    results: Vec<Value>,
                }
                let mut refs = vec![BTreeMap::new(); pkgs.len()];
                let mut tokens = vec![BTreeSet::new(); pkgs.len()];
                let mut pending: Vec<_> = (0..pkgs.len()).map(|i| (i, None)).collect();
                while !pending.is_empty() {
                    let queries: Vec<_> = pending
                        .iter()
                        .map(|(i, t)| pkgs[*i].query(t.as_ref()))
                        .collect();
                    let res: Batch = decode(
                        io.json(request(
                            BASE,
                            &["querybatch"],
                            Some(json!({"queries":queries})),
                            JSON,
                        )?)
                        .await?,
                    )?;
                    if res.results.len() != pending.len() {
                        return Err(protocol("OSV batch cardinality mismatch"));
                    }
                    let mut more = Vec::new();
                    for ((i, _), page) in pending.into_iter().zip(res.results) {
                        let page: Page = decode(page)?;
                        for v in page.vulns {
                            insert_ref(&mut refs[i], revision(&v)?)?
                        }
                        if let Some(t) = next(page.next_page_token, &mut tokens[i])? {
                            more.push((i, Some(t)))
                        }
                    }
                    pending = more;
                }
                for (p, r) in pkgs.iter().zip(refs) {
                    out.insert(
                        Key::Matches(p.clone()),
                        Arc::new(Fact::Matches(r.into_values().collect())),
                    );
                }
            }
        }
        Ok(out)
    }
}
