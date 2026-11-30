//! File inventory for exact PyPI releases. The broad path uses the JSON Simple API.
//! An ambiguous or unrecognised filename makes that path ineligible. The executor then uses
//! release-specific JSON, which also distinguishes an existing empty release from a 404.
use super::request;
use crate::{
    Demand, Error, Facts, Provider,
    io::Reader,
    planner::{Estimate, Path},
};
use pep440_rs::Version;
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
    sync::Arc,
};
const BASE: &str = "https://pypi.org/";
fn name(s: &str) -> Result<String, Error> {
    let valid = |b: u8| b.is_ascii_alphanumeric() || b"._-".contains(&b);
    if s.is_empty()
        || !s.bytes().all(valid)
        || !s.as_bytes()[0].is_ascii_alphanumeric()
        || !s.as_bytes()[s.len() - 1].is_ascii_alphanumeric()
    {
        return Err(Error::Invalid("invalid Python project name".into()));
    }
    Ok(s.split(['.', '-', '_'])
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>()
        .join("-")
        .to_ascii_lowercase())
}
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Release {
    project: String,
    version: String,
}
impl Release {
    pub fn new(project: &str, version: &str) -> Result<Self, Error> {
        Version::from_str(version).map_err(|_| Error::Invalid("invalid PEP 440 version".into()))?;
        Ok(Self {
            project: name(project)?,
            version: version.to_owned(),
        })
    }
    pub fn project(&self) -> &str {
        &self.project
    }
    pub fn version(&self) -> &str {
        &self.version
    }
}
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct File {
    pub filename: String,
    pub sha256: String,
    pub yanked: bool,
}
type Store = Facts<Release, Vec<File>>;
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Operation {
    Release(Release),
    Project(String, BTreeSet<Release>),
}
/// Cold-start body-size estimates can be calibrated by the application.
pub struct Pypi {
    pub release_bytes: u64,
    pub project_bytes: u64,
}
impl Default for Pypi {
    fn default() -> Self {
        Self {
            release_bytes: 6144,
            project_bytes: 65536,
        }
    }
}

fn alt() -> Error {
    Error::UnsupportedPath("Simple Index cannot establish exact release inventory".into())
}
fn file(v: &Value, simple: bool) -> Result<File, Error> {
    let bad = || Error::Protocol("invalid PyPI file record".into());
    let filename = v["filename"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(bad)?;
    let digest = v[if simple { "hashes" } else { "digests" }]["sha256"]
        .as_str()
        .ok_or_else(bad)?;
    if digest.len() != 64 || !digest.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(bad());
    }
    let yanked = match v.get("yanked") {
        Some(Value::Bool(x)) => *x,
        Some(Value::String(_)) if simple => true,
        None if simple => false,
        _ => return Err(bad()),
    };
    Ok(File {
        filename: filename.into(),
        sha256: digest.to_ascii_lowercase(),
        yanked,
    })
}
fn file_version(s: &str, project: &str) -> Result<Version, Error> {
    let (n, v) = if let Some(s) = s.strip_suffix(".whl") {
        let fields: Vec<_> = s.split('-').collect();
        if !(fields.len() == 5 || fields.len() == 6) || fields.iter().any(|c| c.is_empty()) {
            return Err(alt());
        }
        (fields[0], fields[1])
    } else {
        s.strip_suffix(".tar.gz")
            .or_else(|| s.strip_suffix(".zip"))
            .and_then(|s| s.rsplit_once('-'))
            .ok_or_else(alt)?
    };
    if name(n).map_err(|_| alt())? != project {
        return Err(alt());
    }
    Version::from_str(v).map_err(|_| alt())
}
fn sorted(mut files: Vec<File>) -> Result<Arc<Vec<File>>, Error> {
    files.sort_unstable();
    if files
        .windows(2)
        .any(|pair| pair[0].filename == pair[1].filename)
    {
        return Err(Error::Protocol("duplicate distribution filename".into()));
    }
    Ok(Arc::new(files))
}
#[async_trait::async_trait]
impl Provider for Pypi {
    type Key = Release;
    type Value = Vec<File>;
    type Query = BTreeSet<Release>;
    type Answer = Store;
    type Op = Operation;
    fn demand(&self, q: &Self::Query, f: &Store) -> Result<Demand<Release, Store>, Error> {
        let missing: BTreeSet<_> = q.iter().filter(|r| !f.contains_key(*r)).cloned().collect();
        Ok(if missing.is_empty() {
            Demand::Ready(f.clone())
        } else {
            Demand::Need(missing)
        })
    }
    fn paths(
        &self,
        _: &Self::Query,
        need: &BTreeSet<Release>,
        _: &Store,
    ) -> Vec<Path<Release, Operation>> {
        let estimate = |bytes| Estimate {
            requests: 1,
            bytes,
            units: None,
        };
        let mut paths = Vec::new();
        let mut projects: BTreeMap<String, BTreeSet<Release>> = BTreeMap::new();
        for r in need {
            paths.push(Path {
                op: Operation::Release(r.clone()),
                covers: BTreeSet::from([r.clone()]),
                estimate: estimate(self.release_bytes),
            });
            projects
                .entry(r.project.clone())
                .or_default()
                .insert(r.clone());
        }
        for (n, rs) in projects {
            if rs.len() > 1 {
                paths.push(Path {
                    op: Operation::Project(n, rs.clone()),
                    covers: rs,
                    estimate: estimate(self.project_bytes),
                })
            }
        }
        paths
    }
    fn retained_bytes(&self, k: &Release, v: &Vec<File>) -> usize {
        k.project.len()
            + k.version.len()
            + v.iter()
                .map(|f| f.filename.len() + f.sha256.len() + 1)
                .sum::<usize>()
    }
    fn describe(&self, op: &Operation) -> String {
        match op {
            Operation::Release(r) => format!("release {} @ {}", r.project, r.version),
            Operation::Project(n, _) => format!("Simple Index for {n}"),
        }
    }
    fn cost_key(&self, op: &Operation) -> Option<String> {
        Some(self.describe(op))
    }
    async fn read(&self, op: &Operation, io: &mut Reader<'_>) -> Result<Store, Error> {
        let mut out = Store::new();
        match op {
            Operation::Release(r) => {
                let v = io
                    .json(request(
                        BASE,
                        &["pypi", &r.project, &r.version, "json"],
                        None,
                        "application/json",
                    )?)
                    .await?;
                let info = &v["info"];
                if info["name"].as_str().and_then(|s| name(s).ok()).as_ref() != Some(&r.project)
                    || info["version"]
                        .as_str()
                        .and_then(|s| Version::from_str(s).ok())
                        != Version::from_str(&r.version).ok()
                {
                    return Err(Error::Protocol("release identity mismatch".into()));
                }
                let files = v["urls"]
                    .as_array()
                    .ok_or_else(|| Error::Protocol("missing release files".into()))?
                    .iter()
                    .map(|f| file(f, false))
                    .collect::<Result<_, _>>()?;
                out.insert(r.clone(), sorted(files)?);
            }
            Operation::Project(n, rs) => {
                let v = io
                    .json(request(
                        BASE,
                        &["simple", n, ""],
                        None,
                        "application/vnd.pypi.simple.v1+json",
                    )?)
                    .await?;
                if v["name"].as_str().and_then(|s| name(s).ok()).as_ref() != Some(n)
                    || !v["meta"]["api-version"]
                        .as_str()
                        .is_some_and(|s| s.starts_with("1."))
                {
                    return Err(alt());
                }
                let mut versions = BTreeMap::<Version, Vec<&str>>::new();
                for v in v["versions"].as_array().ok_or_else(alt)? {
                    let raw = v.as_str().ok_or_else(alt)?;
                    versions
                        .entry(Version::from_str(raw).map_err(|_| alt())?)
                        .or_default()
                        .push(raw);
                }
                let mut target = BTreeMap::new();
                for r in rs {
                    let ver = Version::from_str(&r.version).map_err(|_| alt())?;
                    if versions.get(&ver).map(Vec::as_slice) != Some(&[r.version.as_str()][..]) {
                        return Err(alt());
                    }
                    target.insert(ver, (r, Vec::new()));
                }
                for raw in v["files"].as_array().ok_or_else(alt)? {
                    let version = file_version(raw["filename"].as_str().ok_or_else(alt)?, n)?;
                    if let Some((_, files)) = target.get_mut(&version) {
                        files.push(file(raw, true).map_err(|_| alt())?)
                    }
                }
                for (_, (r, files)) in target {
                    if files.is_empty() {
                        return Err(alt());
                    }
                    out.insert(r.clone(), sorted(files)?);
                }
            }
        }
        Ok(out)
    }
}
