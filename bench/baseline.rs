//! Experimental baselines vary only access-path selection.
use std::collections::BTreeSet;
use vikmav::{io::Reader, planner::Path, providers::osv::*, *};

pub struct Compared(pub String);
#[async_trait::async_trait]
impl Provider for Compared {
    type Query = Query;
    type Answer = Advisories;
    type Key = Key;
    type Value = Fact;
    type Op = Operation;
    fn demand(&self, q: &Query, f: &Facts<Key, Fact>) -> Result<Demand<Key, Advisories>, Error> {
        Osv.demand(q, f)
    }
    fn paths(
        &self,
        q: &Query,
        need: &BTreeSet<Key>,
        known: &Facts<Key, Fact>,
    ) -> Vec<Path<Key, Operation>> {
        let paths = Osv.paths(q, need, known);
        if need.iter().any(|k| matches!(k, Key::Matches(_))) || self.0 == "planned" {
            return paths;
        }
        let mut selected = Vec::new();
        let mut left = need.clone();
        if self.0 == "ordered" {
            for p in &paths {
                if matches!(&p.op, Operation::Package(..))
                    && p.covers.intersection(&left).count() >= 2
                {
                    left.retain(|k| !p.covers.contains(k));
                    selected.push(p.clone());
                }
            }
        }
        selected.extend(
            paths.into_iter().filter(|p| {
                matches!(&p.op, Operation::Document(_)) && !p.covers.is_disjoint(&left)
            }),
        );
        selected
    }
    async fn read(&self, op: &Operation, r: &mut Reader<'_>) -> Result<Facts<Key, Fact>, Error> {
        Osv.read(op, r).await
    }
    fn retained_bytes(&self, k: &Key, v: &Fact) -> usize {
        Osv.retained_bytes(k, v)
    }
    fn describe(&self, op: &Operation) -> String {
        Osv.describe(op)
    }
}
