//! Weighted set cover. Small frontiers use subset dynamic programming. Larger frontiers use
//! deterministic greedy cost per newly covered key. Estimates are additive across operations.
use crate::Error;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Copy, Clone, Serialize)]
pub struct Estimate {
    pub requests: u32,
    /// Expected response body bytes, including overfetch.
    pub bytes: u64,
    /// None when the provider does not expose a metered unit.
    pub units: Option<u32>,
}

#[derive(Debug, Copy, Clone)]
pub struct Weights {
    pub request: u32,
    pub byte: u32,
    pub unit: u32,
}
impl Default for Weights {
    fn default() -> Self {
        Self {
            request: 65536,
            byte: 1,
            unit: 0,
        }
    }
}
impl Weights {
    fn score(self, e: Estimate) -> Option<u128> {
        let units = if self.unit == 0 { 0 } else { e.units? };
        Some(
            self.request as u128 * e.requests as u128
                + self.byte as u128 * e.bytes as u128
                + self.unit as u128 * units as u128,
        )
    }
}

#[derive(Debug, Clone)]
pub struct Path<K, O> {
    pub op: O,
    pub covers: BTreeSet<K>,
    pub estimate: Estimate,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Algorithm {
    Exact,
    Greedy,
}
#[derive(Debug, Clone, Serialize)]
pub struct Plan {
    pub algorithm: Algorithm,
    pub indices: Vec<usize>,
    pub estimated_cost: u128,
}

/// Find a cover for exactly the outstanding requirements. Paths may also return already cached
/// keys. Input order is the final deterministic tie breaker.
pub fn select<K: Ord, O>(
    need: &BTreeSet<K>,
    paths: &[Path<K, O>],
    weights: Weights,
) -> Result<Plan, Error> {
    if weights.request == 0 && weights.byte == 0 && weights.unit == 0 {
        return Err(Error::Invalid("empty objective".into()));
    }
    select_by(need, paths, |estimate| weights.score(estimate))
}

pub(crate) fn fit_request_starts<K: Ord, O>(
    need: &BTreeSet<K>,
    paths: &[Path<K, O>],
    weights: Weights,
    plan: &mut Plan,
    starts: u128,
) -> Result<bool, Error> {
    let count: u128 = plan
        .indices
        .iter()
        .map(|&i| u128::from(paths[i].estimate.requests))
        .sum();
    if count <= starts || starts == 0 {
        return Ok(false);
    }
    // Keep the caller's admissibility rules, including unknown provider prices.
    let mut alternative = select_by(need, paths, |e| {
        weights.score(e).map(|_| u128::from(e.requests))
    })?;
    if alternative.estimated_cost > starts {
        return Ok(false);
    }
    alternative.estimated_cost = alternative
        .indices
        .iter()
        .map(|&i| {
            weights
                .score(paths[i].estimate)
                .expect("selected admissible path")
        })
        .sum();
    *plan = alternative;
    Ok(true)
}

fn select_by<K: Ord, O>(
    need: &BTreeSet<K>,
    paths: &[Path<K, O>],
    score: impl Fn(Estimate) -> Option<u128>,
) -> Result<Plan, Error> {
    let index: BTreeMap<_, _> = need.iter().enumerate().map(|(i, k)| (k, i)).collect();
    let choices: Vec<_> = paths
        .iter()
        .enumerate()
        .filter_map(|(id, p)| {
            let cost = score(p.estimate)?;
            let keys: Vec<_> = p
                .covers
                .iter()
                .filter_map(|k| index.get(k).copied())
                .collect();
            (!keys.is_empty()).then_some((id, keys, cost))
        })
        .collect();
    if need.len() <= 12 && choices.len() <= 128 {
        let states = 1usize << need.len();
        let mut best = vec![u128::MAX; states];
        let mut prev = vec![(0, 0); states];
        best[0] = 0;
        let masks: Vec<_> = choices
            .iter()
            .map(|(i, keys, c)| (*i, keys.iter().fold(0usize, |m, k| m | (1 << k)), *c))
            .collect();
        for s in 0..states - 1 {
            if best[s] == u128::MAX {
                continue;
            }
            for &(id, mask, c) in &masks {
                let next = s | mask;
                let alt = best[s] + c;
                if next != s && alt < best[next] {
                    best[next] = alt;
                    prev[next] = (s, id);
                }
            }
        }
        let mut s = states - 1;
        let cost = best[s];
        if cost == u128::MAX {
            return Err(Error::NoPlan);
        }
        let mut indices = Vec::new();
        while s > 0 {
            let (from, id) = prev[s];
            indices.push(id);
            s = from;
        }
        indices.reverse();
        return Ok(Plan {
            algorithm: Algorithm::Exact,
            indices,
            estimated_cost: cost,
        });
    }
    // Coverage only increases. Recheck an entry's gain when it reaches the top of the heap.
    use std::cmp::Ordering;
    use std::collections::BinaryHeap;
    #[derive(Eq, PartialEq)]
    struct Entry {
        cost: u128,
        gain: usize,
        pos: usize,
    }
    impl Ord for Entry {
        fn cmp(&self, o: &Self) -> Ordering {
            (o.cost * self.gain as u128)
                .cmp(&(self.cost * o.gain as u128))
                .then_with(|| self.gain.cmp(&o.gain))
                .then_with(|| o.pos.cmp(&self.pos))
        }
    }
    impl PartialOrd for Entry {
        fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
            Some(self.cmp(o))
        }
    }
    let mut covered = vec![false; need.len()];
    let mut left = need.len();
    let mut heap: BinaryHeap<_> = choices
        .iter()
        .enumerate()
        .map(|(pos, (_, keys, c))| Entry {
            cost: *c,
            gain: keys.len(),
            pos,
        })
        .collect();
    let mut indices = Vec::new();
    let mut cost = 0;
    while left > 0 {
        let e = heap.pop().ok_or(Error::NoPlan)?;
        let (id, keys, c) = &choices[e.pos];
        let gain = keys.iter().filter(|k| !covered[**k]).count();
        if gain == 0 {
            continue;
        }
        if gain != e.gain {
            heap.push(Entry { gain, ..e });
            continue;
        }
        for &k in keys {
            covered[k] = true
        }
        left -= gain;
        cost += c;
        indices.push(*id);
    }
    Ok(Plan {
        algorithm: Algorithm::Greedy,
        indices,
        estimated_cost: cost,
    })
}
