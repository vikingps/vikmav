use proptest::prelude::*;
use std::collections::BTreeSet;
use vikmav::planner::*;
fn path(keys: u8, cost: u32) -> Path<u8, ()> {
    Path {
        covers: (0..6).filter(|i| keys & (1 << i) != 0).collect(),
        op: (),
        estimate: Estimate {
            requests: cost,
            bytes: 0,
            units: None,
        },
    }
}
const CALLS: Weights = Weights {
    request: 1,
    byte: 0,
    unit: 0,
};
proptest! {
    #[test]
    fn exact_matches_exhaustive_subsets(
        raw in prop::collection::vec((1u8..64, 0u32..50), 1..11),
        required in 0u8..64,
    ) {
        let paths: Vec<_> = raw.iter().map(|&(mask, cost)| path(mask, cost)).collect();
        let need = path(required, 0).covers;
        let minimum = (0..1usize << raw.len()).filter_map(|subset| {
            let mut covered = 0;
            let mut cost = 0;
            for (index, &(mask, price)) in raw.iter().enumerate() {
                if subset & (1 << index) != 0 {
                    covered |= mask;
                    cost += u128::from(price);
                }
            }
            (covered & required == required).then_some(cost)
        }).min();
        let solution = select(&need, &paths, CALLS);
        prop_assert_eq!(solution.as_ref().ok().map(|p| p.estimated_cost), minimum);
        if let Ok(plan) = solution {
            let covered: BTreeSet<_> = plan.indices.iter()
                .flat_map(|&i| paths[i].covers.iter().copied())
                .collect();
            prop_assert!(need.is_subset(&covered));
        }
    }
}
#[test]
fn greedy_counterexample_and_unknown_price() {
    let paths = vec![
        path(15, 1),
        path(19, 1),
        path(44, 1),
        path(16, 1),
        path(32, 1),
    ];
    assert_eq!(
        select(&path(63, 1).covers, &paths, CALLS)
            .unwrap()
            .estimated_cost,
        2
    );
    assert!(select(&path(63, 1).covers, &paths, Weights { unit: 1, ..CALLS }).is_err());
}
#[test]
fn large_cover_keeps_cached_bytes_in_cost() {
    let need = (0..20).collect();
    let mut paths: Vec<_> = (0..20)
        .map(|k| Path {
            op: (),
            covers: BTreeSet::from([k]),
            estimate: Estimate {
                requests: 1,
                bytes: 1024,
                units: None,
            },
        })
        .collect();
    paths.push(Path {
        op: (),
        covers: (0..20).collect(),
        estimate: Estimate {
            requests: 1,
            bytes: 2_000_000,
            units: None,
        },
    });
    let result = select(&need, &paths, Weights::default()).unwrap();
    assert_eq!(result.algorithm, Algorithm::Greedy);
    assert_eq!(result.indices.len(), 20);
    assert_eq!(select(&need, &paths, CALLS).unwrap().indices, vec![20]);
}
