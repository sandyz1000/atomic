//! What the oracle expects from a [`Case`], and how an engine's answer is checked.

use std::collections::BTreeMap;

use crate::oracle::{Dataset, Oracle, OracleError, Order, Pipeline};

use super::spec::{Action, Case, Outcome};

/// How an engine's [`Outcome`] is compared with the expected one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Check {
    /// Same rows in the same order.
    Exact,
    /// Same rows in any order.
    Multiset,
    /// Same rows, and pair keys ascending.
    ByKey,
    /// The expected number of rows, each drawn from this pool without reuse.
    SubsetOf(Dataset),
}

/// The oracle's answer for one case, with the rule for comparing it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expected {
    pub outcome: Outcome,
    pub check: Check,
}

impl Oracle {
    /// Evaluates the ops and the action of `case`.
    ///
    /// # Errors
    ///
    /// Fails when the case is ill-typed (see [`OracleError`]).
    pub fn evaluate_case(&self, case: &Case) -> Result<Expected, OracleError> {
        let pipeline = Pipeline {
            input: case.source.data.clone(),
            ops: case.ops.clone(),
        };
        let (data, order) = self.evaluate_ordered(&pipeline)?;
        act(case.action, data, order)
    }
}

fn act(action: Action, data: Dataset, order: Order) -> Result<Expected, OracleError> {
    let exact = |outcome| Expected {
        outcome,
        check: Check::Exact,
    };
    match action {
        Action::Collect => {
            let check = match order {
                Order::Exact | Order::Sorted => Check::Exact,
                Order::ByKey => Check::ByKey,
                Order::Unordered => Check::Multiset,
            };
            Ok(Expected {
                outcome: Outcome::Rows(data),
                check,
            })
        }
        Action::Count => Ok(exact(Outcome::Count(data.len() as u64))),
        Action::Take(n) => match order {
            Order::Exact | Order::Sorted => Ok(exact(Outcome::Rows(data.prefix(n)))),
            Order::ByKey | Order::Unordered => Ok(Expected {
                outcome: Outcome::Rows(data.prefix(n)),
                check: Check::SubsetOf(data),
            }),
        },
        Action::Reduce(c) => match data {
            Dataset::Ints(xs) => Ok(exact(Outcome::Scalar(
                xs.into_iter().reduce(|a, b| c.merge(a, b)),
            ))),
            Dataset::Pairs(_) => Err(OracleError::ActionMismatch { action: "reduce" }),
        },
        Action::Fold(c) => match data {
            Dataset::Ints(xs) => Ok(exact(Outcome::Scalar(Some(
                xs.into_iter().fold(c.identity(), |a, b| c.merge(a, b)),
            )))),
            Dataset::Pairs(_) => Err(OracleError::ActionMismatch { action: "fold" }),
        },
        Action::Max => Ok(exact(extreme(data, true))),
        Action::Min => Ok(exact(extreme(data, false))),
        Action::Top(k) => Ok(exact(Outcome::Rows(match data.sorted() {
            Dataset::Ints(mut xs) => {
                xs.reverse();
                xs.truncate(k);
                Dataset::Ints(xs)
            }
            Dataset::Pairs(mut rows) => {
                rows.reverse();
                rows.truncate(k);
                Dataset::Pairs(rows)
            }
        }))),
        Action::CountByValue => match data {
            Dataset::Ints(xs) => {
                let mut counts: BTreeMap<i64, i64> = BTreeMap::new();
                for x in xs {
                    *counts.entry(x).or_insert(0) += 1;
                }
                Ok(Expected {
                    outcome: Outcome::Rows(Dataset::Pairs(counts.into_iter().collect())),
                    check: Check::Multiset,
                })
            }
            Dataset::Pairs(_) => Err(OracleError::ActionMismatch {
                action: "count_by_value",
            }),
        },
    }
}

/// Largest or smallest row: a scalar for ints, a zero- or one-row dataset for pairs.
fn extreme(data: Dataset, largest: bool) -> Outcome {
    match data {
        Dataset::Ints(xs) => Outcome::Scalar(if largest {
            xs.into_iter().max()
        } else {
            xs.into_iter().min()
        }),
        Dataset::Pairs(rows) => Outcome::Rows(Dataset::Pairs(
            if largest {
                rows.into_iter().max()
            } else {
                rows.into_iter().min()
            }
            .into_iter()
            .collect(),
        )),
    }
}

impl Expected {
    /// Compares an engine's outcome with the expectation.
    ///
    /// # Errors
    ///
    /// Returns a description of the first difference.
    pub fn verify(&self, actual: &Outcome) -> Result<(), String> {
        match (&self.outcome, actual) {
            (Outcome::Rows(want), Outcome::Rows(got)) => self.verify_rows(want, got),
            (want, got) if want == got => Ok(()),
            (want, got) => Err(format!("expected {want:?}, got {got:?}")),
        }
    }

    fn verify_rows(&self, want: &Dataset, got: &Dataset) -> Result<(), String> {
        if want.kind() != got.kind() {
            return Err(format!("expected {want:?}, got {got:?}"));
        }
        let differ = || Err(format!("expected {want:?}, got {got:?} ({:?})", self.check));
        match &self.check {
            Check::Exact if want == got => Ok(()),
            Check::Multiset if want.sorted() == got.sorted() => Ok(()),
            Check::ByKey if want.sorted() == got.sorted() && keys_ascending(got) => Ok(()),
            Check::SubsetOf(pool) if want.len() == got.len() && is_sub_multiset(got, pool) => {
                Ok(())
            }
            _ => differ(),
        }
    }
}

fn keys_ascending(data: &Dataset) -> bool {
    match data {
        Dataset::Ints(xs) => xs.windows(2).all(|w| w[0] <= w[1]),
        Dataset::Pairs(rows) => rows.windows(2).all(|w| w[0].0 <= w[1].0),
    }
}

fn is_sub_multiset(part: &Dataset, pool: &Dataset) -> bool {
    match (part, pool) {
        (Dataset::Ints(part), Dataset::Ints(pool)) => contains_all(part, pool),
        (Dataset::Pairs(part), Dataset::Pairs(pool)) => contains_all(part, pool),
        _ => false,
    }
}

fn contains_all<T: Ord + Clone>(part: &[T], pool: &[T]) -> bool {
    let mut remaining: BTreeMap<T, usize> = BTreeMap::new();
    for item in pool {
        *remaining.entry(item.clone()).or_insert(0) += 1;
    }
    part.iter().all(|item| match remaining.get_mut(item) {
        Some(left) if *left > 0 => {
            *left -= 1;
            true
        }
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oracle::{Combine, IntFn, Op};
    use crate::pipeline_gen::spec::Source;

    fn case(data: Vec<i64>, ops: Vec<Op>, action: Action) -> Case {
        Case {
            source: Source {
                data: Dataset::Ints(data),
                partitions: 2,
            },
            ops,
            action,
        }
    }

    fn expect(case: &Case) -> Expected {
        Oracle.evaluate_case(case).expect("well-typed")
    }

    #[test]
    fn test_collect_exact() {
        let c = case(vec![3, 1, 2], vec![Op::Map(IntFn::Add(1))], Action::Collect);
        let e = expect(&c);
        assert_eq!(e.check, Check::Exact);
        assert!(
            e.verify(&Outcome::Rows(Dataset::Ints(vec![4, 2, 3])))
                .is_ok()
        );
        assert!(
            e.verify(&Outcome::Rows(Dataset::Ints(vec![2, 3, 4])))
                .is_err()
        );
    }

    #[test]
    fn test_wide_unordered() {
        let c = case(
            vec![3, 1, 2, 1],
            vec![Op::KeyBy(IntFn::Negate), Op::ReduceByKey(Combine::Sum)],
            Action::Collect,
        );
        let e = expect(&c);
        assert_eq!(e.check, Check::Multiset);
        let shuffled = Dataset::Pairs(vec![(-2, 2), (-1, 2), (-3, 3)]);
        assert!(e.verify(&Outcome::Rows(shuffled)).is_ok());
    }

    #[test]
    fn test_take_subset() {
        let c = case(vec![5, 6, 7], vec![Op::Distinct], Action::Take(2));
        let e = expect(&c);
        assert!(e.verify(&Outcome::Rows(Dataset::Ints(vec![7, 5]))).is_ok());
        assert!(e.verify(&Outcome::Rows(Dataset::Ints(vec![5, 5]))).is_err());
        assert!(e.verify(&Outcome::Rows(Dataset::Ints(vec![5]))).is_err());
    }

    #[test]
    fn test_by_key_ties() {
        let c = case(
            vec![4, 2, 4],
            vec![Op::KeyBy(IntFn::Mul(0)), Op::Sort],
            Action::Collect,
        );
        let e = expect(&c);
        assert_eq!(e.check, Check::ByKey);
        let tied = Dataset::Pairs(vec![(0, 4), (0, 4), (0, 2)]);
        assert!(e.verify(&Outcome::Rows(tied)).is_ok());
    }

    #[test]
    fn test_fold_identity() {
        let c = case(vec![], vec![], Action::Fold(Combine::Min));
        let e = expect(&c);
        assert_eq!(e.outcome, Outcome::Scalar(Some(i64::MAX)));
    }

    #[test]
    fn test_top_descending() {
        let c = case(vec![1, 9, 4, 9], vec![], Action::Top(3));
        assert_eq!(
            expect(&c).outcome,
            Outcome::Rows(Dataset::Ints(vec![9, 9, 4]))
        );
    }

    #[test]
    fn test_order_dependent() {
        let c = case(
            vec![1],
            vec![Op::Distinct, Op::ZipWithIndex],
            Action::Collect,
        );
        assert!(matches!(
            Oracle.evaluate_case(&c),
            Err(OracleError::OrderDependent { index: 1, .. })
        ));
    }

    #[test]
    fn test_join_kinds() {
        use crate::oracle::{JoinKind, join_value};
        let rows = Dataset::Pairs(vec![(1, 10), (2, 20)]);
        let other = vec![(2, 7), (3, 8)];
        let run = |kind| {
            let c = Case {
                source: Source {
                    data: rows.clone(),
                    partitions: 1,
                },
                ops: vec![Op::Join {
                    kind,
                    other: other.clone(),
                }],
                action: Action::Collect,
            };
            match expect(&c).outcome {
                Outcome::Rows(Dataset::Pairs(mut r)) => {
                    r.sort_unstable();
                    r
                }
                other => panic!("unexpected {other:?}"),
            }
        };
        assert_eq!(
            run(JoinKind::Inner),
            vec![(2, join_value(Some(20), Some(7)))]
        );
        assert_eq!(
            run(JoinKind::Left),
            vec![
                (1, join_value(Some(10), None)),
                (2, join_value(Some(20), Some(7)))
            ]
        );
        assert_eq!(run(JoinKind::Full).len(), 3);
    }
}
