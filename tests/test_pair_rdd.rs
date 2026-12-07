// Return-typed `task_fn!` closures need block bodies; clippy's unused_braces is a false positive.
#![allow(unused_braces)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::{context::Context, task, task_fn};
use std::sync::Arc;

fn ctx() -> Arc<Context> {
    Context::local().unwrap()
}

#[tokio::test]
async fn test_count_value_words() {
    let ctx = ctx();
    let words: Vec<String> = vec!["apple", "banana", "apple", "cherry", "banana", "apple"]
        .into_iter()
        .map(|s| s.to_string())
        .collect();

    let counts = ctx.parallelize_typed(words, 2).count_by_value().unwrap();

    assert_eq!(counts["apple"], 3);
    assert_eq!(counts["banana"], 2);
    assert_eq!(counts["cherry"], 1);
}

#[tokio::test]
async fn test_word_count_flatmap() {
    #[task]
    fn split_words(line: String) -> Vec<String> {
        line.split_whitespace().map(|w| w.to_string()).collect()
    }

    let ctx = ctx();
    let lines = vec![
        "to be or not to be".to_string(),
        "that is the question".to_string(),
    ];

    let counts = ctx
        .parallelize_typed(lines, 1)
        .flat_map_task(SplitWords)
        .count_by_value()
        .unwrap();

    assert_eq!(counts["to"], 2);
    assert_eq!(counts["be"], 2);
    assert_eq!(counts["not"], 1);
    assert_eq!(counts["or"], 1);
}

#[tokio::test]
async fn test_pairs_fold() {
    let ctx = ctx();
    let data = vec![1i32, 2, 3, 4, 5];

    let sum_of_squares = ctx
        .parallelize_typed(data, 2)
        .map_task(task_fn!(|x: i32| -> i32 { x * x }))
        .fold_task(0i32, task_fn!(|acc: i32, x: i32| acc + x))
        .unwrap();

    assert_eq!(sum_of_squares, 1 + 4 + 9 + 16 + 25);
}

#[tokio::test]
async fn test_count_value_empty() {
    let ctx = ctx();
    let counts = ctx
        .parallelize_typed(Vec::<i32>::new(), 2)
        .count_by_value()
        .unwrap();
    assert!(counts.is_empty());
}

#[tokio::test]
async fn test_count_single_value() {
    let ctx = ctx();
    let counts = ctx
        .parallelize_typed(vec![42i32; 100], 4)
        .count_by_value()
        .unwrap();
    assert_eq!(counts[&42], 100);
}
