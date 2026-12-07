use atomic_compute::task;

#[task]
fn double(x: i32) -> i32 {
    x * 2
}

#[task(name = "ui.pass.named_double")]
fn named_double(x: i32) -> i32 {
    x * 2
}

#[task("ui.pass.bare_name")]
fn bare_name(x: i32) -> i32 {
    x + 1
}

#[task]
fn is_even(x: i32) -> bool {
    x % 2 == 0
}

#[task]
fn words(line: String) -> Vec<String> {
    line.split(' ').map(str::to_string).collect()
}

#[task]
fn add(a: i64, b: i64) -> i64 {
    a + b
}

#[task]
fn log_it(x: i32) {
    let _ = x;
}

fn main() {
    use atomic_compute::__macro_support::{BinaryTask, UnaryTask};
    assert_eq!(Double.call(2), 4);
    assert_eq!(<NamedDouble as UnaryTask<i32, i32>>::NAME, "ui.pass.named_double");
    assert_eq!(<BareName as UnaryTask<i32, i32>>::NAME, "ui.pass.bare_name");
    assert!(IsEven.call(4));
    assert_eq!(Words.call("a b".to_string()).len(), 2);
    assert_eq!(Add.call(1, 2), 3);
    LogIt.call(1);
}
