use atomic_compute::task_fn;

fn main() {
    let _ = task_fn!(|a: i32, b: i32, c: i32| -> i32 { a + b + c });
}
