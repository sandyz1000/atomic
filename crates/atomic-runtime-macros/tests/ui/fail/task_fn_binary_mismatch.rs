use atomic_compute::task_fn;

fn main() {
    let _ = task_fn!(|a: i32, b: i64| a + b as i32);
}
