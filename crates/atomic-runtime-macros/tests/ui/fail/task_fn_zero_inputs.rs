use atomic_compute::task_fn;

fn main() {
    let _ = task_fn!(|| -> i32 { 1 });
}
