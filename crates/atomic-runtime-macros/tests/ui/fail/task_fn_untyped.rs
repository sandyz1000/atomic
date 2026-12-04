use atomic_compute::task_fn;

fn main() {
    let _ = task_fn!(|x| -> i32 { 1 });
}
