use atomic_compute::task;

#[task]
fn compare(a: i32, b: i32) -> bool {
    a < b
}

fn main() {}
