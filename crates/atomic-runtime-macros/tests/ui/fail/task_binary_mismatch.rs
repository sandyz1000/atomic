use atomic_compute::task;

#[task]
fn add(a: i32, b: i64) -> i32 {
    a + b as i32
}

fn main() {}
