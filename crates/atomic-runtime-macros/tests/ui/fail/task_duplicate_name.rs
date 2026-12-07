use atomic_compute::task;

#[task]
fn double(x: i32) -> i32 {
    x * 2
}

#[task]
fn double(x: i32) -> i32 {
    x * 3
}

fn main() {}
