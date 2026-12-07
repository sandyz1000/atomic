use atomic_compute::task;

#[task(name = 7)]
fn double(x: i32) -> i32 {
    x * 2
}

fn main() {}
