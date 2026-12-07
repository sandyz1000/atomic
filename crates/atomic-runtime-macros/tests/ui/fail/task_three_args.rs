use atomic_compute::task;

#[task]
fn sum3(a: i32, b: i32, c: i32) -> i32 {
    a + b + c
}

fn main() {}
