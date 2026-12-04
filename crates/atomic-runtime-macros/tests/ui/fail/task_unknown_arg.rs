use atomic_compute::task;

#[task(nme = "x")]
fn double(x: i32) -> i32 {
    x * 2
}

fn main() {}
