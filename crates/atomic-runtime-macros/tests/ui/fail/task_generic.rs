use atomic_compute::task;

#[task]
fn identity<T>(x: T) -> T {
    x
}

fn main() {}
