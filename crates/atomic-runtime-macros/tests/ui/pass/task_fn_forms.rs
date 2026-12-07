#![allow(unused_braces)]

use atomic_compute::task_fn;

fn main() {
    use atomic_compute::__macro_support::{BinaryTask, UnaryTask};

    let map = task_fn!(|x: i32| -> i32 { x * 2 });
    assert_eq!(map.call(2), 4);

    let filter = task_fn!(|x: i32| -> bool { x > 0 });
    assert!(filter.call(1));

    let flat = task_fn!(|x: i32| -> Vec<i32> { vec![x, -x] });
    assert_eq!(flat.call(3), vec![3, -3]);

    let fold = task_fn!(|a: i32, b: i32| a + b);
    assert_eq!(fold.call(1, 2), 3);

    let scale = 3_i32;
    let captured = task_fn!([scale: i32] |x: i32| -> i32 { x * scale });
    assert_eq!(captured.call(2), 6);
}
