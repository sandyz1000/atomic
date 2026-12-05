#![no_main]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_data::distributed::{max_frame_len, read_transport_frame};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let mut reader = data;
    if let Ok((_, payload)) = runtime.block_on(read_transport_frame(&mut reader, max_frame_len())) {
        // A returned payload can never be larger than the bytes that were supplied.
        assert!(payload.len() <= data.len());
    }
});
