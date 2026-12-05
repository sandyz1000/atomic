#![no_main]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_data::distributed::{TRANSPORT_HEADER_LEN, parse_transport_header};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some(header) = data
        .get(..TRANSPORT_HEADER_LEN)
        .and_then(|h| <&[u8; TRANSPORT_HEADER_LEN]>::try_from(h).ok())
    else {
        return;
    };
    if let Ok((_, len)) = parse_transport_header(header) {
        // The parsed length must never exceed the configured cap.
        assert!(len <= atomic_data::distributed::max_frame_len());
    }
});
