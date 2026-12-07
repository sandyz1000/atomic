#![no_main]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_data::distributed::{SqlFailure, SqlStagePayload, WireDecode};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = SqlStagePayload::decode_wire(data);
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = SqlFailure::find_in(text);
    }
});
