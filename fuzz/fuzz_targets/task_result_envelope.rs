#![no_main]

use atomic_data::distributed::{TaskResultEnvelope, WireDecode};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = TaskResultEnvelope::decode_wire(data);
});
