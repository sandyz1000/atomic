#![no_main]

use atomic_data::distributed::{TaskEnvelope, WireDecode};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = TaskEnvelope::decode_wire(data);
});
