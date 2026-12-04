#![no_main]

use atomic_data::distributed::{ShuffleReducePayload, WireDecode};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = ShuffleReducePayload::decode_wire(data);
});
