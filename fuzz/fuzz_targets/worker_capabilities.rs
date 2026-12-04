#![no_main]

use atomic_data::distributed::{WireDecode, WorkerCapabilities};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = WorkerCapabilities::decode_wire(data);
});
