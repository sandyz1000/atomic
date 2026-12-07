#![no_main]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_data::distributed::{PlatformInfo, WireDecode, WireEncode, WorkerCapabilities};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(caps) = WorkerCapabilities::decode_wire(data) else {
        return;
    };
    if let Some(platform) = &caps.platform {
        let _ = PlatformInfo::current().check_compatible(platform);
    }
    let reencoded = caps.encode_wire().expect("a decoded value encodes");
    let again = WorkerCapabilities::decode_wire(&reencoded).expect("a re-encoded value decodes");
    assert_eq!(again, caps);
});
