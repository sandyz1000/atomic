#![no_main]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_data::distributed::{ShuffleReducePayload, WireDecode, WireEncode};
use libfuzzer_sys::fuzz_target;

// Decoding must not panic, and a payload that decodes (any reduce kind, one or two inputs)
// must encode and decode again to the same value: the scheduler rewrites the locations of
// every input and sends the payload back out.
fuzz_target!(|data: &[u8]| {
    if let Ok(payload) = ShuffleReducePayload::decode_wire(data) {
        let bytes = payload.encode_wire().expect("a decoded payload encodes");
        let again = ShuffleReducePayload::decode_wire(&bytes).expect("an encoded payload decodes");
        assert_eq!(again, payload);
    }
});
