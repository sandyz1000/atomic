//! Registry integrity: hand-registered ops fingerprint with a real hash (C12) and shuffle keys
//! stay distinct for types that share a name (C14).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::any::TypeId;

use atomic_compute::registry::{
    REGISTRY_FINGERPRINT, SHUFFLE_KEY_REGISTRY, TASK_REGISTRY, effective_body_hash,
};

mod first {
    pub type Key = u32;
    atomic_compute::register_shuffle_map!(Key, u32);
}

mod second {
    pub type Key = String;
    atomic_compute::register_shuffle_map!(Key, u32);
}

#[test]
fn test_hand_registered_hashed() {
    let hand_registered: Vec<_> = TASK_REGISTRY
        .values()
        .filter(|entry| entry.body_hash == 0)
        .collect();
    assert!(
        !hand_registered.is_empty(),
        "the shuffle registrations above are hand-registered"
    );
    for entry in hand_registered {
        assert_ne!(
            effective_body_hash(entry),
            0,
            "{} contributes nothing to the fingerprint",
            entry.task_name
        );
    }
}

#[test]
fn test_fingerprint_stable() {
    assert_ne!(*REGISTRY_FINGERPRINT, 0);
    assert_eq!(*REGISTRY_FINGERPRINT, *REGISTRY_FINGERPRINT);
}

#[test]
fn test_shuffle_keys_distinct() {
    let first = SHUFFLE_KEY_REGISTRY
        .get(&TypeId::of::<(first::Key, u32)>())
        .copied()
        .expect("first registered");
    let second = SHUFFLE_KEY_REGISTRY
        .get(&TypeId::of::<(second::Key, u32)>())
        .copied()
        .expect("second registered");
    assert_ne!(
        first, second,
        "same token text must not share a dispatch key"
    );
    assert!(TASK_REGISTRY.contains_key(first));
    assert!(TASK_REGISTRY.contains_key(second));
    assert_ne!(
        TASK_REGISTRY[first].handler as usize, TASK_REGISTRY[second].handler as usize,
        "each key dispatches to its own handler"
    );
}
