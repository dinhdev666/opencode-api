//! Bounded in-memory Responses conversation state.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use opencode_api::response_state::{ResponseStateOptions, ResponseStateStore};
use opencode_api::types::{InternalMessage, MessageRole};

fn user(text: &str) -> InternalMessage {
    InternalMessage {
        role: MessageRole::User,
        text: text.to_string(),
        ..Default::default()
    }
}

#[test]
fn stores_responses_by_owner_with_ttl_and_conversation_lookup() {
    let now = Arc::new(AtomicI64::new(1_000));
    let clock = now.clone();
    let store = ResponseStateStore::with_options(ResponseStateOptions {
        max_entries: Some(2),
        ttl_ms: Some(100),
        now: Some(Arc::new(move || clock.load(Ordering::SeqCst))),
    });
    store.put(
        "resp_1",
        "owner-a",
        Some("conv_1"),
        vec![user("hello"), user("world")],
    );
    assert_eq!(
        store.get("resp_1", "owner-a").expect("owned").len(),
        2
    );
    assert!(store.get("resp_1", "owner-b").is_none());
    assert_eq!(
        store
            .conversation("owner-a", "conv_1")
            .expect("conversation")
            .len(),
        2
    );
    assert!(store.conversation("owner-b", "conv_1").is_none());

    store.put("resp_2", "owner-a", None, vec![user("two")]);
    store.put("resp_3", "owner-a", None, vec![user("three")]);
    assert!(store.get("resp_1", "owner-a").is_none());
    assert!(store.get("resp_2", "owner-a").is_some());
    assert!(store.get("resp_3", "owner-a").is_some());

    now.store(1_101, Ordering::SeqCst);
    assert!(store.get("resp_3", "owner-a").is_none());
    assert!(store.conversation("owner-a", "conv_1").is_none());
}
