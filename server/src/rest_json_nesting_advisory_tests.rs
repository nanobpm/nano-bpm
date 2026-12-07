//! RUSTSEC-2026-0650 / RUSTSEC-2026-0649 (#2617): REST request bodies are
//! parsed by axum's `Json` extractor (serde_json). Nesting under the private
//! `$serde_json::private::RawValue` key used to bypass serde_json's 128-level
//! recursion limit, so an untrusted body could overflow the stack. The
//! extractor must reject such a body with an error, on a deliberately small
//! stack.

use axum::Json;
use serde_json::Value;

const LAYERS: usize = 8;

fn nested_raw_value_payload() -> Vec<u8> {
    // Upstream regression shape (serde-rs/json#1383): each layer is the
    // private RawValue key whose *string* holds 120 nested arrays wrapping
    // the previous layer, so every layer restarts the 128-deep budget.
    let mut nested = "1".to_string();
    for _ in 0..LAYERS {
        let text = format!("{}{nested}{}", "[".repeat(120), "]".repeat(120))
            .replace('\\', "\\u005c")
            .replace('"', "\\u0022");
        nested = format!(r#"{{"$serde_json::private::RawValue":"{text}"}}"#);
    }
    nested.into_bytes()
}
fn on_small_stack(f: impl FnOnce() -> bool + Send + 'static) -> bool {
    std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(f)
        .expect("spawn")
        .join()
        .expect("request-body parsing must not overflow the stack")
}

#[test]
fn json_body_extractor_rejects_nested_private_raw_value() {
    let body = nested_raw_value_payload();
    assert!(on_small_stack(
        move || Json::<Value>::from_bytes(&body).is_err()
    ));
}

#[test]
fn optional_json_body_extractor_rejects_nested_private_raw_value() {
    let body = nested_raw_value_payload();
    assert!(on_small_stack(move || Json::<Option<Value>>::from_bytes(
        &body
    )
    .is_err()));
}
