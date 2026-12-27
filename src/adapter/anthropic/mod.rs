//! Anthropic-compatible API surface adapters.
//!
//! Port of `src/adapter/anthropic/*.ts`: the Messages endpoint and its
//! token-counting companion both share the parser, normaliser and response
//! shapers in [`messages`].

pub mod count_tokens;
pub mod messages;

pub use count_tokens::register_anthropic_count_token_routes;
pub use messages::register_anthropic_message_routes;
