//! OpenAI-compatible API surface adapters.

pub mod chat;
pub mod completions;
pub mod embeddings;
pub mod input_tokens;
pub mod models;
pub mod responses;
pub mod shared;
mod sse_support;

pub use chat::register_openai_chat_routes;
pub use completions::register_openai_completion_routes;
pub use embeddings::register_openai_embedding_routes;
pub use input_tokens::register_openai_input_token_routes;
pub use models::register_openai_model_routes;
pub use responses::register_openai_responses_routes;
