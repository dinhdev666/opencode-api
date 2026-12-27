//! Process entry point for the OpenCode API gateway.
//!
//! The gateway server is assembled in later migration tasks. Until then the
//! binary reports the crate version.

fn main() {
    println!("{} {}", env!("CARGO_PKG_NAME"), opencode_api::VERSION);
}
