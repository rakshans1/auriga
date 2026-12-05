//! auriga's wire protocol: the one set of types every UI builds against.
//!
//! Pure data: serde types and their JSON Schema. No runtime, no I/O. The same types are used
//! in-process (Rust), over the daemon's JSON-RPC surface, and in the generated schema.
//!
//! Layout:
//! - [`ids`]: opaque string ids (`ses_…`, `turn_…`, `req_…`).
//! - [`session`]: session info, the five-state vocabulary, policy, input.
//! - [`item`]: the things a turn is made of (messages, commands, file changes, requests, …).
//! - [`event`]: the ordered, cursor-addressed event stream.
//! - [`decision`]: answers to approvals and questions.
//! - [`failure`]: failure classes a UI can explain.
//! - [`rpc`]: JSON-RPC 2.0 envelope, method names, params and results.
//! - [`schema`]: JSON Schema for all of the above.

pub mod decision;
pub mod event;
pub mod failure;
pub mod ids;
pub mod item;
pub mod rpc;
pub mod schema;
pub mod session;

pub use decision::*;
pub use event::*;
pub use failure::*;
pub use ids::*;
pub use item::*;
pub use session::*;

/// Protocol version. Bumped on any breaking change to the wire shapes.
pub const PROTOCOL_VERSION: u32 = 1;
