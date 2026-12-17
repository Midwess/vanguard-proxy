//! Streaming request and response bodies, with filtering for internal trailer fields.

mod completion;
mod request;
mod response;

pub use completion::{Completion, OpenExchange, detach_header_values};
pub use request::RequestBody;
pub use response::ResponseBody;
