//! Response body wrappers. They observe frames and never copy or change their bytes.

mod completion;
mod request;

pub use completion::{Completion, OpenExchange};
pub use request::RequestBody;
