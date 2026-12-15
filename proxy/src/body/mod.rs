//! Response body wrappers. They observe frames and never copy or change their bytes.

mod completion;

pub use completion::{Completion, OpenExchange};
