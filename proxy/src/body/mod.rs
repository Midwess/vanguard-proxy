//! Response body wrappers. They observe frames and never copy or change their bytes.

mod completion;
mod request;
mod response;

pub use completion::{Completion, OpenExchange, detach_header_values};
pub use request::RequestBody;
pub use response::ResponseBody;
