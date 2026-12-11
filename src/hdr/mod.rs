//! The crate's public interface. Every name a client imports is listed here
//! and reached at the crate root.

// The util and what it is built from.
pub use crate::util::{LogConfig, LogsUtil, MetricExport, StreamNaming};

// The context view, with the items `define_ctx_view!` generates next to it.
pub use crate::context::*;

// The seam between the util and the AWS SDK, which a test swaps.
pub use crate::util::backend::{CtxHasLogsBackend, LogsBackend};

// Errors.
pub use crate::errors::{CloudWatchCalloutError, CloudWatchInvalidOperation, LogGroupNotFound};
