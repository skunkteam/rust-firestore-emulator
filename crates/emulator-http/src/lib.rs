#![cfg_attr(test, allow(unused_crate_dependencies))]

pub use routes::RouterBuilder;
pub use telemetry::{GrpcRpcSnapshot, RpcOutcomeCounts};

mod error;
mod routes;
mod telemetry;
