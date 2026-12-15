// T00 Q2 lint baseline: no unwrap/expect/panic outside tests
// (the Q9 sweep cleared production code; this keeps it cleared).
// Tests may unwrap/expect freely.
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::todo,
    clippy::dbg_macro,
    unsafe_op_in_unsafe_fn
)]
// T00 Q2 selective pedantic lints (whole pedantic group not enabled).
// T00b B5: `needless_pass_by_value` enabled — sites borrow (or the
// small param-bundle types are `Copy`); no module-wide exceptions.
#![deny(
    clippy::redundant_clone,
    clippy::inefficient_to_string,
    clippy::semicolon_if_nothing_returned,
    clippy::needless_pass_by_value
)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

pub mod agent;
pub mod approver;
pub mod backup;
pub mod config;
pub mod daemon;
pub mod dispatcher;
pub mod ingress;
pub mod migrate;
pub mod picker;
pub mod provider;
#[cfg(feature = "security")]
pub mod security;
#[cfg(feature = "security")]
pub mod security_catalog;
#[cfg(feature = "security")]
pub mod security_service;
#[cfg(feature = "security")]
pub mod security_skills;
pub mod skills;
pub mod store;
pub mod sys;
pub mod tools;
pub mod tui;
pub mod update;
pub mod workflow;
