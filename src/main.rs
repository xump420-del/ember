//! Ember CLI.
//!
//! Modes:
//! - (default) interactive TUI on a TTY (P4); legacy REPL on non-TTY stdin/stdout,
//!   with `/model`, `/status`, `/tools`, `/new`, `/help`, `/exit`
//! - `--once "<prompt>"`  send one prompt, print the reply, exit
//! - `--resume`           reconcile pending durable jobs for the saved thread and exit
//! - `--doctor`           environment/provider checks (secrets redacted)
//! - `--models`           list live tool-capable models from the selected provider
//! - `update [--check|--force]`  self-update from GitHub releases (`--check` reports only)
//! - `--version`          print the ember version and exit
//! - `__job-worker ...`   detached worker process for `run_delayed_job` (internal)

#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::todo,
    clippy::dbg_macro,
    unsafe_op_in_unsafe_fn
)]
// T00 Q2 selective pedantic lints (whole pedantic group not enabled).
// T00b B5: `needless_pass_by_value` enabled (see src/lib.rs).
#![deny(
    clippy::redundant_clone,
    clippy::inefficient_to_string,
    clippy::semicolon_if_nothing_returned,
    clippy::needless_pass_by_value
)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

mod cli;

use ember::provider::SCRIPTED_MODEL_ID;
use ember::tools::job::run_job_worker;
use std::io::Write;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    // Internal worker mode: must not start the agent runtime.
    if args.get(1).map(|s| s.as_str()) == Some("__job-worker") {
        std::process::exit(run_job_worker(&args[2..]));
    }
    // P5 security mode (M1): intercepted before parse_cli/agent runtime,
    // like `workflow`. Never resolves personal credentials or personal Db.
    // T00 Q11: frozen behind the `security` cargo feature (default off).
    #[cfg(feature = "security")]
    if args.get(1).map(|s| s.as_str()) == Some("security") {
        std::process::exit(cli::security_cmd::run_security_cli(&args[2..]));
    }
    #[cfg(not(feature = "security"))]
    if args.get(1).map(|s| s.as_str()) == Some("security") {
        eprintln!("ember: security mode is not compiled in (build with --features security)");
        std::process::exit(2);
    }
    // P2 workflow mode: must not start the agent runtime.
    if args.get(1).map(|s| s.as_str()) == Some("workflow") {
        std::process::exit(cli::workflow_cmd::run_workflow_cli(&args[2..]));
    }
    // T01 daemon control commands run without starting an agent session.
    if matches!(args.get(1).map(String::as_str), Some("daemon" | "status" | "pause" | "resume" | "events" | "shutdown")) {
        std::process::exit(cli::daemon_cmd::run_daemon_cli(&args[1..]));
    }
    let _ = std::io::stdout().flush();
    let cli = match cli::args::parse_cli(&args[1..]) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            cli::args::print_help();
            std::process::exit(2);
        }
    };
    if cli.help {
        cli::args::print_help();
        return;
    }
    if cli.version {
        println!("ember {}", cli::VERSION);
        return;
    }
    // Self-update mode: must not start the agent runtime/session.
    let update_args = cli.update.then_some((cli.update_check, cli.update_force));
    // Keep referenced constants honest about the default provider wiring.
    let _ = SCRIPTED_MODEL_ID;
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("ember: cannot start tokio runtime: {e}");
            std::process::exit(2);
        }
    };
    let local = tokio::task::LocalSet::new();
    let code = local.block_on(&runtime, async move {
        match update_args {
            Some((check, force)) => ember::update::run_update_cli(check, force).await,
            None => cli::run_async(cli).await,
        }
    });
    std::process::exit(code);
}
