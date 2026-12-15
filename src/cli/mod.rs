pub(crate) mod args;
pub(crate) mod daemon_cmd;
pub(crate) mod doctor;
pub(crate) mod models;
pub(crate) mod once;
pub(crate) mod repl;
pub(crate) mod security_cmd;
pub(crate) mod snapshots;
pub(crate) mod tui_host;
pub(crate) mod workflow_cmd;

use ember::agent::Session;
use ember::approver::PolicyApprover;
use ember::config::{
    env_flag, resolve_data_dir, resolve_db_path, resolve_openrouter_key, resolve_user_skills_dir,
    AppConfig, BudgetConfig,
};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use args::Cli;
use doctor::run_doctor;
use models::run_list_models;
use once::{run_once, run_resume};
use repl::run_repl;
use tui_host::{run_tui, tui_tty_available};

pub(crate) const VERSION: &str = env!("CARGO_PKG_VERSION");

/// `build_config` error type: the security `ScopeError` when the
/// `security` feature is compiled in, an infallible `String` when
/// it is not (the mode-separation guard below is compiled out).
#[cfg(feature = "security")]
type BuildConfigError = ember::security::ScopeError;
#[cfg(not(feature = "security"))]
type BuildConfigError = String;

fn build_config(cli: &Cli) -> Result<AppConfig, BuildConfigError> {
    let data_dir = resolve_data_dir();
    let db_path = resolve_db_path(&data_dir);
    // Reciprocal mode-separation guard (P5 M1 B2): personal entrypoints
    // refuse before reading personal settings or creating the data dir
    // when the configured personal roots overlap the security roots.
    // A no-op when security mode is unused (disjoint sibling defaults).
    #[cfg(feature = "security")]
    ember::security::assert_mode_separation(
        &data_dir,
        &db_path,
        &ember::security::SecurityConfig::resolve(),
    )?;
    let workspace = cli
        .workspace
        .clone()
        .or_else(|| {
            std::env::var("EMBER_WORKSPACE")
                .ok()
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
    let fake = cli.fake || env_flag("EMBER_FAKE_MODEL");
    let permission_mode = cli
        .permission_mode
        .clone()
        .or_else(|| {
            std::env::var("EMBER_PERMISSION_MODE")
                .ok()
                .filter(|v| !v.is_empty())
        })
        .unwrap_or_else(|| "ask".to_string());
    let settings = {
        let path = data_dir.join("settings.json");
        match std::fs::read_to_string(&path) {
            Ok(text) => serde_json::from_str(&text).unwrap_or_default(),
            Err(_) => Default::default(),
        }
    };
    let _ = std::fs::create_dir_all(&data_dir);
    Ok(AppConfig {
        data_dir,
        db_path,
        workspace,
        user_skills_dir: resolve_user_skills_dir(),
        fake_model: fake,
        permission_mode,
        settings: Arc::new(Mutex::new(settings)),
        budget: BudgetConfig::from_env(),
    })
}

pub(crate) async fn run_async(cli: Cli) -> i32 {
    let config = match build_config(&cli) {
        Ok(c) => c,
        Err(e) => {
            // Sanitized boundary (T00b B4): the raw separation error
            // embeds configured absolute paths; print only the static
            // code/next guidance (cf. workflow_cmd.rs).
            #[cfg(feature = "security")]
            eprintln!(
                "personal: mode separation violated code={} next: {}",
                e.code(),
                e.next_action()
            );
            #[cfg(not(feature = "security"))]
            eprintln!("personal: {e}");
            return 1;
        }
    };
    if cli.doctor {
        return run_doctor(&config, cli.provider.clone(), cli.model.clone()).await;
    }
    if cli.list_models {
        return run_list_models(&config, cli.models_limit, cli.provider.clone()).await;
    }

    // P4 M3: the TUI path gets a TuiApprover (dialog over the
    // ratatui UI, identical bound audit); every other path keeps
    // PolicyApprover on /dev/tty, fail-closed, exactly as before.
    let tui_path = cli.once.is_none() && !cli.resume && tui_tty_available();
    let approval_slot: Option<Arc<ember::tui::ApprovalSlot>> =
        tui_path.then(|| Arc::new(ember::tui::ApprovalSlot::new()));
    let approver: Arc<dyn ember::approver::Approver> = match &approval_slot {
        Some(slot) => Arc::new(ember::tui::TuiApprover {
            mode: config.permission_mode.clone(),
            audit_path: Some(config.data_dir.join("approvals.log")),
            slot: slot.clone(),
        }),
        None => Arc::new(PolicyApprover {
            mode: config.permission_mode.clone(),
            audit_path: Some(config.data_dir.join("approvals.log")),
        }),
    };

    let was_fake = config.fake_model;
    let session = Session::start(config, approver, cli.provider.clone(), cli.model.clone()).await;
    let mut session = match session {
        Ok(s) => s,
        Err(e) => {
            eprintln!("failed to start Ember: {e}");
            if !was_fake && resolve_openrouter_key().is_none() {
                eprintln!("hint: set OPENROUTER_API_KEY or run with --fake for the offline scripted model");
            }
            return 1;
        }
    };

    let code = if let Some(prompt) = cli.once.as_deref() {
        run_once(&mut session, prompt).await
    } else if cli.resume {
        run_resume(&mut session).await
    } else if !tui_tty_available() {
        // Non-TTY stdin/stdout: legacy rustyline REPL, bytes unchanged
        // (T7 parity). The transitional escape-hatch flag was removed
        // in P4 M4; there is no flag-selected REPL any more.
        run_repl(&mut session).await
    } else {
        match run_tui(session, approval_slot).await {
            (Some(returned), code) => {
                session = returned;
                code
            }
            (None, code) => return code,
        }
    };

    session.shutdown().await;
    code
}
