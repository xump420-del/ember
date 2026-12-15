pub(crate) fn run_daemon_cli(args: &[String]) -> i32 {
    let Some(command) = args.first().map(String::as_str) else {
        print_usage();
        return 2;
    };
    let result = match command {
        "daemon" => run_daemon(&args[1..]),
        "status" => run_client("status", None, &args[1..]),
        "pause" => pause(&args[1..]),
        "resume" => resume(&args[1..]),
        "events" => events(&args[1..]),
        "shutdown" => run_client("shutdown", None, &args[1..]),
        _ => {
            print_usage();
            return 2;
        }
    };
    match result {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("ember: {error}");
            1
        }
    }
}

fn run_daemon(args: &[String]) -> Result<(), String> {
    if args.iter().any(|arg| arg != "--foreground") {
        return Err("usage: ember daemon [--foreground]".into());
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("cannot start tokio runtime: {error}"))?;
    runtime
        .block_on(ember::daemon::run_foreground())
        .map_err(|error| error.to_string())
}

fn run_client(command: &str, limit: Option<usize>, args: &[String]) -> Result<(), String> {
    if !args.is_empty() {
        return Err(format!("unexpected argument: {}", args[0]));
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("cannot start tokio runtime: {error}"))?;
    let response = runtime
        .block_on(ember::daemon::send_control(command, limit))
        .map_err(|error| error.to_string())?;
    println!("{}", serde_json::to_string_pretty(&response).map_err(|error| error.to_string())?);
    Ok(())
}

fn pause(args: &[String]) -> Result<(), String> {
    if args.len() != 1 || args[0] != "--all" {
        return Err("usage: ember pause --all (run-level pause is not yet wired to a run registry)".into());
    }
    run_client("global.pause", None, &[])
}

fn resume(args: &[String]) -> Result<(), String> {
    if args.len() != 1 || args[0] != "--all" {
        return Err("usage: ember resume --all (run-level resume is not yet wired to a run registry)".into());
    }
    run_client("global.resume", None, &[])
}

fn events(args: &[String]) -> Result<(), String> {
    let mut limit = 20usize;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--limit" => {
                index += 1;
                let value = args.get(index).ok_or("--limit requires a number")?;
                limit = value.parse().map_err(|_| "--limit must be a positive integer")?;
                if limit == 0 {
                    return Err("--limit must be a positive integer".into());
                }
            }
            other => return Err(format!("unsupported events option: {other}")),
        }
        index += 1;
    }
    run_client("events.tail", Some(limit.min(100)), &[])
}

fn print_usage() {
    eprintln!("Usage: ember daemon [--foreground] | status | pause --all | resume --all | events [--limit N] | shutdown");
}
