mod attach;
mod build_json;
mod ca;
mod chunker;
mod chunkio;
mod chunkstore;
mod config;
mod errors;
mod fsutil;
mod hub;
mod nar;
mod netpolicy;
mod proto;
mod rt;
mod sd;
mod sockpath;
mod store;
mod tailscale;
mod tmpdir;
mod worker;

#[cfg(target_os = "linux")]
use std::env;
#[cfg(test)]
use std::error;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::process::ExitCode;
#[cfg(test)]
use std::thread;

use clap::{Parser, Subcommand};
use errors::{Error, err_ctx, err_msg};

/// RBE-style remote build execution for Nix, driven by the
/// `external-builders` experimental feature.
#[derive(Parser)]
#[command(name = "tribuchet", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// External-builders shim invoked by Nix; forwards the build to the hub.
    Attach {
        /// Path to the build.json written by Nix.
        build_json: PathBuf,
        /// Hub unix socket.
        #[arg(long, default_value = "/run/tribuchet/hub.sock")]
        socket: PathBuf,
    },
    /// Scheduler and NAR relay; runs next to nix-daemon.
    Hub {
        /// TOML configuration file.
        #[arg(long, default_value = "/etc/tribuchet/hub.toml")]
        config: PathBuf,
    },
    /// Build worker; dials the hub and executes sandboxed builds.
    Worker {
        /// TOML configuration file; re-read on every reload.
        #[arg(long, default_value = "/etc/tribuchet/worker.toml")]
        config: PathBuf,
    },
    /// Certificate authority management (init CA, issue worker certs).
    Ca {
        #[command(subcommand)]
        action: ca::CaAction,
    },
    /// Per-uid build agent, one per pool user.
    Agent {
        /// Unix socket to bind when not socket-activated.
        #[arg(long)]
        socket: Option<PathBuf>,
        /// Inherited listening socket (worker-spawned agents).
        #[arg(long)]
        listen_fd: Option<i32>,
        /// Directory for per-build scratch dirs.
        #[arg(long)]
        state_dir: PathBuf,
        /// Uid allowed to lease builds (the worker user).
        #[arg(long)]
        worker_uid: Option<u32>,
        /// First uid of the agent's 65536-uid block (Linux).
        #[arg(long)]
        uid_base: Option<u32>,
        /// The agent owns its uid even without socket activation.
        #[arg(long)]
        dedicated_uid: bool,
    },
    /// systemd generator: want one agent socket per CPU, and a spare.
    AgentGenerator {
        /// Unit the sockets are ordered before and wanted by, e.g. tribuchet-worker.service.
        #[arg(long)]
        worker_unit: String,
        /// Socket template, e.g. tribuchet-agent@.socket.
        #[arg(long)]
        template: String,
        /// Upper bound on the count.
        #[arg(long)]
        max: Option<usize>,
        /// normal, early and late output directories passed by systemd.
        dirs: Vec<PathBuf>,
    },
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("tribuchet: {}", errors::chain(&e));
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Error> {
    // Builds re-exec this binary as the sandbox setup stage; divert
    // before clap and tracing touch anything.
    #[cfg(target_os = "linux")]
    if env::args().nth(1).as_deref() == Some(worker::sandbox::SETUP_STAGE_ARG) {
        worker::sandbox::setup_stage();
    }
    // Same for the build agent's userns filesystem helper.
    #[cfg(target_os = "linux")]
    if env::args().nth(1).as_deref() == Some(worker::agent::FS_HELPER_ARG) {
        worker::agent::fs_helper_stage();
    }
    // And for the agent's userns holder child.
    #[cfg(target_os = "linux")]
    if env::args().nth(1).as_deref() == Some(worker::USERNS_HOLD_ARG) {
        worker::userns_hold_stage();
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Command::Attach { build_json, socket } => attach::run(&build_json, &socket),
        Command::Hub { config } => {
            let cfg: config::HubConfig = config::load(&config)?;
            hub::run(cfg)
        }
        Command::Worker { config } => {
            let mut cfg: config::WorkerConfig = config::load(&config)?;
            cfg.apply_env_overrides();
            tracing::info!(?cfg, "worker configuration");
            worker::run(cfg)
        }
        Command::Ca { action } => Ok(ca::run(action)?),
        Command::Agent {
            socket,
            listen_fd,
            state_dir,
            worker_uid,
            uid_base,
            dedicated_uid,
        } => Ok(worker::agent::run(&worker::agent::Options {
            socket,
            listen_fd,
            state_dir,
            worker_uid,
            uid_base,
            dedicated_uid,
        })?),
        Command::AgentGenerator {
            worker_unit,
            template,
            max,
            dirs,
        } => agent_generator(&worker_unit, &template, max, &dirs),
    }
}

fn agent_generator(
    worker_unit: &str,
    template: &str,
    max: Option<usize>,
    dirs: &[PathBuf],
) -> Result<(), Error> {
    let out = dirs
        .first()
        .ok_or_else(|| err_msg("systemd passes the output directory"))?;
    let (prefix, suffix) = template
        .split_once("@.")
        .ok_or_else(|| err_msg("template must look like name@.socket"))?;
    let mut n = config::auto_agents();
    if let Some(max) = max {
        n = n.min(max);
    }
    for wants in [
        "sockets.target.wants".to_string(),
        format!("{worker_unit}.wants"),
    ] {
        let dir = out.join(wants);
        fs::create_dir_all(&dir).map_err(err_ctx(format!("mkdir {}", dir.display())))?;
        for i in 1..=n {
            let link = dir.join(format!("{prefix}@{i}.{suffix}"));
            symlink(format!("../{template}"), &link)
                .map_err(err_ctx(format!("symlink {}", link.display())))?;
        }
    }
    Ok(())
}

/// The generator wants one agent socket per CPU, and a spare.
#[test]
fn generator_wants_an_agent_per_cpu_and_a_spare() -> Result<(), Box<dyn error::Error>> {
    let out = tempfile::tempdir()?;
    agent_generator("w.service", "a@.socket", None, &[out.path().to_path_buf()])?;
    let cpus = thread::available_parallelism()?.get();
    for wants in ["sockets.target.wants", "w.service.wants"] {
        let n = fs::read_dir(out.path().join(wants))?.count();
        assert_eq!(n, cpus + 1, "agent sockets {wants} wants");
    }
    Ok(())
}
