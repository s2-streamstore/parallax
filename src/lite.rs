//! A local, disk-backed S2 Lite shared by every parallax command.
//!
//! S2 Lite is compiled into parallax; no S2 CLI is needed. One server per
//! `PARALLAX_HOME`. It is started on first use as a detached `parallax lite serve`, and keeps running so experiments survive between commands.
//! `parallax lite stop` shuts it down; the data stays on disk.

use std::{fs, os::unix::process::CommandExt, path::PathBuf, process::Stdio, time::Duration};

use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    store::{home, wait_port},
};

#[derive(Serialize, Deserialize)]
pub struct State {
    pub pid: u32,
    pub port: u16,
    pub root: PathBuf,
}

fn state_path() -> PathBuf {
    home().join("lite.json")
}

pub fn root() -> PathBuf {
    home().join("lite")
}

pub fn read_state() -> Option<State> {
    serde_json::from_slice(&fs::read(state_path()).ok()?).ok()
}

fn alive(pid: u32) -> bool {
    // Signal 0 checks existence without touching the process.
    unsafe { libc::kill(pid as i32, 0) == 0 }
}

/// Return the port of a running local server, starting one if needed.
pub async fn ensure() -> Result<u16> {
    if let Some(s) = read_state()
        && alive(s.pid)
        && wait_port(s.port, 1).await
    {
        return Ok(s.port);
    }
    fs::create_dir_all(root())?;
    // Only one process may open the data directory. Serialize startup.
    let lock = home().join("lite.lock");
    let mut held = false;
    for _ in 0..200 {
        match fs::File::create_new(&lock) {
            Ok(_) => {
                held = true;
                break;
            }
            Err(_) => {
                if let Some(s) = read_state()
                    && alive(s.pid)
                    && wait_port(s.port, 1).await
                {
                    return Ok(s.port);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    if !held {
        // A crashed starter left the lock behind.
        let _ = fs::remove_file(&lock);
        fs::File::create_new(&lock)?;
    }
    let result = start().await;
    let _ = fs::remove_file(&lock);
    result
}

async fn start() -> Result<u16> {
    let port = std::env::var("PARALLAX_LITE_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or_else(|| {
            std::net::TcpListener::bind("127.0.0.1:0")
                .and_then(|l| l.local_addr())
                .map(|a| a.port())
                .unwrap_or(7311)
        });
    let log = fs::File::create(home().join("lite.log"))?;
    // Run the embedded S2 Lite as a detached copy of this binary.
    let exe = std::env::current_exe()?;
    let child = std::process::Command::new(exe)
        .args(["lite", "serve", "--port", &port.to_string(), "--root"])
        .arg(root())
        .env_remove("S2LITE_INIT_FILE")
        .env_remove("S2_ACCESS_TOKEN")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(log)
        .process_group(0)
        .spawn()
        .map_err(|e| Error::Config(format!("could not start the local S2 Lite: {e}")))?;
    let state = State {
        pid: child.id(),
        port,
        root: root(),
    };
    if !wait_port(port, 200).await {
        return Err(Error::Config(format!(
            "S2 Lite did not start; see {}",
            home().join("lite.log").display()
        )));
    }
    fs::write(state_path(), serde_json::to_vec_pretty(&state)?)?;
    eprintln!(
        "started local S2 Lite on 127.0.0.1:{port} (data in {})",
        root().display()
    );
    Ok(port)
}

/// Serve S2 Lite in this process until killed (the detached server).
pub async fn serve(port: u16, root: std::path::PathBuf) -> Result<()> {
    #[derive(clap::Parser)]
    struct Lite {
        #[command(flatten)]
        args: s2_lite::server::LiteArgs,
    }
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let lite = <Lite as clap::Parser>::try_parse_from([
        "s2-lite".into(),
        "--bind-address".into(),
        "127.0.0.1".into(),
        "--port".into(),
        port.to_string().into(),
        "--local-root".into(),
        root.into_os_string(),
        "--no-dashboard".into(),
    ] as [std::ffi::OsString; 8])
    .map_err(|e| Error::Config(format!("S2 Lite arguments: {e}")))?;
    s2_lite::server::run(lite.args)
        .await
        .map_err(|e| Error::Config(format!("S2 Lite stopped: {e}")))
}

pub fn stop() -> Result<bool> {
    let Some(s) = read_state() else {
        return Ok(false);
    };
    let was = alive(s.pid);
    if was {
        unsafe { libc::kill(s.pid as i32, libc::SIGTERM) };
    }
    let _ = fs::remove_file(state_path());
    Ok(was)
}
