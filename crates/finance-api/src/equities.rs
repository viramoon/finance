//! Optional EQUS writer for the existing production host. It has its own
//! database and restart loop. It never owns the radar directory or socket.
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{process::Command, sync::watch};

pub(super) struct Writer {
    root: PathBuf,
    python: PathBuf,
    package: PathBuf,
    config: PathBuf,
}

impl Writer {
    pub(super) fn configured(root: &Path, config_dir: &Path) -> Option<Self> {
        let config = std::env::var_os("FINANCE_DATABENTO_FILE")
            .map(PathBuf::from)
            .unwrap_or_else(|| root.join("market-radar/databento.json"));
        // Opt in by provisioning a separate, private grant. The Python child
        // also validates owner, permissions, content and individual rights.
        if !config.exists() {
            return None;
        }
        let package = config_dir.parent()?.join("python");
        let python = std::env::var_os("FINANCE_PYTHON")
            .map(PathBuf::from)
            .unwrap_or_else(|| "python3".into());
        Some(Self {
            root: root.into(),
            python,
            package,
            config,
        })
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(&self.python);
        // Do not pass IB credentials, gateway mode or account identifiers
        // to an independent provider process.
        cmd.env_clear();
        for name in [
            "HOME",
            "PATH",
            "LANG",
            "LD_LIBRARY_PATH",
            "FINANCE_SOURCE_OBSERVATIONS",
            "FINANCE_BACKFILL_HEALTH",
        ] {
            if let Some(value) = std::env::var_os(name) {
                cmd.env(name, value);
            }
        }
        cmd.env("PYTHONPATH", &self.package)
            .args([
                "-P",
                "-B",
                "-m",
                "fertile_finance.runtime.ingest",
                "--data-root",
            ])
            .arg(&self.root)
            .args(["databento", "--config"])
            .arg(&self.config)
            .args(["--follow", "--parent-pid"])
            .arg(std::process::id().to_string())
            .stdin(Stdio::null())
            .kill_on_drop(true);
        cmd
    }

    pub(super) async fn supervise(self, mut stop: watch::Receiver<bool>) {
        while !*stop.borrow() && self.config.exists() {
            match self.command().spawn() {
                Ok(mut child) => {
                    tokio::select! {
                        _ = stop.changed() => {
                            // Only the process we spawned. Let the worker close
                            // DBN streams before falling back to a bounded reap.
                            if let Some(pid) = child.id().and_then(|id| rustix::process::Pid::from_raw(id as i32)) {
                                let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
                            }
                            if tokio::time::timeout(Duration::from_secs(5), child.wait()).await.is_err() {
                                let _ = child.kill().await;
                            }
                            return;
                        }
                        _ = child.wait() => eprintln!("Databento writer stopped, retrying"),
                    }
                }
                Err(_) => eprintln!("Databento writer unavailable, retrying"),
            }
            tokio::select! {
                _ = stop.changed() => return,
                _ = tokio::time::sleep(Duration::from_secs(60)) => {}
            }
        }
    }
}
