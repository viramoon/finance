//! Private same-user channel. Messages are a single newline-delimited JSON object.
use super::Query;
use anyhow::{Result, ensure};
use serde_json::Value;
use std::{
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Duration, timeout},
};

type Command = (Query, oneshot::Sender<Value>);

pub(super) struct Server {
    pub(super) rx: mpsc::Receiver<Command>,
    task: JoinHandle<()>,
    path: PathBuf,
    inode: u64,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
        if self
            .path
            .symlink_metadata()
            .is_ok_and(|m| m.ino() == self.inode && m.file_type().is_socket())
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

impl Server {
    // Called under the exclusive radar directory lease.
    pub(super) fn bind(dir: &Path) -> Result<Self> {
        let uid = rustix::process::geteuid().as_raw();
        let meta = dir.symlink_metadata()?;
        ensure!(
            dir.is_absolute()
                && dir.canonicalize()? == dir
                && meta.is_dir()
                && meta.uid() == uid
                && meta.mode() & 0o777 == 0o700,
            "private socket directory required"
        );
        let path = dir.join("theta-l1.sock");
        if let Ok(old) = path.symlink_metadata() {
            ensure!(
                old.file_type().is_socket() && old.uid() == uid && old.mode() & 0o777 == 0o600,
                "unsafe option socket"
            );
            fs::remove_file(&path)?;
        }
        let listener = UnixListener::bind(&path)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let inode = path.symlink_metadata()?.ino();
        let (tx, rx) = mpsc::channel(32);
        let task = tokio::spawn(async move {
            let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(32));
            while let Ok((stream, _)) = listener.accept().await {
                if !stream.peer_cred().is_ok_and(|cred| cred.uid() == uid) {
                    continue;
                }
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    continue;
                };
                let tx = tx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let _ = timeout(Duration::from_secs(1), serve(stream, tx)).await;
                });
            }
        });
        Ok(Self {
            rx,
            task,
            path,
            inode,
        })
    }
}

async fn serve(mut stream: UnixStream, tx: mpsc::Sender<Command>) -> Result<()> {
    let mut buf = Vec::new();
    BufReader::new((&mut stream).take(65536))
        .read_until(b'\n', &mut buf)
        .await?;
    ensure!(buf.last() == Some(&b'\n'), "incomplete request");
    let msg = serde_json::from_slice(&buf)?;
    let (reply, rx) = oneshot::channel();
    ensure!(tx.try_send((msg, reply)).is_ok(), "busy");
    let mut response = serde_json::to_vec(&rx.await?)?;
    response.push(b'\n');
    stream.write_all(&response).await?;
    Ok(())
}
