use crate::source::{Bar, Watermarks};
use anyhow::{Context, Result, bail};
use std::{
    env,
    ffi::OsString,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::timeout,
};

pub struct Store {
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    deadline: Duration,
    pub marks: Watermarks,
}

/// Keep the process handle independent of the pipes borrowed during an append.
pub struct Writer(Child);

impl Writer {
    /// The collector owns stdin. Only its orderly completion may end the writer.
    pub async fn supervise(mut self, collector: impl Future<Output = Result<()>>) -> Result<()> {
        tokio::select! {
            biased;
            status = self.0.wait() => {
                bail!("catalog writer exited unexpectedly ({}); restart to reconcile durable files", status?);
            }
            result = collector => result?,
        }
        let code = self.0.wait().await?;
        anyhow::ensure!(code.success(), "writer exited: {code}");
        Ok(())
    }
}

impl Store {
    pub async fn start(
        catalog: &Path,
        state: &Path,
        spec: &str,
        source: &str,
        deadline: Duration,
    ) -> Result<(Self, Writer)> {
        let python = env::var_os("FINANCE_PYTHON").unwrap_or_else(|| {
            let base = env::var_os("FINANCE_BUILD_ROOT")
                .unwrap_or_else(|| OsString::from("/home/box/fertile/cache/finance"));
            PathBuf::from(base).join("venv/bin/python").into_os_string()
        });
        let mut child = Command::new(python)
            .args([
                "-u",
                "python/fertile_finance/collector_store.py",
                "--managed",
            ])
            .arg(catalog)
            .arg(state)
            .arg(spec)
            .arg(source)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("start Nautilus catalog writer")?;
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let mut store = Self {
            input,
            output,
            deadline,
            marks: Watermarks::new(),
        };
        timeout(deadline, store.ack())
            .await
            .context("catalog writer startup timed out")??;
        Ok((store, Writer(child)))
    }
    async fn ack(&mut self) -> Result<()> {
        let mut response = String::new();
        if self.output.read_line(&mut response).await? == 0 {
            bail!("catalog writer closed its output");
        }
        self.marks = serde_json::from_str(&response).context("invalid writer acknowledgement")?;
        Ok(())
    }
    pub async fn flush(&mut self, bars: &mut Vec<Bar>) -> Result<()> {
        if bars.is_empty() {
            return Ok(());
        }
        let mut data = serde_json::to_vec(bars)?;
        data.push(b'\n');
        timeout(self.deadline, async {
            self.input.write_all(&data).await?;
            self.input.flush().await?;
            self.ack().await
        })
        .await
        .context("catalog writer batch timed out")??;
        anyhow::ensure!(
            bars.iter().all(|bar| self
                .marks
                .get(&bar.instrument)
                .is_some_and(|ts| *ts >= bar.ts_ns)),
            "catalog writer did not confirm every submitted bar"
        );
        bars.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::pending;

    #[tokio::test]
    async fn successful_exit_before_the_collector_finishes_is_still_fatal() {
        let writer = Writer(Command::new("true").spawn().unwrap());
        let error = timeout(Duration::from_secs(5), writer.supervise(pending()))
            .await
            .expect("writer exit must wake an idle collector")
            .unwrap_err();
        assert!(error.to_string().contains("exited unexpectedly"));
    }
}
