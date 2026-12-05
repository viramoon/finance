use finance_ib::{
    ConnectionManager, IbConfig, IbTransport, Transport,
    entitlements::{ProbeOptions, ProbeReport, USAGE, probe_entitlements},
    historical::{MINUTE_DECIMAL_POLICY, MinuteRequest},
};
use std::{
    env,
    ffi::OsStr,
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
    time::Instant,
};

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    if let [command, rest @ ..] = args.as_slice()
        && command == "entitlements"
    {
        // The private probe emits only its allowlisted report. Leave SDK logging disabled.
        return entitlement_probe(rest).await;
    }
    let args: Option<Vec<_>> = args.iter().map(|arg| arg.to_str()).collect();
    match args.as_deref() {
        Some(["probe"]) => connection_probe().await,
        Some(["historical-minute", "--allow-download", symbol, start, end]) => {
            tracing_subscriber::fmt()
                .json()
                .with_writer(std::io::stderr)
                .init();
            historical_minute(symbol, start, end).await
        }
        _ => {
            eprintln!(
                "usage: finance-ib probe | historical-minute --allow-download SYMBOL START_UNIX END_UNIX | {USAGE}"
            );
            ExitCode::FAILURE
        }
    }
}

fn probe_opted_in() -> bool {
    if env::var_os("IB_LIVE_TEST").as_deref() == Some(OsStr::new("1")) {
        return true;
    }
    eprintln!("IB_PROBE_OPT_IN_REQUIRED: the private IBKR probe requires IB_LIVE_TEST=1");
    false
}

async fn entitlement_probe(args: &[std::ffi::OsString]) -> ExitCode {
    if args == ["--help"] {
        println!("usage: {USAGE}\nRequires IB_LIVE_TEST=1 and a read-only IB Gateway.");
        return ExitCode::SUCCESS;
    }
    let Some(options) = ProbeOptions::parse(args) else {
        eprintln!("usage: {USAGE}");
        return ExitCode::FAILURE;
    };
    if !probe_opted_in() {
        return ExitCode::FAILURE;
    }
    let report = probe_entitlements(options).await;
    write_entitlement_report(&report, io::stdout().lock())
}

fn write_entitlement_report(report: &ProbeReport, mut output: impl Write) -> ExitCode {
    writeln!(
        output,
        "{}",
        serde_json::to_string(report).expect("serializable report")
    )
    .expect("write entitlement report");
    if report.failure.is_some() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

async fn connection_probe() -> ExitCode {
    if !probe_opted_in() {
        return ExitCode::FAILURE;
    }
    let start = Instant::now();
    let result = async {
        let manager = ConnectionManager::new(IbConfig::load()?, IbTransport)?;
        connection_probe_report(&manager, start).await
    }
    .await;
    write_connection_probe_result(result, start, io::stdout().lock(), io::stderr().lock())
}

fn write_connection_probe_result(
    result: finance_ib::Result<serde_json::Value>,
    start: Instant,
    mut output: impl Write,
    mut errors: impl Write,
) -> ExitCode {
    match result {
        Ok(report) => {
            writeln!(output, "{report}").expect("write connection probe report");
            ExitCode::SUCCESS
        }
        Err(e) => {
            writeln!(
                errors,
                "IBKR probe failed after {} ms: {e}",
                start.elapsed().as_millis()
            )
            .expect("write connection probe error");
            ExitCode::FAILURE
        }
    }
}

async fn connection_probe_report(
    manager: &ConnectionManager<impl Transport>,
    start: Instant,
) -> finance_ib::Result<serde_json::Value> {
    let (time, accounts) = manager.probe().await?;
    Ok(serde_json::json!({
        "server_time_unix": time,
        "managed_accounts": accounts,
        "elapsed_ms": start.elapsed().as_millis(),
    }))
}

async fn historical_minute(symbol: &str, start: &str, end: &str) -> ExitCode {
    let result = async {
        let request = MinuteRequest::parse(symbol, start, end)?;
        let root = env::var_os("FERTILE_DATA_ROOT").ok_or_else(|| {
            finance_ib::Error::Config("historical-minute requires FERTILE_DATA_ROOT".into())
        })?;
        ConnectionManager::new(IbConfig::load()?, IbTransport)?
            .historical_minute(request, &PathBuf::from(root))
            .await
    }
    .await;
    match result {
        Ok(bars) => {
            println!(
                "{}",
                serde_json::json!({"precision": MINUTE_DECIMAL_POLICY, "bars": bars})
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("IBKR historical-minute failed: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use finance_ib::{
        Session,
        entitlements::probe_products,
        market::{
            ConfirmedContract, ContractQuery, MarketDataSource, MarketError, MarketRequest,
            PaperMarket,
        },
    };
    use std::{
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    struct SyntheticWritableMarket;

    #[async_trait]
    impl MarketDataSource for SyntheticWritableMarket {
        type Subscription = <PaperMarket as MarketDataSource>::Subscription;

        async fn confirm(&self, _: &ContractQuery) -> Result<ConfirmedContract, MarketError> {
            Err(MarketError::WritableApi)
        }

        async fn subscribe(&self, _: &MarketRequest) -> Result<Self::Subscription, MarketError> {
            unreachable!("writable market must never start a subscription")
        }
    }

    #[tokio::test]
    async fn entitlements_cli_reports_writable_api_and_returns_failure() {
        let report = probe_products(
            &SyntheticWritableMarket,
            ProbeOptions::default(),
            Duration::from_secs(1),
        )
        .await;
        let mut stdout = Vec::new();
        let status = write_entitlement_report(&report, &mut stdout);
        assert_eq!(status, ExitCode::FAILURE);
        let json: serde_json::Value = serde_json::from_slice(&stdout).unwrap();
        assert_eq!(json["failure"], "api_not_read_only");
        assert_eq!(
            json["products"][0]["probes"][0]["reason"],
            "api_not_read_only"
        );
        assert_eq!(json["products"][0]["probes"][1]["reason"], "sweep_stopped");
    }

    #[derive(Clone, Default)]
    struct SyntheticGateway {
        accounts: Vec<String>,
        writable_during_close: bool,
        writable_detected: Arc<AtomicBool>,
    }

    #[async_trait]
    impl Session for SyntheticGateway {
        async fn accounts(&self) -> finance_ib::Result<Vec<String>> {
            Ok(self.accounts.clone())
        }

        async fn server_time(&self) -> finance_ib::Result<i64> {
            Ok(42)
        }

        async fn close(&self) {
            self.writable_detected
                .store(self.writable_during_close, Ordering::Relaxed);
        }

        fn writable_api_detected(&self) -> bool {
            self.writable_detected.load(Ordering::Relaxed)
        }
    }

    #[async_trait]
    impl Transport for SyntheticGateway {
        type S = Self;

        async fn connect(&self, _: &str, _: i32) -> finance_ib::Result<Self::S> {
            Ok(self.clone())
        }
    }

    #[tokio::test]
    async fn connection_probe_prints_only_masked_selected_account_under_managed_accounts() {
        // Fixed seeds for two synthetic accounts, never connected to a Gateway.
        let selected = format!("U{}", 7_654_321);
        let extra = format!("U{}", 8_765_432);
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
        let config = IbConfig::from_layers(&dir, "cloudbox", |key| match key {
            "IB_ACCOUNT_MODE" => Some("live".into()),
            "IB_ALLOWED_ACCOUNT" => Some(selected.clone()),
            _ => None,
        })
        .unwrap();
        let manager = ConnectionManager::new(
            config,
            SyntheticGateway {
                accounts: vec![selected.clone(), extra.clone()],
                ..SyntheticGateway::default()
            },
        )
        .unwrap();
        let result = connection_probe_report(&manager, Instant::now())
            .await
            .unwrap();
        assert_eq!(result["managed_accounts"], serde_json::json!(["U***321"]));
        assert_eq!(result["server_time_unix"], 42);
        assert!(result["elapsed_ms"].as_u64().is_some());
        assert!(result.get("paper_accounts").is_none());
        let output = result.to_string();
        assert!(!output.contains(&selected));
        assert!(!output.contains(&extra));
    }

    #[tokio::test]
    async fn connection_probe_cli_fails_for_writable_api_recorded_during_shutdown() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
        let config = IbConfig::from_layers(&dir, "cloudbox", |_| None).unwrap();
        let manager = ConnectionManager::new(
            config,
            SyntheticGateway {
                accounts: vec!["DU-SYNTH".into()],
                writable_during_close: true,
                ..SyntheticGateway::default()
            },
        )
        .unwrap();
        let start = Instant::now();
        let result = connection_probe_report(&manager, start).await;
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let status = write_connection_probe_result(result, start, &mut stdout, &mut stderr);
        assert_eq!(status, ExitCode::FAILURE);
        assert!(stdout.is_empty());
        assert!(
            String::from_utf8(stderr)
                .unwrap()
                .contains("IB_API_NOT_READ_ONLY")
        );
    }
}
