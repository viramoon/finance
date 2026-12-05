use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_yaml::Value;
use std::{env, fmt, fs, path::Path, time::Duration};

#[derive(Debug, Default, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IbAccountMode {
    #[default]
    Paper,
    Live,
}

impl IbAccountMode {
    fn default_address(self) -> &'static str {
        match self {
            Self::Paper => "127.0.0.1:4002",
            Self::Live => "127.0.0.1:4001",
        }
    }

    fn prefix(self) -> &'static str {
        match self {
            Self::Paper => "DU",
            Self::Live => "U",
        }
    }

    fn mask(self, account: &str) -> String {
        let prefix = self.prefix();
        let suffix = account.strip_prefix(prefix).unwrap_or_default();
        let last = suffix
            .len()
            .checked_sub(3)
            .filter(|&start| start > 0)
            .and_then(|start| suffix.get(start..))
            .filter(|last| last.bytes().all(|b| b.is_ascii_alphanumeric()))
            .unwrap_or_default();
        format!("{prefix}***{last}")
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IbConfig {
    pub address: String,
    #[serde(default)]
    pub account_mode: IbAccountMode,
    pub allowed_account: Option<String>,
    pub collector_client_id: i32,
    pub probe_client_id: i32,
    pub trader_client_id: i32,
    #[serde(default = "paper_prefix")]
    pub account_prefix: String,
    pub connect_timeout_ms: u64,
    pub heartbeat_ms: u64,
    pub read_timeout_ms: u64,
    pub backoff_initial_ms: u64,
    pub backoff_max_ms: u64,
    pub jitter_ms: u64,
}

fn paper_prefix() -> String {
    "DU".into()
}

impl fmt::Debug for IbConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IbConfig")
            .field("account_mode", &self.account_mode)
            .finish_non_exhaustive()
    }
}

impl IbConfig {
    pub fn load() -> Result<Self> {
        let dir = env::var_os("FINANCE_CONFIG_DIR").unwrap_or_else(|| "config".into());
        let profile = env::var("FERTILE_PROFILE").unwrap_or_else(|_| "cloudbox".into());
        Self::from_environment(Path::new(&dir), &profile)
    }

    pub fn from_environment(dir: &Path, profile: &str) -> Result<Self> {
        Self::from_layers(dir, profile, |name| {
            env::var_os(name).map(|value| value.into_string().unwrap_or_default())
        })
    }

    pub fn from_layers(
        dir: &Path,
        profile: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        if !matches!(profile, "cloudbox" | "stable") {
            return Err(Error::Config("invalid FERTILE_PROFILE".into()));
        }
        let section = |name: &str| -> Result<serde_yaml::Mapping> {
            let bytes = fs::read(dir.join(format!("{name}.yaml")))
                .map_err(|_| Error::Config("IB_CONFIG_UNREADABLE".into()))?;
            let doc: Value = serde_yaml::from_slice(&bytes)
                .map_err(|_| Error::Config("IB_CONFIG_INVALID_YAML".into()))?;
            match doc.get("ib") {
                None => Ok(Default::default()),
                Some(Value::Mapping(values)) => Ok(values.clone()),
                _ => Err(Error::Config("ib must be a mapping".into())),
            }
        };
        let mut values = section("base")?;
        values.extend(section(profile)?);
        for (key, name) in [
            ("address", "IB_GATEWAY_ADDRESS"),
            ("account_mode", "IB_ACCOUNT_MODE"),
            ("allowed_account", "IB_ALLOWED_ACCOUNT"),
            ("account_prefix", "IB_PAPER_ACCOUNT_PREFIX"),
            ("collector_client_id", "IB_COLLECTOR_CLIENT_ID"),
            ("probe_client_id", "IB_PROBE_CLIENT_ID"),
            ("trader_client_id", "IB_TRADER_CLIENT_ID"),
            ("connect_timeout_ms", "IB_CONNECT_TIMEOUT_MS"),
            ("read_timeout_ms", "IB_READ_TIMEOUT_MS"),
            ("heartbeat_ms", "IB_HEARTBEAT_MS"),
            ("backoff_initial_ms", "IB_BACKOFF_INITIAL_MS"),
            ("backoff_max_ms", "IB_BACKOFF_MAX_MS"),
            ("jitter_ms", "IB_JITTER_MS"),
        ] {
            if let Some(raw) = env(name) {
                let value = if matches!(
                    key,
                    "address" | "account_mode" | "allowed_account" | "account_prefix"
                ) {
                    Value::String(raw)
                } else {
                    Value::Number(
                        raw.parse::<u64>()
                            .map_err(|_| Error::Config(format!("invalid {name}")))?
                            .into(),
                    )
                };
                values.insert(Value::String(key.into()), value);
            }
        }
        let mode: IbAccountMode = values
            .get("account_mode")
            .map(|mode| {
                serde_yaml::from_value(mode.clone())
                    .map_err(|_| Error::Config("IB_ACCOUNT_MODE_INVALID".into()))
            })
            .transpose()?
            .unwrap_or_default();
        if let Some(value) = values.get("allowed_account")
            && !matches!(value, Value::Null | Value::String(_))
        {
            return Err(Error::Config("IB_ALLOWED_ACCOUNT_INVALID".into()));
        }
        let address = values
            .entry(Value::String("address".into()))
            .or_insert_with(|| Value::String(mode.default_address().into()));
        if !address.is_string() {
            return Err(Error::Config("IB_GATEWAY_ADDRESS_INVALID".into()));
        }
        let cfg: Self = serde_yaml::from_value(Value::Mapping(values))
            .map_err(|_| Error::Config("IB_CONFIG_INVALID".into()))?;
        cfg.validate()?;
        Ok(cfg)
    }
    pub fn validate(&self) -> Result<()> {
        let (host, port) = self
            .address
            .rsplit_once(':')
            .ok_or_else(|| Error::Config("IB_GATEWAY_ADDRESS_INVALID".into()))?;
        let port: u16 = port
            .parse()
            .map_err(|_| Error::Config("IB_GATEWAY_ADDRESS_INVALID".into()))?;
        if host.is_empty() || host.contains(char::is_whitespace) || port == 0 {
            return Err(Error::Config("IB_GATEWAY_ADDRESS_INVALID".into()));
        }
        let port_matches = match self.account_mode {
            IbAccountMode::Paper => !matches!(port, 4001 | 7496),
            IbAccountMode::Live => port == 4001,
        };
        if !port_matches {
            return Err(Error::Config("IB_GATEWAY_PORT_MODE_MISMATCH".into()));
        }
        if self.account_mode == IbAccountMode::Paper
            && (!self.account_prefix.starts_with("DU")
                || !self
                    .account_prefix
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric()))
        {
            return Err(Error::Config("IB_PAPER_ACCOUNT_PREFIX_INVALID".into()));
        }
        if self.account_mode == IbAccountMode::Live && self.allowed_account.is_none() {
            return Err(Error::Config("IB_ALLOWED_ACCOUNT_REQUIRED".into()));
        }
        if let Some(account) = &self.allowed_account {
            let valid = match self.account_mode {
                IbAccountMode::Paper => {
                    account.starts_with(&self.account_prefix)
                        && account.strip_prefix("DU").is_some_and(|suffix| {
                            !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_alphanumeric())
                        })
                }
                IbAccountMode::Live => account.strip_prefix("U").is_some_and(|suffix| {
                    !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())
                }),
            };
            if !valid {
                return Err(Error::Config("IB_ALLOWED_ACCOUNT_INVALID".into()));
            }
        }
        let ids = [
            self.collector_client_id,
            self.probe_client_id,
            self.trader_client_id,
        ];
        if ids.iter().any(|id| *id <= 0) || ids[0] == ids[1] || ids[1] == ids[2] || ids[0] == ids[2]
        {
            return Err(Error::Config(
                "IB client IDs must be positive and distinct".into(),
            ));
        }
        if [
            self.connect_timeout_ms,
            self.heartbeat_ms,
            self.read_timeout_ms,
            self.backoff_initial_ms,
            self.backoff_max_ms,
        ]
        .iter()
        .any(|v| *v == 0 || *v > 86_400_000)
            || self.backoff_initial_ms > self.backoff_max_ms
            || self.jitter_ms > self.backoff_max_ms
        {
            return Err(Error::Config("invalid IB timers".into()));
        }
        Ok(())
    }

    pub(crate) fn verified_account_masks(&self, accounts: &[String]) -> Result<Vec<String>> {
        if let Some(allowed) = &self.allowed_account {
            return if accounts.iter().any(|account| account == allowed) {
                Ok(vec![self.account_mode.mask(allowed)])
            } else {
                Err(Error::UnsafeAccount)
            };
        }
        if self.account_mode == IbAccountMode::Live
            || accounts.is_empty()
            || accounts
                .iter()
                .any(|account| !account.starts_with(&self.account_prefix))
        {
            return Err(Error::UnsafeAccount);
        }
        Ok(accounts
            .iter()
            .map(|account| self.account_mode.mask(account))
            .collect())
    }
    pub fn backoff(&self, attempts: u32, jitter: u64) -> Duration {
        let ms = self
            .backoff_initial_ms
            .saturating_mul(1u64 << attempts.min(63))
            .saturating_add(jitter.min(self.jitter_ms))
            .min(self.backoff_max_ms);
        Duration::from_millis(ms)
    }
}
