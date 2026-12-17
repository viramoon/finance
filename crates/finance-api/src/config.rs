use finance_market_protocol::Token;
use serde::Deserialize;
use serde_yaml::Value;
use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    net::IpAddr,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub api: Api,
    pub paths: Paths,
    /// Parsed by finance-ib if its IB market owner is enabled.
    #[serde(rename = "ib", default)]
    pub _ib: Option<serde_yaml::Mapping>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Api {
    pub bind_host: IpAddr,
    pub port: u16,
    pub market_radar: Option<crate::radar::Config>,
    pub subscription_owner: Option<SubscriptionOwnerConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionOwnerConfig {
    pub client_id: i32,
    pub equity_l1_confirmed: bool,
    pub opra_license: Token,
    pub nasdaq_totalview_license: Option<Token>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Paths {
    pub data_root: PathBuf,
    #[serde(default = "default_research_root")]
    pub research_root: PathBuf,
}
fn default_research_root() -> PathBuf {
    "/home/box/fertile/data/research".into()
}
fn merge(base: &mut Value, overlay: Value) {
    if let (Value::Mapping(base), Value::Mapping(overlay)) = (&mut *base, &overlay) {
        for (key, value) in overlay {
            merge(
                base.entry(key.clone()).or_insert(Value::Null),
                value.clone(),
            );
        }
    } else {
        *base = overlay;
    }
}
// A managed release is immutable. This file can enable only the radar,
// never replace the shared IB, listener, or data-root configuration.
fn private_radar(path: &Path) -> Result<crate::radar::Config, Box<dyn Error>> {
    use std::os::unix::fs::MetadataExt;

    let relative = path
        .strip_prefix("/")
        .map_err(|_| "radar file path must be absolute")?;
    let file = crate::read_store::open_file(Path::new("/"), relative)?
        .ok_or("private radar configuration is missing")?;
    let meta = file.metadata()?;
    if meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o7777 != 0o600
        || meta.len() > 1024 * 1024
    {
        return Err("radar configuration requires an owner-only 0600 file up to 1 MiB".into());
    }
    // A parse error can include the input value. Avoid echoing private settings.
    serde_yaml::from_reader(file).map_err(|_| "invalid private radar configuration".into())
}

impl Settings {
    // 显式传入环境快照，测试不修改全局环境或读取账户密钥。
    pub fn load(dir: &Path, env: &BTreeMap<String, String>) -> Result<Self, Box<dyn Error>> {
        let profile = env
            .get("FERTILE_PROFILE")
            .map(String::as_str)
            .unwrap_or("cloudbox");
        if !matches!(profile, "cloudbox" | "stable") {
            return Err("FERTILE_PROFILE must be cloudbox or stable".into());
        }
        let mut value: Value = serde_yaml::from_str(&fs::read_to_string(dir.join("base.yaml"))?)?;
        merge(
            &mut value,
            serde_yaml::from_str(&fs::read_to_string(dir.join(format!("{profile}.yaml")))?)?,
        );
        let mut settings: Self = serde_yaml::from_value(value)?;
        if let Some(host) = env.get("FINANCE_API_BIND_HOST") {
            settings.api.bind_host = host.parse()?;
        }
        if let Some(port) = env.get("FINANCE_API_PORT") {
            settings.api.port = port.parse()?;
        }
        if let Some(root) = env.get("FERTILE_DATA_ROOT") {
            settings.paths.data_root = root.into();
        }
        if let Some(root) = env.get("FERTILE_RESEARCH_ROOT") {
            settings.paths.research_root = root.into();
        }
        if settings.api.port == 0
            || !settings.paths.data_root.is_absolute()
            || !settings.paths.research_root.is_absolute()
        {
            return Err("port must be nonzero and data_root/research_root must be absolute".into());
        }
        if let Some(path) = env.get("FINANCE_MARKET_RADAR_FILE") {
            if settings.api.market_radar.is_some() {
                return Err("choose one market radar configuration source".into());
            }
            settings.api.market_radar = Some(private_radar(Path::new(path))?);
        }
        if let Some(cfg) = &settings.api.market_radar {
            cfg.validate()?;
            if env
                .get("FERTILE_MARKET_SOURCE")
                .is_some_and(|source| source != "ib")
                && (cfg.ib.is_some() || cfg.theta.is_some())
            {
                return Err("network radar feeds cannot run in a replay data root".into());
            }
            if !settings.api.bind_host.is_loopback()
                || (settings.api.subscription_owner.is_some() && cfg.ib.is_some())
            {
                return Err("market radar requires loopback and one IB owner".into());
            }
        }
        Ok(settings)
    }
}
