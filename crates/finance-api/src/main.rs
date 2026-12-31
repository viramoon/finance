mod equities;
use finance_api::{
    ApiDoc, AppState, config::Settings, market_options::MarketReadSources, option_flow_stream,
    read_stream, router_with_account_root,
};
use finance_market_protocol::{
    SchemaVersion,
    schema_export::{
        CONTROL_KINDS, V2_CONTEXT_KINDS, V3_OPTION_HISTORY_KINDS, close_event_envelopes,
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    error::Error,
    net::Ipv4Addr,
    path::{Path, PathBuf},
};
use utoipa::OpenApi;
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [command, operation, root] = args.as_slice()
        && command == "research"
        && operation == "list"
    {
        return finance_api::research_plans::cli(operation, Path::new(root)).map_err(Into::into);
    }
    if args == ["export-openapi"] {
        let mut spec = ApiDoc::openapi();
        // No package license has been declared. An empty License Object is invalid OpenAPI.
        if spec
            .info
            .license
            .as_ref()
            .is_some_and(|license| license.name.is_empty())
        {
            spec.info.license = None;
        }
        let mut spec = serde_json::to_value(spec)?;
        close_event_envelopes(
            &mut spec,
            "/components/schemas/Event",
            "/components/schemas/MarketMessage",
        )?;
        // REST reads versioned records from the WAL. The common envelope and
        // kind union alone do not express which version is valid for each kind.
        let v2_kinds: Vec<_> = V2_CONTEXT_KINDS.into_iter().chain(CONTROL_KINDS).collect();
        let versioned_kinds: Vec<_> = V2_CONTEXT_KINDS
            .into_iter()
            .chain(V3_OPTION_HISTORY_KINDS)
            .collect();
        spec.pointer_mut("/components/schemas/Event/allOf")
            .and_then(Value::as_array_mut)
            .ok_or("missing REST event envelope schema")?
            .push(json!({"oneOf": [
                {"properties": {
                    "schema_version": {"const": SchemaVersion::V1},
                    "kind": {"not": {"enum": versioned_kinds}}
                }},
                {"properties": {
                    "schema_version": {"const": SchemaVersion::V2},
                    "kind": {"enum": v2_kinds},
                    "asset_kind": {"const": "perpetual"},
                    "revision": {"const": "0"}
                }},
                {"properties": {
                    "schema_version": {"const": SchemaVersion::V3},
                    "kind": {"enum": V3_OPTION_HISTORY_KINDS},
                    "asset_kind": {"const": "option"},
                    "revision": {"const": "0"},
                    "exchange_ts": {"$ref": "#/components/schemas/U64Text"}
                }}
            ]}));
        println!("{}", serde_json::to_string(&spec)?);
        return Ok(());
    }
    if let [command, output] = args.as_slice()
        && command == "export-read-stream"
    {
        return read_stream::export(Path::new(output));
    }
    if let [command, data_root, research_root, port] = args.as_slice()
        && command == "serve-isolated"
    {
        let data_root = PathBuf::from(data_root);
        let research_root = PathBuf::from(research_root);
        let port: u16 = port.parse()?;
        if port == 0 || !data_root.is_absolute() || !research_root.is_absolute() {
            return Err("isolated server requires absolute roots and a nonzero port".into());
        }
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
        return serve(
            listener,
            AppState {
                data_root,
                research_root,
            },
            MarketReadSources::default(),
            None,
            true,
        )
        .await;
    }
    let check_radar = args == ["check-market-radar"];
    let socket = match args.as_slice() {
        [cmd, path] if cmd == "serve-radar" => Some(Path::new(path)),
        _ => None,
    };
    let evidence = matches!(args.as_slice(), [cmd, _, _] if cmd == "radar-evidence");
    if !args.is_empty() && !check_radar && !evidence && socket.is_none() {
        return Err(
            "usage: finance-api [research list RESEARCH_ROOT|check-market-radar|serve-radar SOCKET|radar-evidence FROM THROUGH|export-openapi|export-read-stream DIRECTORY|serve-isolated DATA_ROOT RESEARCH_ROOT PORT]"
                .into(),
        );
    }
    let env: BTreeMap<_, _> = std::env::vars()
        .filter(|(k, _)| {
            matches!(
                k.as_str(),
                "FERTILE_PROFILE"
                    | "FERTILE_DATA_ROOT"
                    | "FERTILE_RESEARCH_ROOT"
                    | "FERTILE_MARKET_SOURCE"
                    | "FINANCE_MARKET_RADAR_FILE"
                    | "FINANCE_API_BIND_HOST"
                    | "FINANCE_API_PORT"
            )
        })
        .collect();
    let dir = std::env::var_os("FINANCE_CONFIG_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("config"));
    let settings = Settings::load(&dir, &env)?;
    if std::env::var("FERTILE_ENABLE_ACCOUNTS").as_deref() == Ok("1")
        && !settings.api.bind_host.is_loopback()
    {
        return Err("private accounts require loopback".into());
    }
    let profile = env
        .get("FERTILE_PROFILE")
        .map_or("cloudbox", String::as_str);
    if check_radar || evidence {
        let cfg = settings
            .api
            .market_radar
            .as_ref()
            .ok_or("market radar not configured")?;
        if evidence {
            let report = finance_api::radar::evidence(
                cfg,
                &settings.paths.data_root,
                args[1].parse()?,
                args[2].parse()?,
            )?;
            println!("{report}");
            return Ok(());
        }
        return finance_api::radar::Owner::check(cfg, &settings.paths.data_root, || {
            finance_ib::IbConfig::from_environment(&dir, profile)
        });
    }
    if let Some(socket) = socket {
        if env.get("FERTILE_MARKET_SOURCE").map(String::as_str) != Some("ib")
            || settings.paths.data_root.ends_with("replay")
        {
            return Err("private radar requires a dedicated non-replay root and owner".into());
        }
        let cfg = settings.api.market_radar.ok_or("missing radar grant")?;
        let mut sources = MarketReadSources::default();
        let owner = finance_api::radar::Owner::attach(
            &mut sources,
            Some(cfg),
            settings.paths.data_root.clone(),
            || finance_ib::IbConfig::from_environment(&dir, profile),
        )?
        .ok_or("missing radar owner")?;
        let equities = equities::Writer::configured(&settings.paths.data_root, &dir);
        let state = AppState {
            data_root: settings.paths.data_root,
            research_root: settings.paths.research_root,
        };
        return serve_radar(
            socket,
            finance_api::radar_router(state, sources),
            owner,
            equities,
        )
        .await;
    }
    let binance_config = std::env::var_os("FINANCE_BINANCE_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| dir.join("binance").join(format!("{profile}.yaml")));
    let mut sources = MarketReadSources {
        binance_config: Some(binance_config),
        ..Default::default()
    };
    // Old profiles may still carry subscription_owner. Leave lines, depth
    // and demand detached so the existing HTTP handlers report disabled.
    let radar = finance_api::radar::Owner::attach(
        &mut sources,
        settings.api.market_radar,
        settings.paths.data_root.clone(),
        || finance_ib::IbConfig::from_environment(&dir, profile),
    )?;
    let listener =
        tokio::net::TcpListener::bind((settings.api.bind_host, settings.api.port)).await?;
    serve(
        listener,
        AppState {
            data_root: settings.paths.data_root,
            research_root: settings.paths.research_root,
        },
        sources,
        radar,
        false,
    )
    .await
}

async fn serve(
    listener: tokio::net::TcpListener,
    state: AppState,
    sources: MarketReadSources,
    radar: Option<finance_api::radar::Owner>,
    isolated: bool,
) -> Result<(), Box<dyn Error>> {
    let account_root =
        if !isolated && std::env::var("FERTILE_ENABLE_ACCOUNTS").as_deref() == Ok("1") {
            let root = std::env::var_os("FINANCE_ACCOUNTS_ROOT")
                .map(PathBuf::from)
                .unwrap_or_else(|| state.data_root.clone());
            if !root.is_absolute() || !root.is_dir() {
                return Err("private accounts require an absolute data directory".into());
            }
            Some(root)
        } else {
            None
        };
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    if isolated {
        // Acknowledge this process's own bind before the runner sends a request.
        println!("{}", listener.local_addr()?);
    } else {
        eprintln!("finance-api listening on {}", listener.local_addr()?);
    }
    let (stop_owner, owner_shutdown) = tokio::sync::watch::channel(false);
    let (stop_streams, stream_shutdown) = tokio::sync::watch::channel(false);
    let radar = radar.map(|r| tokio::spawn(r.run(owner_shutdown)));
    let router = option_flow_stream::with_shutdown(
        router_with_account_root(state, sources, account_root),
        stream_shutdown,
    );
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = terminate.recv() => {},
            }
            stop_streams.send_replace(true);
        })
        .await;
    stop_owner.send_replace(true);
    drop(stop_owner);
    if let Some(radar) = radar {
        radar.await?;
    }
    result?;
    Ok(())
}

/// A supervised live feed can reconnect without replacing a running simulation
/// or moving its job database. The host owns the socket directory and cleanup.
async fn serve_radar(
    socket: &Path,
    router: axum::Router,
    owner: finance_api::radar::Owner,
    equities: Option<equities::Writer>,
) -> Result<(), Box<dyn Error>> {
    use std::os::unix::fs::MetadataExt;
    let parent = socket.parent().ok_or("missing private socket directory")?;
    let info = parent.symlink_metadata()?;
    if !socket.is_absolute()
        || !info.is_dir()
        || parent.canonicalize()? != parent
        || info.uid() != rustix::process::geteuid().as_raw()
        || info.mode() & 0o077 != 0
    {
        return Err("expected a private socket directory".into());
    }
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let listener = tokio::net::UnixListener::bind(socket)?;
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let writer = equities.map(|writer| tokio::spawn(writer.supervise(shutdown.clone())));
    let radar = tokio::spawn(owner.run(shutdown));
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = terminate.recv() => {},
            }
        })
        .await;
    stop.send_replace(true);
    if let Some(writer) = writer {
        writer.await?;
    }
    radar.await?;
    result?;
    Ok(())
}
