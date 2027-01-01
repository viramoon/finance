mod accounts;
mod backtest_review;
pub mod bars;
mod binance_read;
mod bundle_jobs;
pub mod config;
mod decision_read;
mod factor_read;
pub mod indicators;
pub mod jobs;
pub mod market;
mod market_analytics;
pub mod market_context_metrics;
pub mod market_options;
mod market_read;
pub mod option_flow_stream;
pub mod paper_strategies;
pub mod radar;
mod read_store;
pub mod read_stream;
mod read_values;
pub mod research;
pub mod research_index;
pub mod research_plans;
pub mod strategy_bundle;
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderValue, StatusCode, header::CACHE_CONTROL},
    middleware::{self, Next},
    response::Response,
    routing::get,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, str::FromStr, sync::Arc};
use utoipa::{OpenApi, ToSchema};

#[derive(Clone)]
pub struct AppState {
    pub data_root: PathBuf,
    pub research_root: PathBuf,
}
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BacktestSummary {
    pub run_id: String,
    pub strategy: String,
    pub instrument: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub total_orders: u64,
    pub total_positions: u64,
    /// 精确十进制字符串，禁止 JSON number。
    #[schema(pattern = r"^-?[0-9]+(\.[0-9]+)?$")]
    pub pnl: String,
    pub currency: String,
    pub generated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub research: Option<research::ResearchReport>,
    /// Immutable inputs, versions, cutoff, and economics for a StrategyBundle run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Object)]
    pub run_manifest: Option<serde_json::Map<String, serde_json::Value>>,
    /// Exact positions, cash, fills, and per-recipe attribution for a StrategyBundle run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Object)]
    pub strategy_report: Option<serde_json::Map<String, serde_json::Value>>,
    /// Indicates that a separate audited review artifact was committed with this job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_schema: Option<backtest_review::ReviewSchema>,
}
impl BacktestSummary {
    fn valid(&self) -> bool {
        let digits = self.pnl.strip_prefix('-').unwrap_or(&self.pnl);
        let parts: Vec<_> = digits.split('.').collect();
        parts.len() <= 2
            && parts
                .iter()
                .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
            && Decimal::from_str(&self.pnl).is_ok()
            && self.start <= self.end
            && !self.run_id.is_empty()
            && !self.strategy.is_empty()
            && !self.instrument.is_empty()
            && !self.currency.is_empty()
    }
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct ErrorBody {
    pub error: ErrorDetail,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct ErrorDetail {
    pub code: String,
    pub message: String,
    /// JSON Pointer-shaped path from a StrategyBundle compiler diagnostic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<strategy_bundle::Location>,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct Check {
    pub name: String,
    pub ok: bool,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct Health {
    pub status: String,
    pub checks: Vec<Check>,
}
type ApiError = (StatusCode, Json<ErrorBody>);
fn error(status: StatusCode, code: &str, message: &str) -> ApiError {
    (
        status,
        Json(ErrorBody {
            error: ErrorDetail {
                code: code.into(),
                message: message.into(),
                path: None,
                location: None,
            },
        }),
    )
}
#[utoipa::path(get, path = "/healthz/live", responses((status = 200, body = Health)))]
async fn live() -> Json<Health> {
    Json(Health {
        status: "ok".into(),
        checks: vec![Check {
            name: "process".into(),
            ok: true,
        }],
    })
}
#[utoipa::path(get, path = "/healthz/ready", responses((status = 200, body = Health), (status = 503, body = Health)))]
async fn ready(State(state): State<AppState>) -> (StatusCode, Json<Health>) {
    // read_dir 验证实际可读，而不只检查路径存在；不创建目录掩盖部署错误。
    let ok = tokio::fs::read_dir(&state.data_root).await.is_ok();
    (
        if ok {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(Health {
            status: if ok { "ready" } else { "not_ready" }.into(),
            checks: vec![Check {
                name: "data_root_readable".into(),
                ok,
            }],
        }),
    )
}
#[utoipa::path(get, path = "/api/v1/backtests/sample", responses((status = 200, body = BacktestSummary), (status = 404, body = ErrorBody), (status = 500, body = ErrorBody)))]
async fn sample(State(state): State<AppState>) -> Result<Json<BacktestSummary>, ApiError> {
    let path = state
        .data_root
        .join("finance-state/backtests/sample/latest.json");
    let data = tokio::fs::read(path).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            error(
                StatusCode::NOT_FOUND,
                "sample_not_found",
                "No sample backtest result",
            )
        } else {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "sample_unreadable",
                "Cannot read sample result",
            )
        }
    })?;
    let summary: BacktestSummary = serde_json::from_slice(&data).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "sample_invalid",
            "Invalid sample result",
        )
    })?;
    if !summary.valid() {
        return Err(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "sample_invalid",
            "Invalid sample result",
        ));
    }
    Ok(Json(summary))
}

async fn private_read(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    response
}

pub fn router(state: AppState) -> Router {
    router_with_market_reads(state, market_options::MarketReadSources::default())
}

/// Same private local projections as the core API, without any account,
/// job, subscription-demand, research control or execution endpoints.
pub fn radar_router(state: AppState, sources: market_options::MarketReadSources) -> Router {
    let reader = sources.radar.as_ref().map(|h| h.reader_context());
    market_options::radar_routes()
        .merge(radar::watermarks::routes())
        .layer(axum::Extension(reader))
        .layer(axum::Extension(Arc::new(sources)))
        .layer(middleware::from_fn(private_read))
        .with_state(state)
}

pub fn router_with_market_reads(
    state: AppState,
    sources: market_options::MarketReadSources,
) -> Router {
    let source = Arc::new(bars::LocalBarsSource::new(state.data_root.clone()));
    router_with_read_sources(state, source, sources)
}

pub fn router_with_bars_source(state: AppState, source: Arc<dyn bars::BarsSource>) -> Router {
    router_with_read_sources(state, source, market_options::MarketReadSources::default())
}

pub fn router_with_accounts(state: AppState, enable_accounts: bool) -> Router {
    let account_root = enable_accounts.then(|| state.data_root.clone());
    router_with_account_root(
        state,
        market_options::MarketReadSources::default(),
        account_root,
    )
}

/// A production host may run a replay collector. Only the private account
/// routes share the live poller's root. None keeps those routes disabled.
pub fn router_with_account_root(
    state: AppState,
    sources: market_options::MarketReadSources,
    account_root: Option<PathBuf>,
) -> Router {
    let source = Arc::new(bars::LocalBarsSource::new(state.data_root.clone()));
    router_with_read_sources_and_accounts(state, source, sources, account_root)
}

fn router_with_read_sources(
    state: AppState,
    bars_source: Arc<dyn bars::BarsSource>,
    sources: market_options::MarketReadSources,
) -> Router {
    let account_root = (std::env::var("FERTILE_ENABLE_ACCOUNTS").as_deref() == Ok("1"))
        .then(|| state.data_root.clone());
    router_with_read_sources_and_accounts(state, bars_source, sources, account_root)
}

fn router_with_read_sources_and_accounts(
    state: AppState,
    bars_source: Arc<dyn bars::BarsSource>,
    sources: market_options::MarketReadSources,
    account_root: Option<PathBuf>,
) -> Router {
    let account_routes = accounts::routes(account_root.is_some()).with_state(AppState {
        data_root: account_root.unwrap_or_else(|| state.data_root.clone()),
        research_root: state.research_root.clone(),
    });
    let radar_reader = sources.radar.as_ref().map(|h| h.reader_context());
    let restricted_reads = market_read::routes()
        .merge(backtest_review::routes())
        .merge(market_analytics::routes())
        .merge(factor_read::routes())
        .merge(research_index::routes())
        .merge(market_context_metrics::routes())
        .merge(bundle_jobs::routes())
        .merge(paper_strategies::routes())
        .merge(research_plans::routes())
        .merge(decision_read::routes())
        .merge(account_routes)
        .merge(jobs::contract_routes())
        .merge(market_options::routes(sources))
        .merge(radar::watermarks::routes().layer(axum::Extension(radar_reader)))
        .layer(middleware::from_fn(private_read));
    Router::new()
        .route("/healthz/live", get(live))
        .route("/healthz/ready", get(ready))
        .route("/api/v1/backtests/sample", get(sample))
        .route("/api/v1/market/status", get(market::status))
        .route("/api/v1/backtests/datasets", get(research::datasets))
        .merge(bars::routes(bars_source))
        .merge(jobs::routes())
        .merge(restricted_reads)
        .with_state(state)
}
#[derive(OpenApi)]
#[openapi(
    paths(
        live,
        ready,
        sample,
        market::status,
        bars::chart,
        bars::catalog,
        bars::values,
        jobs::submit,
        jobs::detail,
        jobs::list,
        jobs::by_key,
        jobs::cancel,
        jobs::worker_status,
        backtest_review::backtest_review,
        backtest_review::backtest_review_fills,
        backtest_review::backtest_review_blocked,
        backtest_review::backtest_review_bars,
        research_plans::index,
        research_index::research_catalog,
        research_index::research_lineage,
        research_index::research_capacity,
        paper_strategies::validate,
        paper_strategies::register,
        paper_strategies::versions,
        paper_strategies::version,
        bundle_jobs::register,
        bundle_jobs::validate,
        bundle_jobs::versions,
        bundle_jobs::version,
        research::datasets,
        market_read::products,
        market_read::wal,
        market_read::watermarks,
        market_read::projected,
        market_read::market_index::market_partition_list,
        market_read::market_index::market_partition_records,
        market_read::gaps,
        market_analytics::analytics,
        factor_read::list,
        factor_read::evaluations,
        factor_read::evaluation,
        research_index::factor_screener,
        research_index::correlations::factor_correlations,
        market_context_metrics::calculate,
        decision_read::signals,
        binance_read::binance_status,
        market_options::depth::book,
        market_options::lines::subscriptions,
        market_options::lines::coverage,
        market_options::demand::get_subscription_demand,
        market_options::demand::put_subscription_demand,
        market_options::lines::chain,
        market_options::lines::open_interest,
        radar::market_radar,
        radar::interest::radar_interest,
        radar::alerts::radar_alerts,
        radar::options::option_heatmap,
        radar::options::option_prints,
        radar::options::option_reconciliation,
        radar::coverage::minute_coverage,
        radar::watermarks::radar_watermarks,
        radar::watermarks::radar_option_overlay,
        market_options::analytics::exposure,
        market_options::analytics::history,
        market_options::flow::observations,
        market_options::flow::verification,
        option_flow_stream::ws,
        option_flow_stream::sse,
        option_flow_stream::snapshot,
        accounts::overview,
        accounts::activity,
        accounts::subaccounts::subaccount_overview,
        accounts::subaccounts::subaccount_entity_detail,
        accounts::subaccounts::subaccount_upsert_entity,
        accounts::subaccounts::subaccount_record_broker_valuation,
        accounts::subaccounts::subaccount_allocate,
        accounts::subaccounts::subaccount_bind_profile_or_strategy,
        accounts::subaccounts::subaccount_set_execution_mode,
        accounts::subaccounts::subaccount_strategy_switch,
        accounts::subaccounts::execution_stop_new_orders
    ),
    components(schemas(
        radar::RadarScope,
        radar::RadarFocus,
        radar::watermarks::RadarDecimalText,
        radar::watermarks::WatermarkSource,
        radar::watermarks::PendingBackfillWindow,
        radar::watermarks::SettledSparseDrilldown,
        radar::watermarks::DayPartitionReceipt,
        radar::watermarks::PartitionReceiptDrilldown,
        radar::watermarks::RadarSourceWatermark,
        radar::watermarks::RadarWatermarksResponse,
        radar::watermarks::UnderlyingOverlayBar,
        radar::watermarks::OptionOverlayActivitySummary,
        radar::watermarks::OptionOverlaySkewSummary,
        radar::watermarks::OptionOverlayContractRow,
        radar::watermarks::OptionOverlayResponse,
        research_index::ResearchDecimalText,
        research_index::ResearchLogicalCategory,
        research_index::ResearchObjectRef,
        research_index::ResearchLicenseSummary,
        research_index::ResearchReviewState,
        research_index::ScreenerFreshness,
        research_index::ScreenerDatasetWindow,
        research_index::ScreenerApplicabilityBounds,
        research_index::FactorInstrumentRankRow,
        research_index::FactorUniverseScreener,
        research_index::FactorScreenerItem,
        research_index::FactorScreenerResponse,
        research_index::FormulaDagSummary,
        research_index::OriginalSourceReference,
        research_index::SampleIntervalSummary,
        research_index::DataGapSummary,
        research_index::ValidationHoldoutSummary,
        research_index::CorrelationMatrixSummary,
        research_index::ResearchArtifactMetadata,
        research_index::ResearchEnvelopeView,
        research_index::ResearchCatalogItem,
        research_index::ResearchCatalogPage,
        research_index::ResearchLineageNeighbor,
        research_index::ResearchLineageEdge,
        research_index::ResearchLineageIntegrity,
        research_index::ResearchLineageResponse,
        research_index::CapacitySnapshotState,
        research_index::DispatcherStatus,
        research_index::GpuTierName,
        research_index::ResearchNodeState,
        research_index::NodeVerificationMode,
        research_index::ColabDispatcherCapacityView,
        research_index::ResearchNodeCapacityView,
        research_index::ResearchCapacityResponse,
        BacktestSummary,
        ErrorBody,
        ErrorDetail,
        Health,
        Check,
        market::MarketStatus,
        market::InstrumentStatus,
        jobs::JobRequest,
        jobs::SubmitRequest,
        jobs::JobRequestView,
        bundle_jobs::BundleSubmission,
        bundle_jobs::BundleRequestView,
        strategy_bundle::PaperStrategyVersion,
        strategy_bundle::PaperStrategyPreview,
        paper_strategies::PaperStrategyIndex,
        bundle_jobs::StrategyDocument,
        bundle_jobs::RegisteredStrategy,
        strategy_bundle::Location,
        jobs::JobStatus,
        jobs::Job,
        jobs::Page,
        jobs::BacktestVisibility,
        jobs::Accepted,
        jobs::StrategyParams,
        research::Dataset,
        research::DatasetList,
        research::ResearchReport,
        research::Metrics,
        research::Window,
        research::WindowMetrics,
        research::Coverage,
        research::ExecutionAudit,
        research::Fill,
        research::BlockedOrder,
        accounts::subaccounts::SubAccountOverview,
        accounts::subaccounts::EntityConnectionView,
        accounts::subaccounts::EntityBrokerValuationView,
        accounts::subaccounts::EntityFundingVerificationView,
        accounts::subaccounts::RiskProfileSpec,
        accounts::subaccounts::BoundRiskProfileView,
        accounts::subaccounts::RiskUtilizationView,
        accounts::subaccounts::StopFenceView,
        accounts::subaccounts::SubAccountSignalView,
        accounts::subaccounts::SubAccountHoldingView,
        accounts::subaccounts::VirtualSubAccountView,
        accounts::subaccounts::EntityReconciliationView,
        accounts::subaccounts::EntityAccountView,
        accounts::subaccounts::CoordinatedChildLegView,
        accounts::subaccounts::CoordinatedOrderView,
        accounts::subaccounts::OpenReservationView,
        accounts::subaccounts::FillChildAllocationView,
        accounts::subaccounts::ApportionedFillView,
        accounts::subaccounts::RiskBlockHistoryEntry,
        accounts::subaccounts::AttributionBucketView,
        accounts::subaccounts::AttributionBreakdownView,
        accounts::subaccounts::EntityAccountDetail,
        accounts::subaccounts::UpsertEntityAccountRequest,
        accounts::subaccounts::RecordBrokerValuationRequest,
        accounts::subaccounts::SubAccountAllocationRequest,
        accounts::subaccounts::StrategyBindingSpec,
        accounts::subaccounts::SubAccountBindingRequest,
        accounts::subaccounts::SubAccountBindingResponse,
        accounts::subaccounts::LiveGrantSpec,
        accounts::subaccounts::SetExecutionModeRequest,
        accounts::subaccounts::StrategySwitchRequest,
        accounts::subaccounts::StrategySwitchView,
        accounts::subaccounts::StopNewOrdersRequest,
        accounts::subaccounts::StopNewOrdersResponse
    ))
)]
pub struct ApiDoc;
