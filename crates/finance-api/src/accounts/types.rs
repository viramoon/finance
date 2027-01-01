//! Private, read-only portfolio wire types. No opaque exchange data is exposed.
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;
use utoipa::ToSchema;

// Allocation fractions can have up to 32 decimal places. Preserve the ledger's
// exact representation instead of silently rounding via a narrower decimal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "String")]
#[schema(value_type=String, pattern=r"^-?(0|[1-9][0-9]{0,47})(\.[0-9]{1,32})?$")]
pub(crate) struct MoneyText(String);

impl MoneyText {
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for MoneyText {
    type Error = &'static str;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        static AMOUNT: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"^-?(0|[1-9][0-9]{0,47})(\.[0-9]{1,32})?$").unwrap());
        if !AMOUNT.is_match(&value) {
            return Err("invalid exact decimal");
        }
        Ok(Self(value))
    }
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountOverview {
    pub(super) state: String,
    pub(super) generated_ms: i64,
    pub(super) accounts: Vec<AccountSummary>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountSummary {
    pub(super) view_id: String,
    pub(super) id: String,
    pub(super) source: String,
    pub(super) mode: String,
    pub(super) account_type: String,
    pub(super) currency: String,
    pub(super) state: String,
    pub(super) failure: Option<String>,
    pub(super) as_of_ms: Option<i64>,
    pub(super) from_ms: Option<i64>,
    pub(super) period_start_ms: Option<i64>,
    pub(super) equity: Option<MoneyText>,
    pub(super) cash: Option<MoneyText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) settled_cash: Option<MoneyText>,
    pub(super) margin_used: Option<MoneyText>,
    pub(super) margin_available: Option<MoneyText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) excess_liquidity: Option<MoneyText>,
    pub(super) unrealized: Option<MoneyText>,
    pub(super) realized: Option<MoneyText>,
    pub(super) known_fees: Option<MoneyText>,
    pub(super) funding: Option<MoneyText>,
    pub(super) period_pnl: Option<MoneyText>,
    pub(super) period_return_pct: Option<MoneyText>,
    pub(super) fills: u64,
    pub(super) flows: u64,
    pub(super) issues: Vec<String>,
    pub(super) history: Vec<AccountDay>,
    pub(super) positions: Vec<AccountHolding>,
    pub(super) exposures: Vec<AccountExposure>,
    pub(super) differences: Vec<AccountDifference>,
    pub(super) statistics: Vec<AccountStats>,
    pub(super) reconciliation: Option<PaperReconciliation>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountDay {
    pub(super) day: String,
    pub(super) at_ms: i64,
    pub(super) equity: Option<MoneyText>,
    pub(super) external: Option<MoneyText>,
    /// External flows in this interval, positive for deposits. Absent if unverified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) net_cash_flow: Option<MoneyText>,
    /// Geometrically linked return from the first valuation, in percent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) twr_return_pct: Option<MoneyText>,
    pub(super) pnl: Option<MoneyText>,
    pub(super) return_pct: Option<MoneyText>,
    pub(super) realized: Option<MoneyText>,
    pub(super) unrealized: Option<MoneyText>,
    pub(super) gap: bool,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountHolding {
    pub(super) symbol: String,
    pub(super) asset: String,
    pub(super) currency: String,
    pub(super) bucket: String,
    pub(super) sector: String,
    pub(super) quantity: MoneyText,
    pub(super) expected: MoneyText,
    pub(super) multiplier: MoneyText,
    pub(super) weight_pct: Option<MoneyText>,
    pub(super) cost: Option<MoneyText>,
    pub(super) mark: Option<MoneyText>,
    pub(super) value: Option<MoneyText>,
    pub(super) unrealized: Option<MoneyText>,
    pub(super) realized: Option<MoneyText>,
    pub(super) gamma: Option<MoneyText>,
    pub(super) vega: Option<MoneyText>,
    pub(super) delta: Option<MoneyText>,
    pub(super) theta: Option<MoneyText>,
    pub(super) rho: Option<MoneyText>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountExposure {
    pub(super) axis: String,
    pub(super) name: String,
    pub(super) value: Option<MoneyText>,
    pub(super) weight_pct: Option<MoneyText>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountDifference {
    pub(super) symbol: String,
    pub(super) bucket: String,
    pub(super) expected: MoneyText,
    pub(super) actual: MoneyText,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountStats {
    pub(super) dimension: String,
    pub(super) name: String,
    pub(super) currency: String,
    pub(super) trades: u64,
    pub(super) known: u64,
    pub(super) wins: u64,
    pub(super) losses: u64,
    pub(super) samples: u64,
    pub(super) gain: MoneyText,
    pub(super) loss: MoneyText,
    pub(super) win_pct: Option<MoneyText>,
    pub(super) payoff: Option<MoneyText>,
    pub(super) known_net: Option<MoneyText>,
    pub(super) gross: Option<MoneyText>,
    pub(super) fees: Option<MoneyText>,
    pub(super) funding: Option<MoneyText>,
    pub(super) min_net: Option<MoneyText>,
    pub(super) max_net: Option<MoneyText>,
    pub(super) avg_mfe: Option<MoneyText>,
    pub(super) avg_mae: Option<MoneyText>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PaperReconciliation {
    pub(super) orders: u64,
    pub(super) confirmed: u64,
    pub(super) position_differences: u64,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountActivityPage {
    pub(super) view_id: String,
    pub(super) account: String,
    pub(super) as_of_ms: i64,
    pub(super) state: String,
    pub(super) items: Vec<AccountEvent>,
    pub(super) next_cursor: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountEvent {
    pub(super) kind: String,
    pub(super) event_id: String,
    pub(super) action: String,
    pub(super) currency: String,
    pub(super) at_ms: i64,
    pub(super) opened_ms: Option<i64>,
    pub(super) symbol: Option<String>,
    pub(super) asset: Option<String>,
    pub(super) bucket: Option<String>,
    pub(super) sector: Option<String>,
    pub(super) strategy: Option<String>,
    pub(super) fee_currency: Option<String>,
    pub(super) group_id: Option<String>,
    pub(super) order_key: Option<String>,
    pub(super) trace: Option<String>,
    pub(super) check: Option<String>,
    pub(super) status: Option<String>,
    pub(super) quantity: Option<MoneyText>,
    pub(super) price: Option<MoneyText>,
    pub(super) amount: Option<MoneyText>,
    pub(super) fee: Option<MoneyText>,
    pub(super) reference: Option<MoneyText>,
    pub(super) slippage: Option<MoneyText>,
    pub(super) entry_price: Option<MoneyText>,
    pub(super) gross: Option<MoneyText>,
    pub(super) funding: Option<MoneyText>,
    pub(super) net: Option<MoneyText>,
    pub(super) return_pct: Option<MoneyText>,
    pub(super) mfe: Option<MoneyText>,
    pub(super) mae: Option<MoneyText>,
    pub(super) filled: Option<MoneyText>,
    pub(super) limit_price: Option<MoneyText>,
    pub(super) observations: Option<u64>,
}
