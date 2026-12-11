use std::collections::HashSet;

use finance_ib::{
    depth::{DepthSymbol, VENUE},
    market::ContractQuery,
};
use finance_market_protocol::InstrumentId;
use serde::Serialize;
use tokio::sync::watch;
use utoipa::ToSchema;

use super::watchlist;

/// F1 IDs within the deployment's instrument registry, independent of active feeds.
pub struct SubscriptionInstrumentRegistry(HashSet<InstrumentId>);

impl FromIterator<InstrumentId> for SubscriptionInstrumentRegistry {
    fn from_iter<T: IntoIterator<Item = InstrumentId>>(ids: T) -> Self {
        Self(ids.into_iter().collect())
    }
}

impl Default for SubscriptionInstrumentRegistry {
    fn default() -> Self {
        let mut registry: Self = watchlist()
            .into_iter()
            .filter_map(|query| match query {
                ContractQuery::Equity {
                    symbol,
                    primary_exchange,
                } => Some(format!("{symbol}.{primary_exchange}")),
                _ => None,
            })
            .map(|id| id.parse().expect("default equity instrument ID"))
            .collect();
        for coin in ["BTC", "ETH", "SOL"] {
            for id in [
                format!("{coin}-USD-PERP.HYPERLIQUID"),
                format!("{coin}-USDT.BINANCE"),
                format!("{coin}-USDT-PERP.BINANCE"),
            ] {
                registry
                    .0
                    .insert(id.parse().expect("default crypto instrument ID"));
            }
        }
        registry
    }
}

impl SubscriptionInstrumentRegistry {
    /// Validate the full update and normalize the set before handing it to the owner.
    pub fn validate(
        &self,
        watchlist: Vec<InstrumentId>,
        depth_focus: Option<InstrumentId>,
    ) -> Option<SubscriptionDemand> {
        let (demand, rejected, focus_rejected) = self.reconcile(watchlist, depth_focus);
        (rejected.is_empty() && !focus_rejected).then_some(demand)
    }

    /// Normalize each part independently against the same registry as strict requests.
    pub fn reconcile(
        &self,
        mut watchlist: Vec<InstrumentId>,
        depth_focus: Option<InstrumentId>,
    ) -> (SubscriptionDemand, Vec<InstrumentId>, bool) {
        watchlist.sort_unstable_by(|left, right| left.as_str().cmp(right.as_str()));
        watchlist.dedup();
        let (watchlist, rejected) = watchlist.into_iter().partition(|id| self.0.contains(id));
        let focus_rejected = depth_focus
            .as_ref()
            .is_some_and(|id| !self.0.contains(id) || depth_symbol(id).is_none());
        let demand = SubscriptionDemand {
            watchlist,
            depth_focus: depth_focus.filter(|_| !focus_rejected),
        };
        (demand, rejected, focus_rejected)
    }
}

fn depth_symbol(id: &InstrumentId) -> Option<DepthSymbol> {
    let (symbol, venue) = id.as_str().rsplit_once('.')?;
    if venue != VENUE {
        return None;
    }
    symbol.parse().ok()
}

/// Additional watchlist and page-depth demand. The owner retains its base allocation.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, ToSchema)]
pub struct SubscriptionDemand {
    watchlist: Vec<InstrumentId>,
    #[schema(required = true)]
    depth_focus: Option<InstrumentId>,
}

impl SubscriptionDemand {
    pub fn watchlist(&self) -> &[InstrumentId] {
        &self.watchlist
    }

    pub fn depth_focus(&self) -> Option<DepthSymbol> {
        self.depth_focus.as_ref().and_then(depth_symbol)
    }

    pub(super) fn wants_equity(&self, symbol: &str, exchange: &str) -> bool {
        let venue = if exchange == "ISLAND" {
            VENUE
        } else {
            exchange
        };
        self.watchlist
            .iter()
            .any(|id| id.as_str().rsplit_once('.') == Some((symbol, venue)))
    }
}

/// The HTTP side of the local owner's latest-value channel.
#[derive(Clone)]
pub struct SubscriptionDemandHandle(watch::Sender<SubscriptionDemand>);

impl SubscriptionDemandHandle {
    /// The owner holds the receiver and reconciles snapshots under its own policy.
    pub fn channel() -> (Self, watch::Receiver<SubscriptionDemand>) {
        let (sender, receiver) = watch::channel(SubscriptionDemand::default());
        (Self(sender), receiver)
    }

    pub fn current(&self) -> Option<SubscriptionDemand> {
        (!self.0.is_closed()).then(|| self.0.borrow().clone())
    }

    /// Replace atomically. Equivalent sets do not wake the owner.
    pub fn replace(&self, demand: SubscriptionDemand) -> Option<SubscriptionDemand> {
        self.replace_preserving_depth(demand, false)
    }

    /// Leave the current focus in place when the incoming focus was rejected.
    pub fn replace_preserving_depth(
        &self,
        mut demand: SubscriptionDemand,
        preserve_depth_focus: bool,
    ) -> Option<SubscriptionDemand> {
        let mut accepted = false;
        self.0.send_if_modified(|current| {
            accepted = !self.0.is_closed();
            if preserve_depth_focus {
                demand.depth_focus.clone_from(&current.depth_focus);
            }
            if !accepted || *current == demand {
                return false;
            }
            *current = demand.clone();
            true
        });
        accepted.then_some(demand)
    }
}
