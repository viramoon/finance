//! In-memory depth transport for downstream lifecycle tests.

use crate::{Error, Result, depth::DepthRequest};
use ibapi::{
    Client,
    contracts::{Contract, SecurityType},
    market_data::realtime::ExactMarketDepth,
    replay::{MarketReplay, MarketWrite},
    subscriptions::Subscription,
};
use tokio::sync::oneshot;

/// Retains the real SDK's in-memory subscription and drop behavior.
pub struct ReplayDepth {
    replay: MarketReplay,
    client: Client,
}

/// Outbound depth request evidence from the in-memory transport.
#[derive(Debug, Eq, PartialEq)]
pub enum ReplayDepthWrite {
    SubscribeDepth {
        request_id: Option<i32>,
        con_id: Option<i32>,
        exchange: Option<String>,
        rows: Option<i32>,
        smart_depth: bool,
    },
    CancelDepth {
        request_id: Option<i32>,
        smart_depth: bool,
    },
}

/// Opaque handle with the real SDK's cancellation and drop behavior.
pub struct ReplayDepthSubscription(Subscription<ExactMarketDepth>);

impl ReplayDepth {
    pub fn open() -> Result<Self> {
        let (replay, client) = MarketReplay::open().map_err(Error::from_sdk)?;
        Ok(Self { replay, client })
    }

    pub async fn subscribe(&self, request: &DepthRequest) -> Result<ReplayDepthSubscription> {
        let contract = Contract {
            contract_id: request.contract().con_id,
            security_type: SecurityType::Stock,
            exchange: "ISLAND".into(),
            currency: "USD".into(),
            ..Contract::default()
        };
        let rows = i32::try_from(request.rows())
            .map_err(|_| Error::Config("invalid replay depth rows".into()))?;
        self.client
            .market_depth(&contract, rows)
            .subscribe_exact()
            .await
            .map(ReplayDepthSubscription)
            .map_err(Error::from_sdk)
    }

    pub async fn close(&self) {
        self.client.disconnect().await;
    }

    pub fn writes(&self) -> Vec<ReplayDepthWrite> {
        self.replay
            .writes()
            .into_iter()
            .map(|write| match write {
                MarketWrite::SubscribeDepth {
                    request_id,
                    con_id,
                    exchange,
                    rows,
                    smart_depth,
                } => ReplayDepthWrite::SubscribeDepth {
                    request_id,
                    con_id,
                    exchange,
                    rows,
                    smart_depth,
                },
                MarketWrite::CancelDepth {
                    request_id,
                    smart_depth,
                } => ReplayDepthWrite::CancelDepth {
                    request_id,
                    smart_depth,
                },
                other => panic!("unexpected depth replay packet: {other:?}"),
            })
            .collect()
    }

    pub fn hold_next_write(&self) -> oneshot::Sender<()> {
        self.replay.hold_next_write()
    }

    pub fn is_closed(&self) -> bool {
        self.replay.is_closed()
    }
}

impl ReplayDepthSubscription {
    pub async fn cancel(self) -> Result<()> {
        self.0.try_cancel().await.map_err(Error::from_sdk)
    }
}
