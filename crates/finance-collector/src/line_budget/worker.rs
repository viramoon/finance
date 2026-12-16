use std::sync::Arc;

use finance_ib::market::{
    MarketDataType, MarketError, MarketEvent, MarketNotice, MarketObservation, MarketSubscription,
    Product, QuoteField, RequestKey,
};
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
    time::Instant,
};

use super::{LineMessage, LinePool, LineUpdate, LiveLine, Shared};
use crate::option_exposure::DecimalObservation;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Feed {
    Reading,
    Sampled,
    Denied,
    Throttled,
    Lost,
}

pub(super) struct Worker {
    pub(super) started: Instant,
    feed: watch::Receiver<Feed>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<Result<(), MarketError>>>,
}

impl Worker {
    pub(super) fn start<S: MarketSubscription + 'static>(
        shared: Arc<Shared>,
        key: RequestKey,
        pool: LinePool,
        subscription: S,
    ) -> Self {
        let (stop, cancel) = oneshot::channel();
        let (signal, feed) = watch::channel(Feed::Reading);
        shared.opened(key, pool);
        Self {
            started: Instant::now(),
            feed,
            stop: Some(stop),
            task: Some(tokio::spawn(read_line(
                shared,
                key,
                subscription,
                signal,
                cancel,
            ))),
        }
    }

    pub(super) fn feed(&self) -> Feed {
        if self.task.as_ref().is_none_or(JoinHandle::is_finished) {
            Feed::Lost
        } else {
            *self.feed.borrow()
        }
    }

    pub(super) async fn cancel(&mut self) -> Result<(), MarketError> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let result = self.task.as_mut().expect("allocated reader").await;
        self.task = None;
        result.map_err(|_| MarketError::Transport)?
    }

    pub(super) async fn abort(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

async fn read_line<S: MarketSubscription>(
    shared: Arc<Shared>,
    key: RequestKey,
    mut subscription: S,
    signal: watch::Sender<Feed>,
    mut cancel: oneshot::Receiver<()>,
) -> Result<(), MarketError> {
    let mut observation = MarketObservation::default();
    loop {
        let event = tokio::select! {
            biased;
            _ = &mut cancel => {
                shared.closed(key);
                return subscription.cancel().await;
            }
            event = subscription.next() => event,
        };
        let feed = match event {
            Ok(Some(event)) => {
                observation.apply(event.clone());
                shared.event(key, &observation, event)
            }
            Err(MarketError::Pacing) => {
                shared.pacing.note_pacing();
                Feed::Throttled
            }
            Err(MarketError::NotEntitled) => Feed::Denied,
            _ => Feed::Lost,
        };
        if signal.send_if_modified(|previous| {
            let changed = *previous != feed;
            *previous = feed;
            changed
        }) {
            shared.changed.notify_one();
        }
        if matches!(feed, Feed::Denied | Feed::Throttled | Feed::Lost) {
            shared.closed(key);
            cancel.await.map_err(|_| MarketError::Disconnected)?;
            return subscription.cancel().await;
        }
    }
}

impl Shared {
    fn publish(&self, key: RequestKey, generation: u64, message: LineMessage) {
        let _ = self.updates.send(LineUpdate {
            key,
            generation,
            message,
        });
    }

    fn opened(&self, key: RequestKey, pool: LinePool) {
        let mut state = self.state.lock().expect("line state");
        state.generation += 1;
        let generation = state.generation;
        state.live.insert(
            key,
            LiveLine {
                pool,
                generation,
                receiving: true,
                invalidated: false,
                sampled_oi: false,
                sampled_greeks: false,
            },
        );
        state.coverage.opened(key, self.now());
        self.publish(key, generation, LineMessage::Opened);
    }

    pub(super) fn closed(&self, key: RequestKey) {
        let mut state = self.state.lock().expect("line state");
        let Some(line) = state.live.get_mut(&key).filter(|line| line.receiving) else {
            return;
        };
        line.receiving = false;
        let generation = line.generation;
        state.coverage.closed(key, self.now());
        if key.product == Product::EquityL1 {
            state.spots.remove(&key.con_id);
            state.live_quotes.remove(&key.con_id);
        }
        self.publish(key, generation, LineMessage::Closed);
    }

    fn event(&self, key: RequestKey, observation: &MarketObservation, event: MarketEvent) -> Feed {
        let mut state = self.state.lock().expect("line state");
        let Some(line) = state.live.get(&key).filter(|line| line.receiving) else {
            return Feed::Lost;
        };
        // Transport notices still govern the owner while stale market data
        // must not reach the new contract or downstream consumers.
        let control = match &event {
            MarketEvent::Notice(MarketNotice::NotEntitled | MarketNotice::CompetingSession) => {
                Some(Feed::Denied)
            }
            MarketEvent::Notice(MarketNotice::Pacing) => {
                self.pacing.note_pacing();
                Some(Feed::Throttled)
            }
            _ => None,
        };
        if line.invalidated {
            return control.unwrap_or(Feed::Reading);
        }
        let generation = line.generation;
        let evidence = observation.evidence();
        let realtime = evidence.market_data_type == Some(MarketDataType::Realtime);
        let now = self.now();
        let observed = match &event {
            MarketEvent::DataType(_) if !realtime => {
                state.live_quotes.remove(&key.con_id);
                state.model_gamma.remove(&key.con_id);
                state.spots.remove(&key.con_id);
                let line = state.live.get_mut(&key).expect("receiving line");
                line.sampled_oi = false;
                line.sampled_greeks = false;
                false
            }
            MarketEvent::Quote {
                field,
                delayed,
                value,
                received_at,
            } => {
                let current = evidence
                    .market_data_type
                    .is_some_and(|kind| kind.is_delayed() == *delayed);
                let valid = value.as_ref().filter(|price| price.value() > 0.into());
                if key.product == Product::EquityL1
                    && *field == QuoteField::LastPrice
                    && let Some(price) = valid.filter(|_| realtime && current)
                {
                    state.spots.insert(key.con_id, price.clone());
                    if *received_at - now <= chrono::TimeDelta::seconds(1)
                        && state
                            .live_quotes
                            .get(&key.con_id)
                            .is_none_or(|last| *received_at >= last.observed_at)
                    {
                        state.live_quotes.insert(
                            key.con_id,
                            DecimalObservation {
                                observed_at: (*received_at).min(now),
                                value: price.clone(),
                            },
                        );
                    }
                }
                current
                    && valid.is_some()
                    && *field != QuoteField::CumulativeVolume
                    && (evidence.bid_ask_valid || *field == QuoteField::LastPrice)
            }
            MarketEvent::OpenInterest {
                right,
                value: Some(value),
                received_at,
            } if realtime
                && key.product == Product::Opra
                && key.parameters.option_open_interest =>
            {
                let super::State {
                    options,
                    interest,
                    live,
                    ..
                } = &mut *state;
                let accepted = options.get(&key.con_id).is_some_and(|contract| {
                    interest.record(contract, *right, value, *received_at, now)
                });
                live.get_mut(&key).expect("receiving line").sampled_oi |= accepted;
                accepted
            }
            MarketEvent::Greeks(fields) if realtime && !fields.delayed => {
                if fields.source == finance_ib::market::GreeksSource::Model
                    && let Some(gamma) = &fields.gamma
                    && gamma.value() >= 0.into()
                    && fields.received_at - now <= chrono::TimeDelta::seconds(1)
                    && state.options.contains_key(&key.con_id)
                    && state
                        .model_gamma
                        .get(&key.con_id)
                        .is_none_or(|last| fields.received_at >= last.observed_at)
                {
                    state.model_gamma.insert(
                        key.con_id,
                        DecimalObservation {
                            observed_at: fields.received_at.min(now),
                            value: gamma.clone(),
                        },
                    );
                    state
                        .live
                        .get_mut(&key)
                        .expect("receiving line")
                        .sampled_greeks |=
                        [&fields.delta, &fields.gamma, &fields.vega, &fields.theta]
                            .iter()
                            .all(|value| value.is_some());
                }
                fields.gamma.is_some()
            }
            _ => false,
        };
        if observed {
            state.coverage.observed(key, now);
        }
        let line = &state.live[&key];
        let feed = control.unwrap_or(if realtime && line.sampled_oi && line.sampled_greeks {
            Feed::Sampled
        } else {
            Feed::Reading
        });
        self.publish(key, generation, LineMessage::Event(event));
        feed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::line_budget::{
        BudgetConfig, LineScheduler, interest::InterestRequest, session::option_key,
    };
    use finance_ib::market::{
        ConfirmedContract, ContractKind, GreeksSource, OptionContract, OptionGreeks, OptionRight,
        option_market_date,
    };

    #[tokio::test(start_paused = true)]
    async fn only_realtime_matching_oi_and_same_generation_greeks_complete_rotation() {
        let scheduler = LineScheduler::new(BudgetConfig::default(), Vec::new()).unwrap();
        let handle = scheduler.handle();
        let shared = &scheduler.shared;
        let key = option_key(99);
        let at = shared.now();
        let expiry = option_market_date(at).unwrap();
        let contract = ConfirmedContract {
            con_id: 99,
            symbol: "SYNTH".into(),
            primary_exchange: None,
            kind: ContractKind::Option(OptionContract {
                expiry,
                strike: "125".parse().unwrap(),
                right: OptionRight::Call,
                multiplier: "100".parse().unwrap(),
                underlying_con_id: 1,
            }),
            liquid_hours: Vec::new(),
        };
        shared
            .state
            .lock()
            .unwrap()
            .options
            .insert(key.con_id, contract);
        let query = InterestRequest {
            underlying_con_id: Some(1),
            ..Default::default()
        };
        let oi = |right, value: Option<&str>| MarketEvent::OpenInterest {
            right,
            value: value.map(|text| text.parse().unwrap()),
            received_at: at,
        };
        let greeks = |delayed| {
            MarketEvent::Greeks(Box::new(OptionGreeks {
                source: GreeksSource::Model,
                delayed,
                received_at: at,
                implied_volatility: None,
                delta: Some("0.3".parse().unwrap()),
                gamma: Some("0.1".parse().unwrap()),
                vega: Some("1".parse().unwrap()),
                theta: Some("-1".parse().unwrap()),
                option_price: None,
                underlying_price: None,
                pv_dividend: None,
            }))
        };
        let mut observation = MarketObservation::default();
        let mut send = |event: MarketEvent| {
            observation.apply(event.clone());
            shared.event(key, &observation, event)
        };
        shared.opened(key, LinePool::Rotation);
        assert_eq!(send(oi(OptionRight::Call, Some("2"))), Feed::Reading);
        for kind in [
            MarketDataType::Delayed,
            MarketDataType::Frozen,
            MarketDataType::DelayedFrozen,
        ] {
            send(MarketEvent::DataType(Some(kind)));
            assert_eq!(send(oi(OptionRight::Call, Some("2"))), Feed::Reading);
        }
        send(MarketEvent::DataType(Some(MarketDataType::Realtime)));
        assert_eq!(send(greeks(false)), Feed::Reading);
        assert_eq!(send(oi(OptionRight::Put, Some("3"))), Feed::Reading);
        assert_eq!(send(oi(OptionRight::Call, None)), Feed::Reading);
        assert!(
            handle
                .option_interest(&query)
                .unwrap()
                .current
                .points
                .is_empty()
        );
        assert_eq!(send(oi(OptionRight::Call, Some("0"))), Feed::Sampled);
        send(MarketEvent::DataType(None));
        send(MarketEvent::DataType(Some(MarketDataType::Realtime)));
        assert_eq!(send(greeks(true)), Feed::Reading);
        assert_eq!(send(oi(OptionRight::Call, Some("4"))), Feed::Reading);
        let MarketEvent::Greeks(mut quote) = greeks(false) else {
            unreachable!()
        };
        quote.source = GreeksSource::Bid;
        assert_eq!(send(MarketEvent::Greeks(quote.clone())), Feed::Reading);
        quote.source = GreeksSource::Model;
        quote.received_at += chrono::TimeDelta::seconds(5);
        assert_eq!(send(MarketEvent::Greeks(quote)), Feed::Reading);
        assert_eq!(send(greeks(false)), Feed::Sampled);
        shared.closed(key);
        assert_eq!(send(oi(OptionRight::Call, Some("6"))), Feed::Lost);
        shared.opened(key, LinePool::Rotation);
        assert_eq!(send(greeks(false)), Feed::Reading);
        let window = handle.option_interest(&query).unwrap();
        assert_eq!(window.current.points.len(), 1);
        assert_eq!(window.current.points[0].calls.as_deref(), Some("4"));
        assert!(window.previous.is_none());

        let day = window.current.session_date;
        {
            let mut state = shared.state.lock().unwrap();
            let mut refreshed = state.options[&key.con_id].clone();
            let ContractKind::Option(fields) = &mut refreshed.kind else {
                panic!()
            };
            fields.multiplier = "100.00".parse().unwrap();
            state.confirm_option(day, refreshed.clone());
            assert!(!state.live[&key].invalidated);
            assert!(state.model_gamma.contains_key(&key.con_id));
            let ContractKind::Option(fields) = &mut refreshed.kind else {
                panic!()
            };
            fields.expiry = day.succ_opt().unwrap();
            state.confirm_option(day, refreshed);
            assert!(state.live[&key].invalidated);
            assert!(!state.model_gamma.contains_key(&key.con_id));
        }
        assert_eq!(send(oi(OptionRight::Call, Some("99"))), Feed::Reading);
        assert_eq!(send(greeks(false)), Feed::Reading);
        assert!(
            !shared
                .state
                .lock()
                .unwrap()
                .model_gamma
                .contains_key(&key.con_id)
        );
        assert_eq!(
            send(MarketEvent::Notice(MarketNotice::Pacing)),
            Feed::Throttled
        );
        assert!(shared.pacing.notices.borrow().is_some());
        let next = InterestRequest {
            expiry: day.succ_opt(),
            ..query
        };
        assert!(
            handle
                .option_interest(&next)
                .unwrap()
                .current
                .points
                .is_empty()
        );
        shared.closed(key);
        shared.opened(key, LinePool::Rotation);
        assert_eq!(send(oi(OptionRight::Call, Some("8"))), Feed::Reading);
        assert_eq!(send(greeks(false)), Feed::Sampled);
        assert_eq!(
            handle.option_interest(&next).unwrap().current.points[0]
                .calls
                .as_deref(),
            Some("8")
        );
    }
}
