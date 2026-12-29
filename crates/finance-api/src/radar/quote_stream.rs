//! Subscriptions share the radar's one Terminal connection. Only an acknowledged
//! contract gets a latest-value slot. No file, archive or trade queue for quotes.
mod ipc;

use super::{
    Config,
    session::{self, Clock},
};
use chrono::{Datelike, NaiveDate};
use finance_collector::radar::{exact, morning_settlement, positive_price, valid_root};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use tokio::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, Ord, PartialOrd)]
#[serde(deny_unknown_fields)]
struct Contract {
    root: String,
    expiration: NaiveDate,
    strike: String,
    right: String,
}

impl Contract {
    fn mills(&self) -> Option<u64> {
        let strike = positive_price(&self.strike)?;
        if !valid_root(&self.root)
            || !matches!(self.right.as_str(), "C" | "P")
            || exact(strike) != self.strike
            || strike.scale() > 3
        {
            return None;
        }
        u64::try_from(strike * Decimal::from(1000)).ok()
    }

    fn current(&self, clock: Clock, config: &Config) -> bool {
        let last = if morning_settlement(&self.root) {
            session::prior(self.expiration, config)
        } else {
            Some(self.expiration)
        };
        last.is_some_and(|d| d > clock.day || d == clock.day && clock.minute() < clock.close)
    }

    fn request(&self, id: u32, add: bool) -> Message {
        let expiry = self.expiration;
        Message::Text(json!({
            "msg_type":"STREAM", "sec_type":"OPTION", "req_type":"QUOTE",
            "id":id, "add":add, "contract":{
                "root":self.root, "strike":self.mills().expect("validated"),
                "expiration":expiry.year() * 10000 + expiry.month() as i32 * 100 + expiry.day() as i32,
                "right":self.right
            }
        }).to_string().into())
    }
}

fn default_limit() -> usize {
    16
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    non_display: bool,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    positions: BTreeSet<Contract>,
    #[serde(default)]
    orders: BTreeSet<Contract>,
    #[serde(default)]
    watch: BTreeSet<Contract>,
}

impl Plan {
    pub(super) fn valid(&self) -> bool {
        self.non_display
            && (1..=512).contains(&self.limit)
            && self.resident().all(|key| key.mills().is_some())
            && self.resident().collect::<BTreeSet<_>>().len() <= self.limit
    }

    fn resident(&self) -> impl Iterator<Item = &Contract> {
        self.positions.iter().chain(&self.orders).chain(&self.watch)
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Query {
    Latest {
        contract: Contract,
    },
    Candidate {
        contract: Contract,
        ttl_seconds: u32,
    },
    Remove {
        contract: Contract,
    },
    /// A replacement is atomic. A capacity error never evicts protected interests.
    Portfolio {
        positions: BTreeSet<Contract>,
        orders: BTreeSet<Contract>,
    },
}

struct Pending {
    key: Contract,
    add: bool,
    sent: Instant,
}

struct Slot {
    since_ms: i64,
    newest_ms: i64,
    row: Option<Value>,
}

pub(super) struct Stream {
    plan: Plan,
    candidates: BTreeMap<Contract, Instant>,
    generation: String,
    pending: BTreeMap<u32, Pending>,
    // Only QUOTE allocates IDs between the TRADE handshake and disconnect.
    // A wrapping range retains duplicates without a growing acknowledgement log.
    quote_ids: Option<(u32, u32)>,
    active: BTreeMap<Contract, Slot>,
    rejected: BTreeSet<Contract>,
    sequence: u64,
    server: ipc::Server,
}

impl Stream {
    pub(super) fn open(cfg: &Config) -> anyhow::Result<Option<Self>> {
        let Some(theta) = cfg.theta_stream() else {
            return Ok(None);
        };
        let Some(plan) = theta.quotes.clone() else {
            return Ok(None);
        };
        anyhow::ensure!(plan.valid(), "invalid private option quote profile");
        let dir = theta
            .quote_dir
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing private radar root"))?;
        Ok(Some(Self {
            plan,
            candidates: BTreeMap::new(),
            generation: String::new(),
            sequence: 0,
            pending: BTreeMap::new(),
            quote_ids: None,
            active: BTreeMap::new(),
            rejected: BTreeSet::new(),
            server: ipc::Server::bind(dir)?,
        }))
    }

    pub(super) fn reset(&mut self) {
        self.generation = format!(
            "{:016x}{:016x}",
            getrandom::u64().expect("OS randomness"),
            getrandom::u64().expect("OS randomness")
        );
        self.sequence = 0;
        self.pending.clear();
        self.quote_ids = None;
        self.active.clear();
        self.rejected.clear();
    }

    fn query(&mut self, query: Query, clock: Clock, cfg: &Config) -> Value {
        match query {
            Query::Portfolio { positions, orders } => {
                if positions
                    .iter()
                    .chain(&orders)
                    .any(|k| k.mills().is_none() || !k.current(clock, cfg))
                {
                    return json!({"error":"invalid_contract"});
                }
                let mut next = self.plan.clone();
                next.positions = positions;
                next.orders = orders;
                if next.positions.union(&next.orders).count() > next.limit {
                    return json!({"error":"protected_capacity"});
                }
                self.plan = next;
            }
            Query::Candidate {
                contract,
                ttl_seconds,
            } => {
                if contract.mills().is_none()
                    || !contract.current(clock, cfg)
                    || !(1..=3600).contains(&ttl_seconds)
                {
                    return json!({"error":"invalid_candidate"});
                }
                let wanted = self.wanted();
                if !wanted.contains(&contract) && wanted.len() >= self.plan.limit {
                    return json!({"error":"quote_capacity"});
                }
                self.candidates.insert(
                    contract,
                    Instant::now() + Duration::from_secs(ttl_seconds.into()),
                );
            }
            Query::Remove { contract } => {
                self.candidates.remove(&contract);
            }
            Query::Latest { contract } => {
                if self.rejected.contains(&contract) {
                    return json!({"error":"subscription_rejected"});
                }
                if self.wanted().contains(&contract)
                    && !self.pending.values().any(|p| p.key == contract)
                    && let Some(slot) = self.active.get(&contract)
                    && let Some(value) = &slot.row
                    && (0..=3000).contains(&(clock.utc.timestamp_millis() - slot.newest_ms))
                {
                    return value.clone();
                }
                return json!({"error":"quote_unavailable"});
            }
        }
        json!({"accepted":true})
    }

    fn wanted(&self) -> Vec<Contract> {
        let mut seen = BTreeSet::new();
        self.plan
            .resident()
            .chain(self.candidates.keys())
            .filter(|k| seen.insert(*k))
            .take(self.plan.limit)
            .cloned()
            .collect()
    }

    // Bounded work per radar tick. IPC replies never await a slow client here.
    pub(super) fn poll(&mut self, clock: Clock, cfg: &Config, id: &mut u32) -> Vec<Message> {
        let valid = |k: &Contract| k.current(clock, cfg);
        self.plan.positions.retain(valid);
        self.plan.orders.retain(valid);
        self.plan.watch.retain(valid);
        self.candidates
            .retain(|k, until| valid(k) && *until > Instant::now());
        for _ in 0..32 {
            let Ok((query, reply)) = self.server.rx.try_recv() else {
                break;
            };
            if !reply.is_closed() {
                let _ = reply.send(self.query(query, clock, cfg));
            }
        }
        let wanted = self.wanted();
        self.candidates.retain(|k, _| wanted.contains(k));
        // No acknowledgement means no usable slot until a new session.
        // Retain unacknowledged requests against the slot limit. A delayed
        // unsubscribe can still release its slot, but no stale book is usable.
        for p in self.pending.values() {
            if p.sent.elapsed() >= Duration::from_secs(10) {
                self.rejected.insert(p.key.clone());
            }
        }
        self.rejected
            .retain(|k| wanted.contains(k) || self.active.contains_key(k));
        let mut requests = Vec::new();
        let mut slots = self.active.len() + self.pending.values().filter(|p| p.add).count();
        let unwanted = self
            .active
            .keys()
            .filter(|k| !wanted.contains(k))
            .cloned()
            .map(|k| (k, false));
        let additions = wanted
            .iter()
            .filter(|k| !self.active.contains_key(k))
            .cloned()
            .map(|k| (k, true));
        for (key, add) in unwanted.chain(additions) {
            if self.pending.values().any(|p| p.key == key) || self.rejected.contains(&key) {
                continue;
            }
            if add && slots >= self.plan.limit {
                break;
            }
            slots += usize::from(add);
            *id = id.wrapping_add(1);
            self.quote_ids.get_or_insert((*id, *id)).1 = *id;
            requests.push(key.request(*id, add));
            self.pending.insert(
                *id,
                Pending {
                    key,
                    add,
                    sent: Instant::now(),
                },
            );
            if requests.len() >= 8 {
                break;
            }
        }
        requests
    }

    /// Intercept only responses to our own per-contract requests. A quote
    /// rejection must not tear down the independent full TRADE subscription.
    pub(super) fn response(&mut self, raw: &[u8], clock: Clock) -> bool {
        #[derive(Deserialize)]
        struct Response<'a> {
            #[serde(borrow)]
            header: Header<'a>,
        }
        #[derive(Deserialize)]
        struct Header<'a> {
            r#type: &'a str,
            req_id: u32,
            status: &'a str,
            response: &'a str,
        }
        let Ok(Response { header: h }) = serde_json::from_slice(raw) else {
            return false;
        };
        if h.r#type != "REQ_RESPONSE" || h.status != "CONNECTED" {
            return false;
        }
        let Some(p) = self.pending.remove(&h.req_id) else {
            return self.quote_ids.is_some_and(|(first, last)| {
                h.req_id.wrapping_sub(first) <= last.wrapping_sub(first)
            });
        };
        if p.add && p.sent.elapsed() >= Duration::from_secs(10) {
            self.rejected.insert(p.key.clone());
        }
        if p.add && h.response == "SUBSCRIBED" {
            let since_ms = clock.utc.timestamp_millis();
            self.active.insert(
                p.key,
                Slot {
                    since_ms,
                    newest_ms: since_ms,
                    row: None,
                },
            );
        } else if !p.add && matches!(h.response, "UNSUBSCRIBED" | "SUBSCRIBED") {
            self.active.remove(&p.key);
            self.rejected.remove(&p.key);
        } else {
            // A rejected removal does not establish that capacity was freed.
            self.rejected.insert(p.key);
        }
        true
    }

    pub(super) fn observe(&mut self, raw: &[u8], clock: Clock) {
        if self.active.is_empty() {
            return;
        }
        let Ok(frame) = serde_json::from_slice::<Wire>(raw) else {
            return;
        };
        let c = frame.contract;
        let Some(expiration) = super::theta::date(&c.expiration.to_string()) else {
            return;
        };
        if c.security_type != "OPTION" || c.strike == 0 || c.strike > 100_000_000_000 {
            return;
        }
        let contract = Contract {
            root: c.root,
            expiration,
            strike: exact(Decimal::new(c.strike as i64, 3)),
            right: c.right,
        };
        let Some(slot) = self.active.get_mut(&contract) else {
            return;
        };
        let q = frame.quote;
        let Some(ms) = q["ms_of_day"]
            .as_i64()
            .filter(|n| (0..86_400_000).contains(n))
        else {
            slot.row = None;
            return;
        };
        if q["date"].as_u64()
            != Some(
                clock
                    .day
                    .format("%Y%m%d")
                    .to_string()
                    .parse()
                    .unwrap_or_default(),
            )
        {
            return;
        }
        let event = clock.utc.timestamp_millis() - i64::from(clock.ms) + ms;
        if event < slot.since_ms || event < slot.newest_ms {
            return;
        }
        slot.row = None;
        if event > clock.utc.timestamp_millis() {
            return;
        }
        slot.newest_ms = event;
        let price = |k: &str| positive_price(&q[k].to_string());
        let (Some(bid), Some(ask)) = (price("bid"), price("ask")) else {
            return;
        };
        if bid > ask
            || ["bid", "ask"].iter().any(|side| {
                q[format!("{side}_size")].as_u64().is_none_or(|v| v == 0)
                    || q[format!("{side}_exchange")].as_i64().is_none()
                    || q[format!("{side}_condition")].as_i64().is_none()
            })
        {
            return;
        }
        self.sequence += 1;
        slot.row = Some(
            json!({"dataset":"THETA","schema":"quote","contract":contract,
            "received_ns":clock.utc.timestamp_nanos_opt().unwrap().to_string(),"generation":self.generation,
            "quote":{"ts_event":(event*1_000_000).to_string(),"sequence":self.sequence,
            "bid":exact(bid),"ask":exact(ask),"bid_size":q["bid_size"].to_string(),"ask_size":q["ask_size"].to_string(),
            "bid_condition":q["bid_condition"],"ask_condition":q["ask_condition"],
            "bid_exchange":q["bid_exchange"],"ask_exchange":q["ask_exchange"]}}),
        );
    }
}

#[derive(Deserialize)]
struct Wire {
    contract: WireKey,
    quote: Value,
}
#[derive(Deserialize)]
struct WireKey {
    security_type: String,
    root: String,
    expiration: u32,
    strike: u64,
    right: String,
}

#[cfg(test)]
mod tests;
