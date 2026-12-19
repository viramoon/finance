//! Bounded, connection-local NBBO matching for the full Theta options tape.
//! Store exact protocol values. Never infer an NBBO from a later quote.
use super::{
    BTreeMap, D, FlowRules, HashMap, Key, MAX_WINDOWS, NaiveDate, Quote, Serialize, Trade, date,
    exact, underlying,
};

#[derive(Serialize, Clone, Debug, PartialEq, Eq)]
pub struct Book {
    pub ms_of_day: u32,
    pub bid: String,
    pub ask: String,
    pub bid_size: Option<u64>,
    pub ask_size: Option<u64>,
    pub bid_exchange: Option<i32>,
    pub ask_exchange: Option<i32>,
    pub bid_condition: Option<i32>,
    pub ask_condition: Option<i32>,
}

#[derive(Serialize, Debug)]
pub struct Print {
    pub root: String,
    pub expiry: NaiveDate,
    pub strike_millis: u64,
    pub right: char,
    pub ms_of_day: u32,
    pub sequence: i64,
    pub exchange: u16,
    pub condition: u16,
    pub price: String,
    pub size: u64,
    pub quote: Option<Book>,
    #[serde(skip)]
    pub received_ns: i64,
}
impl Print {
    pub fn symbol(&self) -> &str {
        underlying(&self.root)
    }
    pub fn contract(&self) -> String {
        format!(
            "{}:{}:{}:{}",
            self.root, self.expiry, self.strike_millis, self.right
        )
    }
    pub fn correction(&self) -> bool {
        matches!(self.condition, 40..=44 | 117)
    }
}

struct Observation {
    at: u32,
    arrival: u64,
    quote: Option<Book>,
    // Only an explicitly received out-of-order update can qualify for a
    // delayed trade. Never backfill from an overwritten earlier book.
    delayed: BTreeMap<u32, Option<Book>>,
}

#[derive(Default)]
pub struct Recorder {
    books: HashMap<Key, Observation>,
    recent: BTreeMap<u64, Key>,
    arrival: u64,
    day: Option<NaiveDate>,
    pub prints: Vec<Print>,
    pub rejected: u64,
}

fn price(value: &serde_json::value::RawValue) -> Option<String> {
    let p = D::from_str_exact(value.get().trim_matches('"')).ok()?;
    (p >= D::ZERO && p <= D::from(100_000_000u32)).then(|| exact(p))
}

impl Recorder {
    /// A failed quote invalidates its own contract. A malformed trade
    /// carries no replacement NBBO. Unknown framing loses book continuity.
    pub fn invalidate(&mut self, bytes: &[u8], rules: &FlowRules<'_>) {
        #[derive(serde::Deserialize)]
        struct Timing {
            date: u32,
            ms_of_day: u32,
        }
        #[derive(serde::Deserialize)]
        struct Envelope<'a> {
            #[serde(borrow)]
            header: super::Header<'a>,
            #[serde(borrow)]
            contract: Option<&'a serde_json::value::RawValue>,
            #[serde(borrow)]
            quote: Option<&'a serde_json::value::RawValue>,
        }
        if let Ok(frame) = serde_json::from_slice::<Envelope<'_>>(bytes) {
            if frame.header.r#type == "TRADE" {
                return;
            }
            if frame.header.r#type == "QUOTE"
                && let Some(c) = frame
                    .contract
                    .and_then(|v| serde_json::from_str::<super::Contract<'_>>(v.get()).ok())
                && let Some(expiry) = date(c.expiration)
                && matches!(c.right, "C" | "P")
            {
                let key = Key {
                    root: c.root.to_owned(),
                    expiry,
                    strike: c.strike,
                    call: c.right == "C",
                };
                if let Some(t) = frame
                    .quote
                    .and_then(|v| serde_json::from_str::<Timing>(v.get()).ok())
                {
                    self.align(rules);
                    if date(t.date) == self.day
                        && t.ms_of_day < 86_400_000
                        && t.ms_of_day <= rules.now_ms.saturating_add(3000)
                    {
                        self.remember(&key, t.ms_of_day, None);
                    }
                } else if let Some(old) = self.books.remove(&key) {
                    self.recent.remove(&old.arrival);
                }
                return;
            }
        }
        self.books.clear();
        self.recent.clear();
    }

    pub fn reset_quotes(&mut self) {
        self.books.clear();
        self.recent.clear();
        self.arrival = 0;
    }
    fn align(&mut self, rules: &FlowRules<'_>) {
        if self.day != Some(rules.day) {
            self.reset_quotes();
            self.day = Some(rules.day);
        }
    }
    pub(super) fn quote(&mut self, key: &Key, q: &Quote<'_>, rules: &FlowRules<'_>) {
        self.align(rules);
        let ms = q.ms_of_day;
        if date(q.date) != self.day || ms >= 86_400_000 || ms > rules.now_ms.saturating_add(3000) {
            return;
        }
        // A missing side invalidates the previous update. Zero, locked and
        // crossed quotes are retained verbatim, not used to infer direction.
        let book = q
            .bid
            .and_then(price)
            .zip(q.ask.and_then(price))
            .map(|(bid, ask)| Book {
                ms_of_day: ms,
                bid,
                ask,
                bid_size: q.bid_size,
                ask_size: q.ask_size,
                bid_exchange: q.bid_exchange,
                ask_exchange: q.ask_exchange,
                bid_condition: q.bid_condition,
                ask_condition: q.ask_condition,
            });
        self.remember(key, ms, book);
    }
    fn remember(&mut self, key: &Key, ms: u32, book: Option<Book>) {
        // A busy minute can exceed the entire cache. Admit the new NBBO
        // immediately, evicting only the least recently updated contract.
        // Arrival order breaks ties when many quotes share a millisecond.
        self.arrival += 1;
        if let Some(prev) = self.books.get_mut(key)
            && prev.at > ms
        {
            self.recent.remove(&prev.arrival);
            prev.arrival = self.arrival;
            // Exchange time determines eligibility, including a tombstone
            // for a missing side. Discard the oldest entries as a unit.
            prev.delayed.insert(ms, book);
            if prev.delayed.len() > 4 {
                prev.delayed.pop_first();
            }
            self.recent.insert(self.arrival, key.clone());
            return;
        }
        let next = Observation {
            at: ms,
            arrival: self.arrival,
            quote: book,
            delayed: BTreeMap::new(),
        };
        if let Some(previous) = self.books.insert(key.clone(), next) {
            self.recent.remove(&previous.arrival);
        }
        self.recent.insert(self.arrival, key.clone());
        if self.recent.len() > MAX_WINDOWS
            && let Some((_, oldest)) = self.recent.pop_first()
        {
            self.books.remove(&oldest);
        }
    }
    pub(super) fn trade(
        &mut self,
        key: &Key,
        t: &Trade<'_>,
        rules: &FlowRules<'_>,
        received_ns: i64,
    ) {
        self.align(rules);
        let Some(price) = price(t.price).filter(|_| {
            date(t.date) == self.day
                && t.ms_of_day < 86_400_000
                && t.size <= 1_000_000_000
                && t.ms_of_day <= rules.now_ms.saturating_add(3000)
                && received_ns > 0
        }) else {
            self.rejected += 1;
            return;
        };
        let quote = self
            .books
            .get(key)
            .and_then(|o| {
                if o.at <= t.ms_of_day {
                    o.quote.as_ref()
                } else {
                    o.delayed
                        .range(..=t.ms_of_day)
                        .next_back()
                        .and_then(|(_, book)| book.as_ref())
                }
            })
            .cloned();
        self.prints.push(Print {
            root: key.root.clone(),
            expiry: key.expiry,
            strike_millis: key.strike,
            right: if key.call { 'C' } else { 'P' },
            ms_of_day: t.ms_of_day,
            sequence: t.sequence,
            exchange: t.exchange,
            condition: t.condition,
            price,
            size: t.size,
            quote,
            received_ns,
        });
    }
}
