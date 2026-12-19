//! Bounded, connection-local NBBO matching for the full Theta options tape.
//! Store exact protocol values. Never infer an NBBO from a later quote.
use super::{
    BTreeMap, D, FlowRules, HashMap, Key, MAX_WINDOWS, NaiveDate, Quote, Serialize, Trade, date,
    exact, underlying,
};

#[derive(Serialize, Clone, Debug, PartialEq, Eq)]
pub struct Book {
    /// Order of delivery within this connection and ET day, including
    /// same-millisecond updates which cannot be sorted by timestamp.
    pub quote_order: u64,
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
    pub stream_start_ns: i64,
    pub trade_order: u64,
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
}

#[derive(Default)]
pub struct Recorder {
    books: HashMap<Key, Observation>,
    recent: BTreeMap<u64, Key>,
    arrival: u64,
    stream_start_ns: Option<i64>,
    day: Option<NaiveDate>,
    pub prints: Vec<Print>,
    pub rejected: u64,
}

fn price(value: &serde_json::value::RawValue) -> Option<String> {
    let p = D::from_str_exact(value.get().trim_matches('"')).ok()?;
    (p >= D::ZERO && p <= D::from(100_000_000u32)).then(|| exact(p))
}

impl Recorder {
    pub fn reset_quotes(&mut self) {
        self.books.clear();
        self.recent.clear();
        self.arrival = 0;
        self.stream_start_ns = None;
    }
    fn align(&mut self, rules: &FlowRules<'_>) {
        if self.day != Some(rules.day) {
            self.reset_quotes();
            self.day = Some(rules.day);
        }
    }
    fn advance(&mut self, rules: &FlowRules<'_>, received_ns: i64) {
        self.align(rules);
        self.stream_start_ns.get_or_insert(received_ns);
        self.arrival = self.arrival.saturating_add(1);
    }
    pub(super) fn quote(
        &mut self,
        key: &Key,
        q: &Quote<'_>,
        rules: &FlowRules<'_>,
        received_ns: i64,
    ) {
        self.advance(rules, received_ns);
        let ms = q.ms_of_day;
        if date(q.date) != self.day
            || ms >= 86_400_000
            || ms > rules.now_ms.saturating_add(3000)
            || self.books.get(key).is_some_and(|prev| prev.at > ms)
        {
            return;
        }
        // A missing side invalidates the previous update. Zero, locked and
        // crossed quotes are retained verbatim, not used to infer direction.
        let book = price(q.bid).zip(price(q.ask)).map(|(bid, ask)| Book {
            quote_order: self.arrival,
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
        // A busy minute can exceed the entire cache. Admit the new NBBO
        // immediately, evicting only the least recently updated contract.
        // Arrival order breaks ties when many quotes share a millisecond.
        let next = Observation {
            at: ms,
            arrival: self.arrival,
            quote: book,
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
        self.advance(rules, received_ns);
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
            .filter(|o| o.at <= t.ms_of_day)
            .and_then(|o| o.quote.clone());
        self.prints.push(Print {
            stream_start_ns: self.stream_start_ns.unwrap_or(received_ns),
            trade_order: self.arrival,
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
