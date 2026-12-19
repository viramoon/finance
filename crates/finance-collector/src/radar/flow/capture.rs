//! Bounded, connection-local NBBO matching for the full Theta options tape.
//! Store exact protocol values. Never infer an NBBO from a later quote.
use super::{
    D, FlowRules, HashMap, Key, MAX_WINDOWS, NaiveDate, Quote, Serialize, Trade, date, exact,
    underlying,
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

#[derive(Default)]
pub struct Recorder {
    books: HashMap<Key, (u32, Option<Book>)>,
    day: Option<NaiveDate>,
    last_prune: Option<u32>,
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
        self.last_prune = None;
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
        if date(q.date) != self.day
            || ms >= 86_400_000
            || ms > rules.now_ms.saturating_add(3000)
            || self.books.get(key).is_some_and(|(at, _)| *at > ms)
        {
            return;
        }
        if self.books.len() >= MAX_WINDOWS && !self.books.contains_key(key) {
            if self
                .last_prune
                .is_none_or(|at| rules.now_ms.saturating_sub(at) >= 250)
            {
                self.books
                    .retain(|_, (at, _)| rules.now_ms.saturating_sub(*at) <= 60_000);
                self.last_prune = Some(rules.now_ms);
            }
            if self.books.len() >= MAX_WINDOWS {
                return;
            }
        }
        // A missing side invalidates the previous update. Zero, locked and
        // crossed quotes are retained verbatim, not used to infer direction.
        let book = price(q.bid).zip(price(q.ask)).map(|(bid, ask)| Book {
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
        self.books.insert(key.clone(), (ms, book));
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
            .and_then(|(at, q)| if *at <= t.ms_of_day { q.clone() } else { None });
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
