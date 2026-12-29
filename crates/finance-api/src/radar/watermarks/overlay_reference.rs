//! Licensed reference identity and closed-bar visibility. Never fall back to a Greek.
use super::*;
use finance_ib::market::{listing_underlying, resident_index};
use sha2::{Digest, Sha256};

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub(super) struct SeriesQuery {
    /// The native listing root, retained for v1 clients.
    pub symbol: String,
    pub session_date: NaiveDate,
    pub minute: Option<u16>,
    pub bar_close_ns: Option<i64>,
    pub expiry: Option<NaiveDate>,
    #[param(minimum = 1, maximum = 200)]
    pub max_contracts: Option<u16>,
    pub listing_root: Option<String>,
    pub underlying_id: Option<String>,
    pub asset_class: Option<String>,
}

pub(super) struct Identity {
    pub underlying: String,
    pub asset: String,
}
impl Identity {
    pub fn from_request(q: &SeriesQuery) -> Result<Option<Self>, ApiError> {
        match (&q.listing_root, &q.underlying_id, &q.asset_class) {
            (None, None, None) => Ok(None),
            (Some(root), Some(symbol), Some(asset))
                if *root == q.symbol
                    && valid_root(root)
                    && valid_root(symbol)
                    && listing_underlying(root) == symbol
                    && (if resident_index(symbol) {
                        asset == "index"
                    } else if root.bytes().any(|b| b.is_ascii_digit()) {
                        asset == "unknown"
                    } else {
                        matches!(asset.as_str(), "stock" | "etf" | "equity")
                    }) =>
            {
                Ok(Some(Self {
                    underlying: symbol.clone(),
                    asset: asset.clone(),
                }))
            }
            _ => Err(invalid()),
        }
    }
}

pub(super) async fn handler(
    ext_ctx: Option<Extension<Option<RadarReaderContext>>>,
    ext_sources: Option<ReadSources>,
    query: Result<Query<SeriesQuery>, QueryRejection>,
) -> Result<Json<OptionOverlayResponse>, ApiError> {
    let q = parse(query)?;
    let identity = Identity::from_request(&q)?;
    let legacy = OptionOverlayQuery {
        symbol: q.symbol,
        session_date: q.session_date,
        minute: q.minute,
        expiry: q.expiry,
        bar_close_ns: q.bar_close_ns,
        max_contracts: q.max_contracts,
    };
    if identity.is_none() {
        return radar_option_overlay(ext_ctx, ext_sources, Ok(Query(legacy))).await;
    }
    compute_overlay(ext_ctx, ext_sources, legacy, identity).await
}

pub(super) struct Reference {
    pub bar: UnderlyingOverlayBar,
    pub available: i64,
    pub asset: String,
}

pub(super) struct Lookup<'a> {
    pub root: &'a Path,
    pub policy: &'a ProductPolicy,
    pub day: NaiveDate,
    pub identity: &'a Identity,
    pub minute: u16,
    pub close: i64,
    pub cutoff: i64,
}

impl Lookup<'_> {
    pub fn read(&self) -> Result<Option<Reference>> {
        if self.close > self.cutoff {
            return Ok(None);
        }
        match self.identity.asset.as_str() {
            "index" => self.index(),
            "stock" | "etf" | "equity" => self.mini(),
            _ => Ok(None),
        }
    }

    fn index(&self) -> Result<Option<Reference>> {
        let db = options::open_ledger(self.root, "minutes-v1.sqlite")?;
        let symbol = &self.identity.underlying;
        let row = db
            .query_row(
                "SELECT j.updated_ns,j.con_id FROM jobs j JOIN handoff h ON h.id=1 AND h.version=1
           WHERE j.day=?1 AND j.symbol=?2 AND j.asset='index' AND j.source='ibkr'
             AND j.con_id>0 AND j.updated_ns BETWEEN ?3 AND ?4 AND h.ib_license=?5
             AND j.state IN ('complete','sparse')",
                params![
                    self.day.to_string(),
                    symbol,
                    self.close,
                    self.cutoff,
                    self.policy.license.as_str()
                ],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()?;
        let Some((available, con_id)) = row else {
            return Ok(None);
        };
        // A matching string alone does not establish an IB identity.
        let catalog = options::open_ledger(self.root, "contracts.sqlite")?;
        let mut stmt=catalog.prepare("WITH ranked AS (
            SELECT version,body,until_ns,row_number() OVER(PARTITION BY identity ORDER BY effective DESC,revision DESC) AS n
            FROM contract_specs WHERE source='ibkr' AND asset='index' AND source_id=?1 AND effective<=?2 AND available<=?2)
            SELECT version,body FROM ranked WHERE n=1 AND until_ns>?2")?;
        let source_id = con_id.to_string();
        let mut rows = stmt.query(params![&source_id, self.close])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let bytes = row.get_ref(1)?.as_blob().context("invalid index terms")?;
        ensure!(
            bytes.len() <= 65536
                && format!("{:x}", Sha256::digest(bytes)) == row.get::<_, String>(0)?
        );
        let spec: serde_json::Value = serde_json::from_slice(bytes)?;
        ensure!(
            spec["name"] == symbol.as_str()
                && spec["source_id"] == source_id
                && spec["asset"] == "index"
                && spec["source"] == "ibkr"
                && rows.next()?.is_none()
        );
        Ok(
            load_underlying_overlay_bar(&db, symbol, self.day, self.minute, self.cutoff)?.map(
                |bar| Reference {
                    bar,
                    available,
                    asset: "index".into(),
                },
            ),
        )
    }

    fn mini(&self) -> Result<Option<Reference>> {
        if self.day < NaiveDate::from_ymd_opt(2023, 3, 1).unwrap() {
            return Ok(None);
        }
        let db = options::open_ledger(self.root, "databento-v1.sqlite")?;
        let symbol = &self.identity.underlying;
        let feed = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&[
                "xnys-history-v1",
                "databento",
                "equs.mini",
                "bars.1m",
                self.policy.license.as_str(),
                "v1",
                "raw_unadjusted"
            ])?)
        );
        let mut stmt=db.prepare("WITH visible AS (
            SELECT *,row_number() OVER(PARTITION BY since ORDER BY available DESC) AS n
            FROM definitions WHERE symbol=?1 AND since<=?2 AND available<=?3)
            SELECT b.values_json,b.available,r.asset FROM bars b JOIN received r USING(feed,day,symbol)
            JOIN visible d ON d.n=1 AND d.until_day>=b.day AND d.asset=r.asset AND d.venue=r.venue AND d.version=r.definition
            WHERE b.symbol=?1 AND b.day=?2 AND b.available BETWEEN ?4 AND ?3 AND r.bound_ns<=?3
            AND r.instrument>0 AND b.feed=?5 AND b.slot=?6 AND length(b.values_json)<2048")?;
        let mut rows = stmt.query(params![
            symbol,
            self.day.to_string(),
            self.cutoff,
            self.close,
            feed,
            self.minute - OPEN
        ])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let data: serde_json::Value =
            serde_json::from_slice(row.get_ref(0)?.as_blob().context("invalid MINI bar")?)?;
        let available: i64 = row.get(1)?;
        let asset: String = row.get(2)?;
        ensure!(
            matches!(asset.as_str(), "stock" | "etf")
                && (self.identity.asset == "equity" || asset == self.identity.asset)
                && rows.next()?.is_none()
        );
        let value = |k: &str| -> Result<Decimal> {
            Ok(Decimal::from_str_exact(
                data[k].as_str().context("invalid MINI field")?,
            )?)
        };
        let (open, high, low, close, volume) = (
            value("open")?,
            value("high")?,
            value("low")?,
            value("close")?,
            value("volume")?,
        );
        ensure!(
            low > Decimal::ZERO
                && low <= open.min(close)
                && high >= open.max(close)
                && volume >= Decimal::ZERO
                && volume.fract().is_zero()
        );
        Ok(Some(Reference {
            available,
            asset,
            bar: UnderlyingOverlayBar {
                minute: self.minute,
                open: RadarDecimalText::from_decimal(open),
                high: RadarDecimalText::from_decimal(high),
                low: RadarDecimalText::from_decimal(low),
                close: RadarDecimalText::from_decimal(close),
                volume: Some(RadarDecimalText::from_decimal(volume)),
                gap_class: "complete".into(),
            },
        }))
    }
}

#[cfg(test)]
mod tests;
