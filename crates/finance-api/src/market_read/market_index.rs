//! Indexed discovery and bounded reads of a recorded market partition.

use super::{
    bad_query, check_license, limit, not_found, open_wal, parse_query, projection_path_error,
    read_local, require_recording, storage_error,
};
use crate::{ApiError, AppState, ErrorBody};
use axum::{
    Json, Router,
    extract::{Query, State, rejection::QueryRejection},
    routing::get,
};
use chrono::{DateTime, Utc};
use finance_collector::{
    market_ingress::ProductPolicy,
    market_wal::WalRecord,
    projection_read::{ProjectionArtifact, projection_read_path},
};
use finance_market_protocol::{
    AssetKind, Event, InstrumentId, MarketKind, MarketMessage, Message, Token, U64Text, Venue,
};
use rusqlite::{Connection, OpenFlags, params};
use serde::{Deserialize, Serialize, de::value::StrDeserializer};
use std::{path::Path, time::Duration};
use utoipa::{IntoParams, ToSchema};

const DIRECTORY: &str = "/api/v1/market/projection/market-partitions";
const RECORDS: &str = "/api/v1/market/projection/market-partition-records";
// Keep this order aligned with _DIRECTORY_KINDS in the projector's index writer.
const KINDS: [MarketKind; 9] = [
    MarketKind::BarClosed,
    MarketKind::Trade,
    MarketKind::Snapshot,
    MarketKind::Delta,
    MarketKind::FundingRate,
    MarketKind::OpenInterest,
    MarketKind::PerpetualContext,
    MarketKind::OptionHistoryTrade,
    MarketKind::OptionHistoryQuote,
];

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route(DIRECTORY, get(market_partition_list))
        .route(RECORDS, get(market_partition_records))
}

fn missing_index() -> ApiError {
    not_found(
        "market_projection_not_found",
        "No market partition projection is available",
    )
}

fn index(root: &Path, source: &Token, product: &Token) -> Result<Connection, ApiError> {
    let path = projection_read_path(root, source, product, ProjectionArtifact::Index)
        .map_err(|error| projection_path_error(&error))?
        .ok_or_else(missing_index)?;
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|_| storage_error())?;
    conn.busy_timeout(Duration::from_millis(250))
        .map_err(|_| storage_error())?;
    Ok(conn)
}

fn indexed_cutoff(conn: &Connection) -> Result<U64Text, ApiError> {
    let version: u32 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(|_| storage_error())?;
    if version != 1 {
        return Err(storage_error());
    }
    let available = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='market_index_checkpoint')",
        [], |row| row.get::<_, bool>(0),
    ).map_err(|_| storage_error())?;
    if !available {
        return Err(missing_index());
    }
    let (indexed, projected): (String, String) = conn.query_row(
        "SELECT indexed_through, projected_through FROM market_index_checkpoint JOIN checkpoint USING(singleton)
         WHERE singleton = 1",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).map_err(|_| storage_error())?;
    let indexed: U64Text = indexed.parse().map_err(|_| storage_error())?;
    let projected: U64Text = projected.parse().map_err(|_| storage_error())?;
    if indexed > projected {
        return Err(storage_error());
    }
    Ok(indexed)
}

fn index_number(text: &str) -> Result<U64Text, ApiError> {
    let number: u64 = text.parse().map_err(|_| storage_error())?;
    if text.len() != 20 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(storage_error());
    }
    Ok(number.into())
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(crate) struct PartitionListQuery {
    #[param(inline)]
    source: Token,
    #[param(inline)]
    product: Token,
    #[param(inline)]
    after_instrument_id: Option<InstrumentId>,
    #[param(inline)]
    after_channel: Option<Token>,
    #[param(default = 100, minimum = 1, maximum = 500)]
    limit: Option<usize>,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct MarketPartitionCursor {
    instrument_id: InstrumentId,
    channel: Token,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct MarketPartition {
    instrument_id: InstrumentId,
    channel: Token,
    asset_kind: AssetKind,
    venue: Venue,
    kinds: Vec<MarketKind>,
    first_available_ts: U64Text,
    last_available_ts: U64Text,
    latest_position: U64Text,
    /// Latest recorded snapshot, if any. A subsequent reset can invalidate it.
    #[schema(required = true, inline)]
    latest_snapshot_position: Option<U64Text>,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct MarketPartitionPage {
    as_of: DateTime<Utc>,
    access: ProductPolicy,
    projected_through: U64Text,
    items: Vec<MarketPartition>,
    #[schema(required = true)]
    next_after: Option<MarketPartitionCursor>,
}

fn partition_item(row: &rusqlite::Row<'_>, through: U64Text) -> Result<MarketPartition, ApiError> {
    fn column<T: rusqlite::types::FromSql>(
        row: &rusqlite::Row<'_>,
        index: usize,
    ) -> Result<T, ApiError> {
        row.get(index).map_err(|_| storage_error())
    }
    let instrument_id: InstrumentId = column::<String>(row, 0)?
        .parse()
        .map_err(|_| storage_error())?;
    let channel: Token = column::<String>(row, 1)?
        .parse()
        .map_err(|_| storage_error())?;
    let asset_kind: String = column(row, 2)?;
    let asset_kind =
        AssetKind::deserialize(StrDeserializer::<serde::de::value::Error>::new(&asset_kind))
            .map_err(|_| storage_error())?;
    let venue: Venue = column::<String>(row, 3)?
        .parse()
        .map_err(|_| storage_error())?;
    let mask: u16 = column(row, 4)?;
    let first_available_ts = index_number(&column::<String>(row, 5)?)?;
    let last_available_ts = index_number(&column::<String>(row, 6)?)?;
    let latest_position = index_number(&column::<String>(row, 7)?)?;
    let latest_snapshot_position = column::<Option<String>>(row, 8)?
        .as_deref()
        .map(index_number)
        .transpose()?;
    if venue.as_str() != instrument_id.venue_suffix()
        || mask == 0
        || mask >= 1 << KINDS.len()
        || first_available_ts > last_available_ts
        || latest_position.get() == 0
        || latest_position > through
        || latest_snapshot_position
            .is_some_and(|position| position.get() == 0 || position > latest_position)
    {
        return Err(storage_error());
    }
    let kinds = KINDS
        .iter()
        .enumerate()
        .filter_map(|(bit, &kind)| (mask & (1 << bit) != 0).then_some(kind))
        .collect();
    Ok(MarketPartition {
        instrument_id,
        channel,
        asset_kind,
        venue,
        kinds,
        first_available_ts,
        last_available_ts,
        latest_position,
        latest_snapshot_position,
    })
}

#[utoipa::path(get, path = "/api/v1/market/projection/market-partitions", params(PartitionListQuery), responses(
    (status = 200, body = MarketPartitionPage), (status = 400, body = ErrorBody),
    (status = 404, body = ErrorBody), (status = 500, body = ErrorBody)
))]
pub(crate) async fn market_partition_list(
    State(state): State<AppState>,
    query: Result<Query<PartitionListQuery>, QueryRejection>,
) -> Result<Json<MarketPartitionPage>, ApiError> {
    let query = parse_query(query)?;
    if query.after_instrument_id.is_some() != query.after_channel.is_some() {
        return Err(bad_query("Both parts of the partition cursor are required"));
    }
    let limit = limit(query.limit, 100, 500)?;
    read_local(state, move |root| {
        let access = require_recording(root, &query.source, &query.product)?;
        let conn = index(root, &query.source, &query.product)?;
        let tx = conn.unchecked_transaction().map_err(|_| storage_error())?;
        let projected_through = indexed_cutoff(&tx)?;
        if projected_through.get() > open_wal(root, &access)?.durable_position() {
            return Err(storage_error());
        }
        let mut stmt = tx.prepare(
            "SELECT instrument_id, channel, asset_kind, venue, kinds, first_available_ts, last_available_ts,
                    latest_position, latest_snapshot_position FROM market_partition_directory
             WHERE (instrument_id, channel) > (?1, ?2) ORDER BY instrument_id, channel LIMIT ?3",
        ).map_err(|_| storage_error())?;
        let mut rows = stmt.query(params![
            query.after_instrument_id.as_ref().map_or("", InstrumentId::as_str),
            query.after_channel.as_ref().map_or("", Token::as_str),
            (limit + 1) as i64,
        ]).map_err(|_| storage_error())?;
        let mut items = Vec::new();
        while let Some(row) = rows.next().map_err(|_| storage_error())? {
            items.push(partition_item(row, projected_through)?);
        }
        let next_after = if items.len() > limit {
            items.pop();
            items.last().map(|item| MarketPartitionCursor {
                instrument_id: item.instrument_id.clone(),
                channel: item.channel.clone(),
            })
        } else {
            None
        };
        Ok(MarketPartitionPage { as_of: Utc::now(), access, projected_through, items, next_after })
    }).await
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(crate) struct PartitionRecordsQuery {
    #[param(inline)]
    source: Token,
    #[param(inline)]
    product: Token,
    #[param(inline)]
    instrument_id: InstrumentId,
    #[param(inline)]
    channel: Token,
    /// Exclusive upper WAL cursor for loading older records.
    #[param(inline)]
    before: Option<U64Text>,
    /// Inclusive projection cutoff. Pass the response's `through` for subsequent pages.
    #[param(inline)]
    through: Option<U64Text>,
    /// Inclusive market-event time in UTC nanoseconds.
    #[param(inline)]
    from_ns: Option<U64Text>,
    /// Exclusive market-event time in UTC nanoseconds.
    #[param(inline)]
    until_ns: Option<U64Text>,
    /// Exclusive first-availability cutoff in UTC nanoseconds.
    #[param(inline)]
    until_available_ns: Option<U64Text>,
    #[param(default = 64, minimum = 1, maximum = 128)]
    limit: Option<usize>,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct MarketPartitionRecords {
    as_of: DateTime<Utc>,
    access: ProductPolicy,
    projected_through: U64Text,
    through: U64Text,
    /// Selected F1 records, oldest WAL position first. Corrections retain their F1 envelopes.
    records: Vec<WalRecord>,
    #[schema(required = true, inline)]
    next_before: Option<U64Text>,
}

fn event_time(event: &Event) -> U64Text {
    match &event.message {
        Message::BarClosed(bar) => bar.open_ts,
        Message::Correction(correction) => match &correction.replacement {
            MarketMessage::BarClosed(bar) => bar.open_ts,
            _ => event.exchange_ts.unwrap_or(event.receive_ts),
        },
        _ => event.exchange_ts.unwrap_or(event.receive_ts),
    }
}

fn select_positions(
    conn: &Connection,
    query: &PartitionRecordsQuery,
    upper: u64,
    limit: usize,
) -> Result<Vec<u64>, ApiError> {
    let filter_event_time = query.from_ns.is_some() || query.until_ns.is_some();
    let mut stmt = if filter_event_time {
        conn.prepare(
            "SELECT position FROM market_partition_positions INDEXED BY market_partition_position_time
             WHERE instrument_id = ?1 AND channel = ?2 AND position <= ?3 AND event_time BETWEEN ?5 AND ?6
             AND (?7 IS NULL OR available_ts < ?7) ORDER BY position DESC LIMIT ?4",
        )
    } else if query.until_available_ns.is_some() {
        conn.prepare(
            "SELECT position FROM market_partition_positions INDEXED BY market_partition_position_availability
             WHERE instrument_id = ?1 AND channel = ?2 AND position <= ?3 AND available_ts < ?5
             ORDER BY position DESC LIMIT ?4",
        )
    } else {
        conn.prepare(
            "SELECT position FROM market_partition_positions WHERE instrument_id = ?1 AND channel = ?2
             AND position <= ?3 ORDER BY position DESC LIMIT ?4",
        )
    }.map_err(|_| storage_error())?;
    let upper_text = format!("{upper:020}");
    let id = query.instrument_id.as_str();
    let channel = query.channel.as_str();
    let available = query
        .until_available_ns
        .map(|value| format!("{:020}", value.get()));
    let result = if filter_event_time {
        let first = query.from_ns.map_or(0, U64Text::get);
        let last = query.until_ns.map_or(u64::MAX, |value| value.get() - 1);
        stmt.query(params![
            id,
            channel,
            upper_text,
            limit as i64,
            format!("{first:020}"),
            format!("{last:020}"),
            available,
        ])
    } else if let Some(available) = available {
        stmt.query(params![id, channel, upper_text, limit as i64, available])
    } else {
        stmt.query(params![id, channel, upper_text, limit as i64])
    };
    let mut rows = result.map_err(|_| storage_error())?;
    let mut positions = Vec::new();
    while let Some(row) = rows.next().map_err(|_| storage_error())? {
        let text: String = row.get(0).map_err(|_| storage_error())?;
        positions.push(index_number(&text)?.get());
    }
    Ok(positions)
}

#[utoipa::path(get, path = "/api/v1/market/projection/market-partition-records", params(PartitionRecordsQuery), responses(
    (status = 200, body = MarketPartitionRecords), (status = 400, body = ErrorBody),
    (status = 404, body = ErrorBody), (status = 500, body = ErrorBody)
))]
pub(crate) async fn market_partition_records(
    State(state): State<AppState>,
    query: Result<Query<PartitionRecordsQuery>, QueryRejection>,
) -> Result<Json<MarketPartitionRecords>, ApiError> {
    let query = parse_query(query)?;
    if query
        .until_ns
        .is_some_and(|until| query.from_ns.map_or(0, U64Text::get) >= until.get())
    {
        return Err(bad_query(
            "The market partition time interval must be increasing",
        ));
    }
    let limit = limit(query.limit, 64, 128)?;
    read_local(state, move |root| {
        let access = require_recording(root, &query.source, &query.product)?;
        let conn = index(root, &query.source, &query.product)?;
        let tx = conn.unchecked_transaction().map_err(|_| storage_error())?;
        let projected_through = indexed_cutoff(&tx)?;
        let through = query.through.unwrap_or(projected_through);
        if through > projected_through
            || query
                .before
                .is_some_and(|before| before.get() == 0 || before > through)
        {
            return Err(bad_query(
                "Partition cursors must satisfy 0 < before <= through <= projected_through",
            ));
        }
        let upper = query
            .before
            .map_or(through.get(), |before| before.get() - 1);
        let positions = select_positions(&tx, &query, upper, limit + 1)?;
        drop(tx);
        let reader = open_wal(root, &access)?;
        if projected_through.get() > reader.durable_position() {
            return Err(storage_error());
        }
        let mut records = reader
            .read_latest_positions(&positions[..positions.len().min(limit)])
            .map_err(|_| storage_error())?;
        for record in &records {
            check_license(record, &access)?;
            let time = event_time(&record.event);
            if record.event.instrument_id != query.instrument_id
                || record.event.channel != query.channel
                || query.from_ns.is_some_and(|from| time < from)
                || query.until_ns.is_some_and(|until| time >= until)
                || query
                    .until_available_ns
                    .is_some_and(|until| record.event.first_available_ts >= until)
            {
                return Err(storage_error());
            }
        }
        let next_before = if records.len() < positions.len() {
            Some(records.last().ok_or_else(storage_error)?.position)
        } else {
            None
        };
        records.reverse();
        Ok(MarketPartitionRecords {
            as_of: Utc::now(),
            access,
            projected_through,
            through,
            records,
            next_before,
        })
    })
    .await
}
