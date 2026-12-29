use std::{
    collections::{HashSet, VecDeque},
    fs::File,
    io::{self, BufReader, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use finance_ib::depth::permission::{PRODUCT as TOTALVIEW_PRODUCT, SOURCE as TOTALVIEW_SOURCE};
use finance_market_protocol::{Capability, Event, Instrument, InstrumentId, Token, U64Text};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use utoipa::ToSchema;

use crate::market_wal::{WAL_SUBDIRECTORIES, WalDirectory, WalManifest, WalReader, WalWriter};
use crate::projection_read::ProjectionDirectory;

const DISPLAY_TTL: Duration = Duration::from_secs(5);
const DISPLAY_EVENTS: usize = 256;
const DISPLAY_BYTES: usize = 16 * 1024 * 1024;
const LIVE_QUALITY_TTL: Duration = Duration::from_secs(5);
const LIVE_QUALITY_REPORTS: usize = 256;

pub fn wal_root(data_root: &Path) -> PathBuf {
    let [state, wal] = WAL_SUBDIRECTORIES;
    data_root.join(state).join(wal)
}

fn recorded_directory(
    data_root: &Path,
    source: &Token,
    product: &Token,
) -> Result<Option<WalDirectory>> {
    let [state, wal] = WAL_SUBDIRECTORIES;
    WalDirectory::open_existing(data_root, &[state, wal, source.as_str(), product.as_str()])
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ProductPolicy {
    pub source: Token,
    pub product: Token,
    pub license: Token,
    pub display_live: bool,
    pub record_local: bool,
    pub derive_non_display: bool,
    pub backup_personal_drive: bool,
}

impl ProductPolicy {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.source.as_str() != TOTALVIEW_SOURCE
                || self.product.as_str() != TOTALVIEW_PRODUCT
                || !(self.record_local || self.derive_non_display || self.backup_personal_drive),
            "IBKR Nasdaq TotalView policy permits live display only"
        );
        ensure!(
            !self.backup_personal_drive || self.record_local,
            "WAL backup requires permission to record locally"
        );
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum PublishResult {
    /// A local delivery position which must be covered by a successful flush or seal.
    Staged(u64),
    DisplayOnly,
    Denied,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct SourceObservation {
    pub channel: Token,
    pub instrument_id: InstrumentId,
    pub epoch: U64Text,
    pub seq: U64Text,
    #[schema(required = true, inline)]
    pub exchange_ts: Option<U64Text>,
    pub receive_ts: U64Text,
}

impl From<&Event> for SourceObservation {
    fn from(event: &Event) -> Self {
        Self {
            channel: event.channel.clone(),
            instrument_id: event.instrument_id.clone(),
            epoch: event.epoch,
            seq: event.seq,
            exchange_ts: event.exchange_ts,
            receive_ts: event.receive_ts,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, ToSchema)]
pub struct Watermarks {
    #[schema(required = true)]
    pub source_latest: Option<SourceObservation>,
    pub local_durable: U64Text,
    pub projected: U64Text,
    #[schema(required = true, inline)]
    pub remote_verified: Option<U64Text>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum GapCause {
    LicenseSkip,
    Rotation,
    SourceRateLimit,
    Disconnected,
    SourceGap,
    StorageUnavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryOutcome {
    TickBackfilled,
    BarBackfilled,
    BookRestoredFromSnapshot,
    HistoryUnrecoverable,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct QualityReport {
    pub channel: Token,
    pub instrument_id: InstrumentId,
    pub from_ts: U64Text,
    pub to_ts: U64Text,
    pub cause: GapCause,
    /// None denotes a gap with recovery still pending.
    #[schema(required = true)]
    pub outcome: Option<RecoveryOutcome>,
    /// Number of recovered items, or number known missing for an unrecoverable interval.
    #[schema(required = true, inline)]
    pub count: Option<U64Text>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupManifest {
    pub access: ProductPolicy,
    pub wal: WalManifest,
}

struct DisplayEvent {
    expires: Instant,
    bytes: usize,
    event: Event,
}

// Match the exact JSON quota without allocating a second copy of the event.
#[derive(Default)]
struct DisplayBytes(usize);

impl Write for DisplayBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct LiveQualityReport {
    expires: Instant,
    report: QualityReport,
}

/// Ingress for a configured source/product. Use one instance per product.
pub struct MarketIngress {
    data_root: PathBuf,
    policy: ProductPolicy,
    writer: Option<WalWriter>,
    source_latest: Option<SourceObservation>,
    display: VecDeque<DisplayEvent>,
    display_bytes: usize,
    live_quality: VecDeque<LiveQualityReport>,
}

impl MarketIngress {
    pub fn open(data_root: &Path, policy: ProductPolicy) -> Result<Self> {
        policy.validate()?;
        let writer = if policy.record_local {
            Some(WalWriter::open_product(
                data_root,
                &policy.source,
                &policy.product,
                &policy.license,
                |dir, allow_new| bind_policy(dir, &policy, allow_new),
            )?)
        } else {
            None
        };
        Ok(Self {
            data_root: data_root.to_owned(),
            policy,
            writer,
            source_latest: None,
            display: VecDeque::new(),
            display_bytes: 0,
            live_quality: VecDeque::new(),
        })
    }

    pub fn publish(
        &mut self,
        event: Event,
        instrument: &Instrument,
        capability: &Capability,
    ) -> Result<PublishResult> {
        self.publish_with_display(event, instrument, capability, |_| {})
    }

    /// Borrow the admitted event for an authorized live observer, without
    /// cloning the payload or exposing record-only products.
    pub(crate) fn publish_with_display(
        &mut self,
        event: Event,
        instrument: &Instrument,
        capability: &Capability,
        display: impl FnOnce(&Event),
    ) -> Result<PublishResult> {
        ensure!(
            event.source == self.policy.source
                && event.product == self.policy.product
                && event.license == self.policy.license,
            "event does not match the source, product and license of the ingress"
        );
        event.validate_against(instrument, capability)?;
        self.source_latest = Some(SourceObservation::from(&event));

        let (result, bytes) = if let Some(writer) = &mut self.writer {
            let (position, bytes) = writer.append_with_size(&event)?;
            (PublishResult::Staged(position), bytes)
        } else if self.policy.display_live {
            let mut bytes = DisplayBytes::default();
            serde_json::to_writer(&mut bytes, &event)?;
            (PublishResult::DisplayOnly, bytes.0)
        } else {
            return Ok(PublishResult::Denied);
        };
        if self.policy.display_live {
            self.retain_display(event, bytes, display);
        }
        Ok(result)
    }

    pub fn flush(&mut self) -> Result<Option<u64>> {
        self.writer.as_mut().map(WalWriter::flush).transpose()
    }

    pub fn seal(&mut self) -> Result<WalManifest> {
        let writer = self
            .writer
            .as_mut()
            .context("local WAL recording is disabled")?;
        let bound = read_policy(
            writer.directory(),
            &self.policy.source,
            &self.policy.product,
        )?;
        ensure!(
            bound.as_ref() == Some(&self.policy),
            "WAL policy binding changed; use a separate data root"
        );
        writer.verify_sealed()?;
        writer.seal()
    }

    pub fn seal_for_backup(&mut self) -> Result<BackupManifest> {
        ensure_backup(&self.policy)?;
        Ok(BackupManifest {
            access: self.policy.clone(),
            wal: self.seal()?,
        })
    }

    pub fn writer_generation(&self) -> Option<u64> {
        self.writer.as_ref().map(WalWriter::generation)
    }

    pub fn watermarks(&self) -> Result<Watermarks> {
        let mut marks = if let Some(writer) = &self.writer {
            directory_watermarks(
                projection_watermark(&self.data_root, &self.policy.source, &self.policy.product)?,
                writer.directory(),
                &self.policy.source,
                &self.policy.product,
            )?
        } else {
            empty_watermarks()
        };
        if self.source_latest.is_some() {
            marks.source_latest.clone_from(&self.source_latest);
        }
        Ok(marks)
    }

    /// Report a recovery observation. Repeating an identical report is idempotent.
    pub fn report_quality(&mut self, report: QualityReport) -> Result<()> {
        self.report_quality_batch(vec![report])
    }

    /// Validate a product batch first, then publish at most one ordered snapshot.
    pub fn report_quality_batch(&mut self, batch: Vec<QualityReport>) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        ensure!(
            batch.iter().all(|r| r.from_ts <= r.to_ts),
            "reversed quality interval"
        );
        if let Some(writer) = &self.writer {
            let dir = writer.directory();
            let reports: Vec<QualityReport> =
                decode_json_metadata(dir.open_optional("quality.json")?)?.unwrap_or_default();
            let mut seen: HashSet<_> = reports.iter().collect();
            let mut ordered: Vec<_> = reports.iter().collect();
            ordered.extend(batch.iter().filter(|&report| seen.insert(report)));
            if ordered.len() != reports.len() {
                dir.publish_json("quality.json", &ordered)?;
            }
        } else {
            let now = Instant::now();
            self.expire_live_quality(now);
            for report in batch {
                if self.live_quality.iter().any(|item| item.report == report) {
                    continue;
                }
                if self.live_quality.len() == LIVE_QUALITY_REPORTS {
                    self.live_quality.pop_front();
                }
                self.live_quality.push_back(LiveQualityReport {
                    expires: now + LIVE_QUALITY_TTL,
                    report,
                });
            }
        }
        Ok(())
    }

    pub fn quality(&self) -> Result<Vec<QualityReport>> {
        if let Some(writer) = &self.writer {
            directory_quality(
                writer.directory(),
                &self.policy.source,
                &self.policy.product,
            )
        } else {
            let now = Instant::now();
            Ok(self
                .live_quality
                .iter()
                .filter(|item| item.expires > now)
                .map(|item| item.report.clone())
                .collect())
        }
    }

    pub fn display_events(&mut self) -> impl Iterator<Item = &Event> {
        self.expire_display();
        self.display.iter().map(|item| &item.event)
    }

    /// Release expired display events and transient quality reports during idle periods.
    pub fn expire_display(&mut self) {
        let now = Instant::now();
        while self.display.front().is_some_and(|item| item.expires <= now) {
            self.remove_display_front();
        }
        self.expire_live_quality(now);
    }

    fn expire_live_quality(&mut self, now: Instant) {
        while self
            .live_quality
            .front()
            .is_some_and(|item| item.expires <= now)
        {
            self.live_quality.pop_front();
        }
    }

    fn retain_display(&mut self, event: Event, bytes: usize, display: impl FnOnce(&Event)) {
        self.expire_display();
        if bytes <= DISPLAY_BYTES {
            while self.display.len() >= DISPLAY_EVENTS || self.display_bytes + bytes > DISPLAY_BYTES
            {
                self.remove_display_front();
            }
            self.display.push_back(DisplayEvent {
                expires: Instant::now() + DISPLAY_TTL,
                bytes,
                event,
            });
            self.display_bytes += bytes;
            let retained = self.display.back().expect("just retained display event");
            display(&retained.event);
        } else {
            // The retention limit does not restrict immediate delivery.
            display(&event);
        }
    }

    fn remove_display_front(&mut self) {
        if let Some(item) = self.display.pop_front() {
            self.display_bytes -= item.bytes;
        }
    }
}

fn empty_watermarks() -> Watermarks {
    Watermarks {
        source_latest: None,
        local_durable: 0.into(),
        projected: 0.into(),
        remote_verified: None,
    }
}

fn projection_watermark(data_root: &Path, source: &Token, product: &Token) -> Result<Option<File>> {
    let Some(projection) = ProjectionDirectory::open(data_root, source, product)? else {
        return Ok(None);
    };
    projection.watermark()
}

pub fn read_watermarks(data_root: &Path, source: &Token, product: &Token) -> Result<Watermarks> {
    let watermark = projection_watermark(data_root, source, product)?;
    let Some(dir) = recorded_directory(data_root, source, product)? else {
        return Ok(empty_watermarks());
    };
    directory_watermarks(watermark, &dir, source, product)
}

fn directory_watermarks(
    watermark: Option<File>,
    dir: &WalDirectory,
    source: &Token,
    product: &Token,
) -> Result<Watermarks> {
    let Some(policy) = read_policy(dir, source, product)? else {
        return Ok(empty_watermarks());
    };
    #[derive(Deserialize)]
    struct ProjectionWatermark {
        projected_through: U64Text,
    }

    // Read the projection position first to avoid comparing a new projector cursor to
    // an older WAL checkpoint during concurrent commits.
    let projected = decode_json_metadata::<ProjectionWatermark>(watermark)?
        .map_or(0, |mark| mark.projected_through.get());
    let reader = WalReader::from_directory(dir, source, product)?;
    let durable = reader.durable_position();
    ensure!(
        projected <= durable,
        "projection watermark is ahead of the WAL"
    );
    let source_latest = if durable == 0 {
        None
    } else {
        let records = reader.read_after(durable - 1, 1)?;
        let record = records
            .first()
            .context("missing last committed WAL record")?;
        ensure!(
            record.event.license == policy.license,
            "WAL event license differs from recording policy"
        );
        Some(SourceObservation::from(&record.event))
    };
    Ok(Watermarks {
        source_latest,
        local_durable: durable.into(),
        projected: projected.into(),
        remote_verified: None,
    })
}

pub fn read_quality(
    data_root: &Path,
    source: &Token,
    product: &Token,
) -> Result<Vec<QualityReport>> {
    let Some(dir) = recorded_directory(data_root, source, product)? else {
        return Ok(Vec::new());
    };
    directory_quality(&dir, source, product)
}

fn directory_quality(
    dir: &WalDirectory,
    source: &Token,
    product: &Token,
) -> Result<Vec<QualityReport>> {
    if read_policy(dir, source, product)?.is_none() {
        return Ok(Vec::new());
    }
    Ok(read_json(dir, "quality.json")?.unwrap_or_default())
}

pub fn recording_policy(
    data_root: &Path,
    source: &Token,
    product: &Token,
) -> Result<Option<ProductPolicy>> {
    let Some(dir) = recorded_directory(data_root, source, product)? else {
        return Ok(None);
    };
    read_policy(&dir, source, product)
}

fn read_policy(
    dir: &WalDirectory,
    source: &Token,
    product: &Token,
) -> Result<Option<ProductPolicy>> {
    decode_policy(dir.open_optional_snapshot("access.json")?, source, product)
}

fn decode_policy(
    file: Option<File>,
    source: &Token,
    product: &Token,
) -> Result<Option<ProductPolicy>> {
    let policy: Option<ProductPolicy> = decode_json_metadata(file)?;
    if let Some(policy) = &policy {
        policy.validate()?;
        ensure!(
            policy.record_local && policy.source == *source && policy.product == *product,
            "invalid WAL policy binding"
        );
    }
    Ok(policy)
}

pub fn backup_manifest(
    data_root: &Path,
    source: &Token,
    product: &Token,
) -> Result<BackupManifest> {
    let dir = recorded_directory(data_root, source, product)?.context("WAL policy is missing")?;
    let access = read_policy(&dir, source, product)?.context("WAL policy is missing")?;
    ensure_backup(&access)?;
    let reader = WalReader::from_directory(&dir, source, product)?;
    reader.verify_sealed(&access.license)?;
    Ok(BackupManifest {
        access,
        wal: reader.manifest(),
    })
}

/// In an isolated data root, activate the files enumerated by a backup manifest.
pub fn restore_backup(data_root: &Path, manifest: &BackupManifest) -> Result<()> {
    let access = &manifest.access;
    access.validate()?;
    ensure_backup(access)?;
    ensure!(
        access.source == manifest.wal.source && access.product == manifest.wal.product,
        "backup policy does not match its WAL manifest"
    );
    WalWriter::restore_sealed(data_root, &manifest.wal, &access.license, |dir| {
        if let Some(file) = dir.open_optional("access.json")? {
            let existing: ProductPolicy = serde_json::from_reader(BufReader::new(file))?;
            ensure!(
                existing == *access,
                "WAL policy binding changed; use a separate data root"
            );
            return Ok(());
        }
        dir.publish_json("access.json", access)
    })
}

fn ensure_backup(policy: &ProductPolicy) -> Result<()> {
    ensure!(
        policy.backup_personal_drive,
        "the product policy does not authorize personal Drive backup"
    );
    Ok(())
}

fn bind_policy(dir: &WalDirectory, policy: &ProductPolicy, allow_new: bool) -> Result<()> {
    // Validate the quality file before opening a writable generation, too.
    dir.open_optional("quality.json")?;
    if let Some(existing) = decode_policy(
        dir.open_optional("access.json")?,
        &policy.source,
        &policy.product,
    )? {
        ensure!(
            existing == *policy,
            "WAL policy binding changed; use a separate data root"
        );
        return Ok(());
    }
    ensure!(allow_new, "committed WAL has lost its policy binding");
    dir.publish_json("access.json", policy)
}

fn read_json<T: DeserializeOwned>(dir: &WalDirectory, name: &str) -> Result<Option<T>> {
    decode_json_metadata(dir.open_optional_snapshot(name)?)
}

fn decode_json_metadata<T: DeserializeOwned>(file: Option<File>) -> Result<Option<T>> {
    file.map(|file| serde_json::from_reader(BufReader::new(file)).map_err(Into::into))
        .transpose()
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    // F1's checked-in examples are deterministic, hand-authored synthetic data.
    fn fixture() -> (Instrument, Capability, Event, ProductPolicy) {
        let examples: serde_json::Value =
            serde_json::from_str(include_str!("../../../protocol/v1/examples.json")).unwrap();
        let event: Event = serde_json::from_value(examples["events"][0].clone()).unwrap();
        let instrument = examples["instruments"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["instrument_id"] == event.instrument_id.as_str())
            .unwrap();
        let capability = examples["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| {
                row["source"] == event.source.as_str() && row["product"] == event.product.as_str()
            })
            .unwrap();
        let policy = ProductPolicy {
            source: event.source.clone(),
            product: event.product.clone(),
            license: event.license.clone(),
            display_live: true,
            record_local: false,
            derive_non_display: false,
            backup_personal_drive: false,
        };
        (
            serde_json::from_value(instrument.clone()).unwrap(),
            serde_json::from_value(capability.clone()).unwrap(),
            event,
            policy,
        )
    }

    #[test]
    fn totalview_product_cannot_record_derive_or_back_up() {
        let temp = tempfile::tempdir().unwrap();
        let (mut instrument, mut capability, mut event, mut policy) = fixture();
        policy.source = TOTALVIEW_SOURCE.parse().unwrap();
        policy.product = TOTALVIEW_PRODUCT.parse().unwrap();
        capability.source = policy.source.clone();
        capability.product = policy.product.clone();
        event.source = policy.source.clone();
        event.product = policy.product.clone();
        // Reuse the existing synthetic payload to exercise the generic F1 admission path.
        instrument.supplier_symbols[0].source = policy.source.clone();
        instrument.supplier_symbols[0].product = policy.product.clone();

        for (record, derive, backup) in [
            (true, false, false),
            (false, true, false),
            (true, false, true),
        ] {
            let forbidden = ProductPolicy {
                record_local: record,
                derive_non_display: derive,
                backup_personal_drive: backup,
                ..policy.clone()
            };
            assert!(MarketIngress::open(temp.path(), forbidden).is_err());
        }
        let mut ingress = MarketIngress::open(temp.path(), policy.clone()).unwrap();
        assert_eq!(
            ingress.publish(event, &instrument, &capability).unwrap(),
            PublishResult::DisplayOnly
        );
        assert_eq!(ingress.display_events().count(), 1);
        assert!(ingress.flush().unwrap().is_none());
        assert!(ingress.seal_for_backup().is_err());
        assert!(
            recording_policy(temp.path(), &policy.source, &policy.product)
                .unwrap()
                .is_none()
        );
        assert!(
            WalReader::products(&wal_root(temp.path()))
                .unwrap()
                .is_empty()
        );
        assert_eq!(temp.path().read_dir().unwrap().count(), 0);
    }

    #[test]
    fn display_uses_the_exact_json_budget_and_observes_only_admitted_events() {
        let (instrument, capability, event, mut policy) = fixture();
        let bytes = serde_json::to_vec(&event).unwrap().len();
        for (record, display) in [(true, true), (false, true), (true, false), (false, false)] {
            let root = tempfile::tempdir().unwrap();
            policy.record_local = record;
            policy.display_live = display;
            let mut ingress = MarketIngress::open(root.path(), policy.clone()).unwrap();
            let mut observed = 0;
            for _ in 0..=DISPLAY_EVENTS {
                ingress
                    .publish_with_display(event.clone(), &instrument, &capability, |accepted| {
                        assert_eq!(accepted, &event);
                        observed += 1;
                    })
                    .unwrap();
            }
            let mut rejected = event.clone();
            rejected.license = "other".parse().unwrap();
            let result = ingress.publish_with_display(rejected, &instrument, &capability, |_| {
                panic!("rejected event reached display")
            });
            assert!(result.is_err());
            assert_eq!(observed, if display { DISPLAY_EVENTS + 1 } else { 0 });
            assert_eq!(
                ingress.display_bytes,
                if display { bytes * DISPLAY_EVENTS } else { 0 }
            );
            assert_eq!(
                ingress.flush().unwrap(),
                record.then_some(DISPLAY_EVENTS as u64 + 1)
            );
        }
    }

    #[test]
    fn display_only_is_bounded_and_does_not_create_any_files() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("absent");
        let (instrument, capability, event, policy) = fixture();
        let mut ingress = MarketIngress::open(&root, policy.clone()).unwrap();
        for _ in 0..=DISPLAY_EVENTS {
            assert_eq!(
                ingress
                    .publish(event.clone(), &instrument, &capability)
                    .unwrap(),
                PublishResult::DisplayOnly
            );
        }
        assert_eq!(ingress.display_events().count(), DISPLAY_EVENTS);
        for item in &mut ingress.display {
            item.expires = Instant::now();
        }
        assert!(ingress.display_events().next().is_none());
        assert_eq!(ingress.display_bytes, 0);
        assert_eq!(ingress.flush().unwrap(), None);
        assert!(ingress.seal().is_err());

        let live = ingress.watermarks().unwrap();
        assert_eq!(live.source_latest, Some(SourceObservation::from(&event)));
        assert_eq!(live.local_durable.get(), 0);
        assert_eq!(live.projected.get(), 0);
        assert!(live.remote_verified.is_none());
        ingress
            .report_quality(QualityReport {
                channel: event.channel,
                instrument_id: event.instrument_id,
                from_ts: 0.into(),
                to_ts: 1.into(),
                cause: GapCause::LicenseSkip,
                outcome: None,
                count: None,
            })
            .unwrap();
        assert_eq!(ingress.quality().unwrap().len(), 1);
        assert!(
            read_watermarks(&root, &policy.source, &policy.product)
                .unwrap()
                .source_latest
                .is_none()
        );
        assert!(!root.exists());
    }

    #[test]
    fn transient_quality_reports_expire_and_remain_bounded() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("absent");
        let (_, _, event, policy) = fixture();
        let mut ingress = MarketIngress::open(&root, policy).unwrap();
        let mut report = QualityReport {
            channel: event.channel,
            instrument_id: event.instrument_id,
            from_ts: 0.into(),
            to_ts: (LIVE_QUALITY_REPORTS as u64).into(),
            cause: GapCause::LicenseSkip,
            outcome: None,
            count: None,
        };
        let before = Instant::now();
        ingress.report_quality(report.clone()).unwrap();
        let expires = ingress.live_quality[0].expires;
        assert!(expires >= before + LIVE_QUALITY_TTL);
        assert!(expires <= Instant::now() + LIVE_QUALITY_TTL);
        ingress.report_quality(report.clone()).unwrap();
        assert_eq!(ingress.quality().unwrap(), vec![report.clone()]);
        assert_eq!(ingress.live_quality[0].expires, expires);

        ingress.live_quality[0].expires = Instant::now();
        assert!(ingress.quality().unwrap().is_empty());
        ingress.expire_display();
        assert!(ingress.live_quality.is_empty());

        for start in 0..=LIVE_QUALITY_REPORTS as u64 {
            report.from_ts = start.into();
            ingress.report_quality(report.clone()).unwrap();
        }
        let reports = ingress.quality().unwrap();
        assert_eq!(reports.len(), LIVE_QUALITY_REPORTS);
        assert_eq!(reports[0].from_ts.get(), 1);
        assert_eq!(reports.last(), Some(&report));
        assert!(!root.exists());
    }

    #[test]
    fn rejects_mismatched_license_and_missing_existing_policy() {
        let temp = tempfile::tempdir().unwrap();
        let (instrument, capability, mut event, mut policy) = fixture();
        policy.record_local = true;
        let missing_root = temp.path().join("missing");
        assert!(MarketIngress::open(&missing_root, policy.clone()).is_err());
        assert!(!missing_root.exists());
        let mut ingress = MarketIngress::open(temp.path(), policy.clone()).unwrap();
        event.license = "other".parse().unwrap();
        assert!(
            ingress
                .publish(event.clone(), &instrument, &capability)
                .is_err()
        );
        assert_eq!(ingress.flush().unwrap(), Some(0));
        event.license = policy.license.clone();
        assert_eq!(
            ingress.publish(event, &instrument, &capability).unwrap(),
            PublishResult::Staged(1)
        );
        assert_eq!(ingress.flush().unwrap(), Some(1));
        drop(ingress);
        let mut changed = policy.clone();
        changed.backup_personal_drive = true;
        assert!(MarketIngress::open(temp.path(), changed.clone()).is_err());
        assert!(backup_manifest(temp.path(), &policy.source, &policy.product).is_err());
        fs::remove_file(
            wal_root(temp.path())
                .join(policy.source.as_str())
                .join(policy.product.as_str())
                .join("access.json"),
        )
        .unwrap();
        assert!(MarketIngress::open(temp.path(), changed).is_err());
    }

    #[test]
    fn projection_watermark_keeps_an_open_snapshot_across_atomic_replacement() {
        use std::os::unix::fs::MetadataExt;

        let root = tempfile::tempdir().unwrap();
        let (instrument, capability, event, mut policy) = fixture();
        policy.record_local = true;
        let mut ingress = MarketIngress::open(root.path(), policy.clone()).unwrap();
        ingress.publish(event, &instrument, &capability).unwrap();
        assert_eq!(ingress.flush().unwrap(), Some(1));
        let projection = root
            .path()
            .join("finance-state/market-projection")
            .join(policy.source.as_str())
            .join(policy.product.as_str());
        fs::create_dir_all(&projection).unwrap();
        let marker = projection.join("watermark.json");
        let next = projection.join("watermark.next");
        fs::write(&marker, br#"{"projected_through":"0"}"#).unwrap();
        fs::write(&next, br#"{"projected_through":"1"}"#).unwrap();
        WalDirectory::after_next_snapshot_open(move |opened| {
            fs::rename(next, marker).unwrap();
            assert_eq!(opened.metadata().unwrap().nlink(), 0);
        });
        let before = read_watermarks(root.path(), &policy.source, &policy.product).unwrap();
        assert_eq!(before.projected.get(), 0);
        assert_eq!(ingress.watermarks().unwrap().projected.get(), 1);
    }

    #[test]
    fn live_watermarks_reject_a_symlinked_data_root_parent() {
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().join("original");
        let data_root = parent.join("data");
        fs::create_dir_all(&data_root).unwrap();
        let (instrument, capability, event, mut policy) = fixture();
        policy.record_local = true;
        let mut ingress = MarketIngress::open(&data_root, policy.clone()).unwrap();
        ingress.publish(event, &instrument, &capability).unwrap();
        assert_eq!(ingress.flush().unwrap(), Some(1));

        let projection = Path::new("data/finance-state/market-projection")
            .join(policy.source.as_str())
            .join(policy.product.as_str());
        let original_projection = parent.join(&projection);
        fs::create_dir_all(&original_projection).unwrap();
        fs::write(
            original_projection.join("watermark.json"),
            br#"{"projected_through":"1"}"#,
        )
        .unwrap();
        let original = ingress.watermarks().unwrap();
        assert_eq!(original.local_durable.get(), 1);
        assert_eq!(original.projected.get(), 1);

        let alternate = temp.path().join("alternate");
        let alternate_projection = alternate.join(&projection);
        fs::create_dir_all(&alternate_projection).unwrap();
        fs::write(
            alternate_projection.join("watermark.json"),
            br#"{"projected_through":"0"}"#,
        )
        .unwrap();
        let parked = temp.path().join("parked");
        fs::rename(&parent, &parked).unwrap();
        std::os::unix::fs::symlink(&alternate, &parent).unwrap();
        let marks = ingress.watermarks();
        assert!(marks.is_err(), "read through the linked parent: {marks:?}");

        fs::remove_file(&parent).unwrap();
        fs::rename(&parked, &parent).unwrap();
        assert_eq!(ingress.watermarks().unwrap(), original);
    }

    #[test]
    fn quality_batches_append_once_in_first_seen_order_and_reject_partial_updates() {
        use std::os::unix::fs::MetadataExt;

        let temp = tempfile::tempdir().unwrap();
        let (_, _, event, mut policy) = fixture();
        policy.record_local = true;
        let mut ingress = MarketIngress::open(temp.path(), policy.clone()).unwrap();
        let report = |ts: u64| QualityReport {
            channel: event.channel.clone(),
            instrument_id: event.instrument_id.clone(),
            from_ts: ts.into(),
            to_ts: ts.into(),
            cause: GapCause::Disconnected,
            outcome: None,
            count: None,
        };
        ingress.report_quality(report(0)).unwrap();
        let batch: Vec<_> = (0..512).flat_map(|ts| [report(ts), report(ts)]).collect();
        ingress.report_quality_batch(batch.clone()).unwrap();
        let snapshot = ingress
            .writer
            .as_ref()
            .unwrap()
            .directory()
            .open_optional("quality.json")
            .unwrap()
            .unwrap();
        let expected: Vec<_> = (0..512).map(report).collect();
        assert_eq!(ingress.quality().unwrap(), expected);
        ingress.report_quality_batch(batch).unwrap();
        let invalid = QualityReport {
            from_ts: 999.into(),
            ..report(512)
        };
        assert!(
            ingress
                .report_quality_batch(vec![report(512), invalid])
                .is_err()
        );
        assert_eq!(snapshot.metadata().unwrap().nlink(), 1);
        drop(ingress);
        assert_eq!(
            MarketIngress::open(temp.path(), policy)
                .unwrap()
                .quality()
                .unwrap(),
            expected
        );
    }

    #[test]
    fn quality_recovery_keeps_intervals_counts_and_categories_on_restart() {
        let temp = tempfile::tempdir().unwrap();
        let (_instrument, _capability, event, mut policy) = fixture();
        policy.record_local = true;
        let mut ingress = MarketIngress::open(temp.path(), policy.clone()).unwrap();
        let outcomes = [
            None,
            Some(RecoveryOutcome::TickBackfilled),
            Some(RecoveryOutcome::BarBackfilled),
            Some(RecoveryOutcome::BookRestoredFromSnapshot),
            Some(RecoveryOutcome::HistoryUnrecoverable),
        ];
        let reports: Vec<_> = outcomes
            .into_iter()
            .enumerate()
            .map(|(index, outcome)| QualityReport {
                channel: event.channel.clone(),
                instrument_id: event.instrument_id.clone(),
                from_ts: (9_007_199_254_740_993 + index as u64).into(),
                to_ts: (9_007_199_254_741_000 + index as u64).into(),
                cause: GapCause::Disconnected,
                outcome,
                count: outcome.map(|_| (index as u64).into()),
            })
            .collect();
        for report in &reports {
            ingress.report_quality(report.clone()).unwrap();
            ingress.report_quality(report.clone()).unwrap();
        }
        let mut invalid = reports[0].clone();
        invalid.from_ts = u64::MAX.into();
        assert!(ingress.report_quality(invalid).is_err());
        drop(ingress);
        let ingress = MarketIngress::open(temp.path(), policy).unwrap();
        assert_eq!(ingress.quality().unwrap(), reports);
    }
}
