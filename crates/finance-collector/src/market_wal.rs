//! Product-scoped durable market log. An atomic checkpoint commits a byte
//! prefix, so a valid frame left by an interrupted batch is still unconfirmed.

use std::{
    collections::VecDeque,
    fs::{self, File},
    io::{self, BufReader, Read, Seek, SeekFrom, Write},
    path::Path,
};

use anyhow::{Context, Result, bail, ensure};
use finance_market_protocol::{Event, Token, U64Text, decode_json};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use utoipa::ToSchema;

mod directory;
mod index;
pub(crate) use directory::WalDirectory;
use index::{SeekIndex, VerifiedOffsets};

pub(crate) const WAL_SUBDIRECTORIES: [&str; 2] = ["finance-state", "market-wal"];
const VERSION: u32 = 1;
const CHECKPOINT: &str = "checkpoint.json";
const MAGIC: &[u8; 8] = b"FINWAL1\n";
const FRAME_HEADER: usize = 4 + 32;
const FRAME_POSITION: usize = 8 + 8;
const MAX_EVENT_BYTES: usize = 4 * 1024 * 1024;
const MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const PAGE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_REPLAY_RECORDS: usize = 4096;

/// A committed event and its WAL-local position and writer generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WalRecord {
    pub position: U64Text,
    pub generation: U64Text,
    pub event: Event,
}

/// One immutable file covered by a WAL backup cutoff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalSegment {
    pub id: String,
    pub path: String,
    pub first: U64Text,
    pub last: U64Text,
    pub bytes: U64Text,
    pub sha256: String,
}

/// Complete sealed prefix of one source/product, ordered by local position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalManifest {
    pub version: u32,
    pub source: Token,
    pub product: Token,
    pub sealed_through: U64Text,
    pub segments: Vec<WalSegment>,
}

impl WalManifest {
    fn empty(source: Token, product: Token) -> Self {
        Self {
            version: VERSION,
            source,
            product,
            sealed_through: 0.into(),
            segments: Vec::new(),
        }
    }

    fn validate(&self, source: &Token, product: &Token) -> Result<()> {
        ensure!(self.version == VERSION, "unsupported WAL manifest version");
        ensure!(
            &self.source == source && &self.product == product,
            "WAL manifest belongs to a different source/product"
        );
        let mut last = 0_u64;
        for segment in &self.segments {
            let first = segment.first.get();
            ensure!(
                last.checked_add(1) == Some(first)
                    && segment.last.get() >= first
                    && valid_segment_size(segment.bytes.get())
                    && segment.id == segment_id(first)
                    && segment.path == segment_path(source, product, first)
                    && segment.sha256.len() == 64
                    && segment
                        .sha256
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
                "invalid sealed WAL segment descriptor"
            );
            last = segment.last.get();
        }
        ensure!(
            last == self.sealed_through.get(),
            "WAL manifest cutoff differs from its sealed segment range"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    generation: U64Text,
    durable_position: U64Text,
    active_bytes: U64Text,
    manifest: WalManifest,
}

impl Checkpoint {
    fn empty(source: Token, product: Token) -> Self {
        Self {
            generation: 0.into(),
            durable_position: 0.into(),
            active_bytes: 0.into(),
            manifest: WalManifest::empty(source, product),
        }
    }

    fn decode_optional(
        file: Option<File>,
        source: &Token,
        product: &Token,
    ) -> Result<Option<Self>> {
        file.map(|file| Self::decode(file, source, product))
            .transpose()
    }

    fn decode(file: File, source: &Token, product: &Token) -> Result<Self> {
        let state: Self =
            serde_json::from_reader(BufReader::new(file)).context("decoding WAL checkpoint")?;
        state.manifest.validate(source, product)?;
        let sealed = state.manifest.sealed_through.get();
        let durable = state.durable_position.get();
        let active = state.active_bytes.get();
        ensure!(
            (durable == 0 || state.generation.get() > 0)
                && ((sealed == durable && active == 0)
                    || (sealed < durable && valid_segment_size(active))),
            "invalid WAL checkpoint range"
        );
        Ok(state)
    }

    fn publish(&self, dir: &WalDirectory) -> Result<()> {
        dir.publish_json(CHECKPOINT, self)
    }

    fn active(&self) -> Option<SegmentRange<'_>> {
        (self.active_bytes.get() > 0).then(|| SegmentRange {
            first: self.manifest.sealed_through.get() + 1,
            last: self.durable_position.get(),
            bytes: self.active_bytes.get(),
            sha256: None,
        })
    }

    fn ranges(&self) -> impl DoubleEndedIterator<Item = SegmentRange<'_>> {
        self.manifest
            .segments
            .iter()
            .map(SegmentRange::from)
            .chain(self.active())
    }

    fn verify_files(
        &self,
        dir: &WalDirectory,
        expected_license: Option<&Token>,
    ) -> Result<(u64, u64, SeekIndex)> {
        let generation = self.verify_sealed(dir, expected_license, true)?;
        let Some(range) = self.active() else {
            return Ok((generation, generation, SeekIndex::default()));
        };
        let file = dir.open_segment(&segment_filename(range.first))?;
        let (last, index) = self.verify_segment(&file, range, generation, expected_license)?;
        Ok((generation, last, index))
    }

    // A backup describes only the sealed prefix. Checking it must not depend
    // on an active writer's tail, or rebuild the writer's optional offsets.
    fn verify_sealed(
        &self,
        dir: &WalDirectory,
        expected_license: Option<&Token>,
        rebuild_index: bool,
    ) -> Result<u64> {
        let mut generation = 0;
        for range in self.manifest.segments.iter().map(SegmentRange::from) {
            let file = dir.open_segment(&segment_filename(range.first))?;
            let (last, mut index) =
                self.verify_segment(&file, range, generation, expected_license)?;
            generation = last;
            if rebuild_index {
                index.publish(dir, &file, range);
            }
        }
        ensure!(
            generation <= self.generation.get(),
            "WAL checkpoint predates a committed writer generation"
        );
        Ok(generation)
    }

    fn verify_segment(
        &self,
        mut file: &File,
        range: SegmentRange<'_>,
        mut generation: u64,
        expected_license: Option<&Token>,
    ) -> Result<(u64, SeekIndex)> {
        if let Some(expected) = range.sha256 {
            ensure!(
                file_digest(file, range.bytes)? == expected,
                "sealed WAL digest mismatch"
            );
            file.rewind()?;
        }
        let mut reader = SegmentReader::new(file, range)?;
        let mut index = SeekIndex::default();
        while let Some((record, _)) = reader.next_record()? {
            ensure!(
                record.generation.get() >= generation,
                "WAL writer generation regressed"
            );
            self.check_product(&record.event)?;
            if let Some(license) = expected_license {
                ensure!(
                    &record.event.license == license,
                    "WAL event license differs from recording policy"
                );
            }
            generation = record.generation.get();
            index.record(
                record.position.get() - range.first + 1,
                range.bytes - reader.remaining,
                generation,
            );
        }
        Ok((generation, index))
    }

    fn check_product(&self, event: &Event) -> Result<()> {
        ensure!(
            event.source == self.manifest.source && event.product == self.manifest.product,
            "WAL event belongs to a different source/product"
        );
        Ok(())
    }
}

fn segment_id(first: u64) -> String {
    format!("{first:020}")
}

fn segment_filename(first: u64) -> String {
    format!("{}.wal", segment_id(first))
}

fn segment_path(source: &Token, product: &Token, first: u64) -> String {
    format!("{source}/{product}/{}", segment_filename(first))
}

fn valid_segment_size(bytes: u64) -> bool {
    (MAGIC.len() as u64 + FRAME_HEADER as u64 + FRAME_POSITION as u64 + 1..=MAX_SEGMENT_BYTES)
        .contains(&bytes)
}

fn file_digest(file: &File, bytes: u64) -> Result<String> {
    ensure!(
        file.metadata()?.len() == bytes,
        "sealed WAL file length mismatch"
    );
    let mut digest = Sha256::new();
    let read = io::copy(&mut file.take(bytes + 1), &mut digest)?;
    ensure!(
        read == bytes,
        "sealed WAL file length changed during verification"
    );
    Ok(format!("{:x}", digest.finalize()))
}

/// Reserve the fixed header first so even a large event is encoded only
/// once. Allocation and validation finish before any rollover or file I/O.
#[derive(Default)]
struct FrameBuffer(Vec<u8>);

impl FrameBuffer {
    #[cfg(test)]
    fn encode(event: &Event, position: u64, generation: u64) -> Result<Vec<u8>> {
        Self::default().encode_into(event, position, generation)
    }

    fn encode_into(mut self, event: &Event, position: u64, generation: u64) -> Result<Vec<u8>> {
        self.0.clear();
        self.0.resize(FRAME_HEADER + FRAME_POSITION, 0);
        serde_json::to_writer(&mut self, event)?;
        let (header, body) = self.0.split_at_mut(FRAME_HEADER);
        header[..4].copy_from_slice(&(body.len() as u32).to_le_bytes());
        body[..8].copy_from_slice(&position.to_le_bytes());
        body[8..16].copy_from_slice(&generation.to_le_bytes());
        let digest = Sha256::new_with_prefix(&header[..4])
            .chain_update(body)
            .finalize();
        header[4..].copy_from_slice(&digest);
        Ok(self.0)
    }
}

impl Write for FrameBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > FRAME_HEADER + FRAME_POSITION + MAX_EVENT_BYTES - self.0.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "market event exceeds the WAL frame size limit",
            ));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The same identity used by the seek cache, captured at the last trusted
/// write. An unrelated edit must never become trusted by a later append.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Stamp {
    device: u64,
    inode: u64,
    length: u64,
    changed: (i64, i64),
}

impl Stamp {
    fn read(file: &File) -> Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata()?;
        ensure!(meta.nlink() == 1, "active WAL link changed");
        Ok(Self {
            device: meta.dev(),
            inode: meta.ino(),
            length: meta.len(),
            changed: (meta.ctime(), meta.ctime_nsec()),
        })
    }

    fn check(self, file: &File) -> Result<()> {
        ensure!(self == Self::read(file)?, "active WAL segment changed");
        Ok(())
    }
}

/// Buffer small frames together so metadata checks apply per write, not
/// per market tick. A failed batch is never drained again, even on drop.
struct ActiveSegment {
    file: File,
    stamp: Stamp,
    pending: Vec<u8>,
}

impl ActiveSegment {
    fn new(file: File, length: u64) -> Result<Self> {
        let stamp = Stamp::read(&file)?;
        ensure!(stamp.length == length, "active WAL length changed");
        Ok(Self {
            file,
            stamp,
            pending: Vec::new(),
        })
    }

    fn write_checked(file: &mut File, stamp: &mut Stamp, bytes: &[u8]) -> Result<()> {
        stamp.check(file)?;
        file.write_all(bytes)?;
        let next = Stamp::read(file)?;
        ensure!(
            next.length == stamp.length + bytes.len() as u64,
            "active WAL length changed"
        );
        *stamp = next;
        Ok(())
    }

    fn stage(&mut self, frame: &[u8]) -> Result<()> {
        const CAPACITY: usize = 64 * 1024;
        if self.pending.len() + frame.len() > CAPACITY {
            self.drain()?;
        }
        if frame.len() >= CAPACITY {
            Self::write_checked(&mut self.file, &mut self.stamp, frame)
        } else {
            if self.pending.capacity() == 0 {
                self.pending.reserve_exact(CAPACITY);
            }
            self.pending.extend_from_slice(frame);
            Ok(())
        }
    }

    fn drain(&mut self) -> Result<()> {
        if !self.pending.is_empty() {
            Self::write_checked(&mut self.file, &mut self.stamp, &self.pending)?;
            self.pending.clear();
        }
        Ok(())
    }

    fn confirm(&mut self, dir: &WalDirectory, first: u64, length: u64) -> Result<File> {
        self.drain()?;
        self.file.sync_all()?;
        let named = dir.open_segment(&segment_filename(first))?;
        self.stamp.check(&named)?;
        ensure!(self.stamp.length == length, "active WAL length changed");
        Ok(named)
    }
}

/// Single-owner raw WAL writer. All public ingestion goes through admission.
pub(crate) struct WalWriter {
    dir: WalDirectory,
    state: Checkpoint,
    expected_license: Option<Token>,
    active: Option<ActiveSegment>,
    sealed_generation: u64,
    index: SeekIndex,
    staged_position: u64,
    staged_bytes: u64,
    scratch: FrameBuffer,
    poisoned: bool,
    _lock: directory::WriterLock,
}

impl WalWriter {
    pub(crate) fn open_product(
        data_root: &Path,
        source: &Token,
        product: &Token,
        license: &Token,
        bind_policy: impl FnOnce(&WalDirectory, bool) -> Result<()>,
    ) -> Result<Self> {
        let [state, wal] = WAL_SUBDIRECTORIES;
        let dir = WalDirectory::open(data_root, &[state, wal, source.as_str(), product.as_str()])?;
        Self::open_in(dir, source, product, Some(license), bind_policy)
    }

    #[cfg(test)]
    fn open(root: &Path, source: &str, product: &str) -> Result<Self> {
        let source: Token = source.parse()?;
        let product: Token = product.parse()?;
        fs::create_dir_all(root)?;
        let dir = WalDirectory::open(root, &[source.as_str(), product.as_str()])?;
        Self::open_in(dir, &source, &product, None, |_, _| Ok(()))
    }

    fn open_in(
        dir: WalDirectory,
        source: &Token,
        product: &Token,
        expected_license: Option<&Token>,
        bind_policy: impl FnOnce(&WalDirectory, bool) -> Result<()>,
    ) -> Result<Self> {
        let lock = dir.lock()?;
        let checkpoint = dir.open_optional(CHECKPOINT)?;
        let mut state = match Checkpoint::decode_optional(checkpoint, source, product)? {
            Some(state) => state,
            None => {
                ensure!(
                    dir.segment_count()? == 0,
                    "WAL files exist without a checkpoint"
                );
                Checkpoint::empty(source.clone(), product.clone())
            }
        };
        let (sealed_generation, observed_generation, mut index) =
            state.verify_files(&dir, expected_license)?;
        ensure!(
            state.generation.get() >= observed_generation,
            "WAL checkpoint predates a committed writer generation"
        );
        let staged_position = state.durable_position.get();
        let staged_bytes = state.active_bytes.get();
        bind_policy(&dir, staged_position == 0)?;
        let mut active = None;
        if let Some(first) = state.manifest.sealed_through.get().checked_add(1) {
            let name = segment_filename(first);
            if staged_bytes > 0 {
                let mut file = dir.resume_segment(&name)?;
                if file.metadata()?.len() > staged_bytes {
                    file.set_len(staged_bytes)?;
                    file.sync_all()?;
                }
                file.seek(SeekFrom::Start(staged_bytes))?;
                index.publish(&dir, &file, state.active().unwrap());
                active = Some(ActiveSegment::new(file, staged_bytes)?);
            } else {
                dir.discard_segment(&name)?;
            }
        }
        state.generation = state
            .generation
            .get()
            .checked_add(1)
            .context("WAL writer generation exhausted")?
            .into();
        state.publish(&dir)?;
        Ok(Self {
            dir,
            state,
            expected_license: expected_license.cloned(),
            active,
            sealed_generation,
            index,
            staged_position,
            staged_bytes,
            scratch: FrameBuffer::default(),
            poisoned: false,
            _lock: lock,
        })
    }

    pub(crate) fn verify_sealed(&self) -> Result<()> {
        self.state
            .verify_sealed(&self.dir, self.expected_license.as_ref(), false)?;
        Ok(())
    }

    pub(crate) fn directory(&self) -> &WalDirectory {
        &self.dir
    }

    #[cfg(test)]
    fn product_dir(&self) -> &Path {
        self.dir.path()
    }

    pub(crate) fn generation(&self) -> u64 {
        self.state.generation.get()
    }

    pub(crate) fn durable_position(&self) -> u64 {
        self.state.durable_position.get()
    }

    fn check_writeable(&self) -> Result<()> {
        ensure!(
            !self.poisoned,
            "WAL writer failed an I/O operation and must be reopened"
        );
        Ok(())
    }

    #[cfg(test)]
    fn append(&mut self, event: &Event) -> Result<u64> {
        self.append_with_size(event).map(|(position, _)| position)
    }

    /// Stages an event, returning its position and JSON byte count (no WAL
    /// envelope). A rollover may first commit the preceding staged batch.
    pub(crate) fn append_with_size(&mut self, event: &Event) -> Result<(u64, usize)> {
        self.check_writeable()?;
        self.state.check_product(event)?;
        event.validate()?;
        let position = self
            .staged_position
            .checked_add(1)
            .context("WAL position exhausted")?;
        let frame =
            std::mem::take(&mut self.scratch).encode_into(event, position, self.generation())?;
        if self.staged_bytes + frame.len() as u64 > MAX_SEGMENT_BYTES {
            self.seal()?;
        }
        self.poisoned = true;
        if self.active.is_none() {
            let mut file = self.dir.create_segment(&segment_filename(position))?;
            file.write_all(MAGIC)?;
            self.active = Some(ActiveSegment::new(file, MAGIC.len() as u64)?);
            self.staged_bytes = MAGIC.len() as u64;
        }
        self.active.as_mut().unwrap().stage(&frame)?;
        self.staged_bytes += frame.len() as u64;
        self.staged_position = position;
        self.index.record(
            position - self.state.manifest.sealed_through.get(),
            self.staged_bytes,
            self.generation(),
        );
        self.poisoned = false;
        let event_bytes = frame.len() - FRAME_HEADER - FRAME_POSITION;
        // Reuse the hot path's allocation, but don't retain a multi-MiB outlier.
        if frame.capacity() <= 64 * 1024 {
            self.scratch.0 = frame;
        }
        Ok((position, event_bytes))
    }

    pub(crate) fn flush(&mut self) -> Result<u64> {
        self.check_writeable()?;
        if self.staged_position != self.durable_position() {
            self.poisoned = true;
            let first = self.state.manifest.sealed_through.get() + 1;
            let active = self.active.as_mut().unwrap();
            active.confirm(&self.dir, first, self.staged_bytes)?;
            // The checkpoint's directory sync must not be the first sync of a
            // newly linked segment. The two names may persist independently.
            if self.state.active_bytes.get() == 0 {
                self.dir.sync()?;
            }
            let mut next = self.state.clone();
            next.durable_position = self.staged_position.into();
            next.active_bytes = self.staged_bytes.into();
            next.publish(&self.dir)?;
            self.state = next;
            self.index
                .publish(&self.dir, &active.file, self.state.active().unwrap());
            self.poisoned = false;
        }
        Ok(self.durable_position())
    }

    pub(crate) fn seal(&mut self) -> Result<WalManifest> {
        self.check_writeable()?;
        if let Some(active) = &mut self.active {
            self.poisoned = true;
            let first = self.state.manifest.sealed_through.get() + 1;
            let last = self.staged_position;
            let bytes = self.staged_bytes;
            let mut file = active.confirm(&self.dir, first, bytes)?;
            let range = SegmentRange {
                first,
                last,
                bytes,
                sha256: None,
            };
            // Check every frame, including any pending tail, before publishing
            // either the checkpoint or the offsets. Never trust the cache here.
            let (generation, mut index) = self.state.verify_segment(
                &file,
                range,
                self.sealed_generation,
                self.expected_license.as_ref(),
            )?;
            ensure!(
                generation <= self.generation(),
                "WAL checkpoint predates a committed writer generation"
            );
            file.rewind()?;
            let digest = file_digest(&file, bytes)?;
            let named = self.dir.open_segment(&segment_filename(first))?;
            let active = self.active.as_ref().unwrap();
            active.stamp.check(&named)?;
            if self.state.active_bytes.get() == 0 {
                self.dir.sync()?;
            }
            let mut next = self.state.clone();
            next.manifest.segments.push(WalSegment {
                id: segment_id(first),
                path: segment_path(&next.manifest.source, &next.manifest.product, first),
                first: first.into(),
                last: last.into(),
                bytes: bytes.into(),
                sha256: digest,
            });
            next.durable_position = last.into();
            next.manifest.sealed_through = last.into();
            next.active_bytes = 0.into();
            next.publish(&self.dir)?;
            self.state = next;
            index.publish(&self.dir, &named, range);
            self.sealed_generation = generation;
            self.active = None;
            self.index = SeekIndex::default();
            self.staged_bytes = 0;
            self.poisoned = false;
        }
        Ok(self.state.manifest.clone())
    }

    /// Bootstraps an isolated root from copied, verified sealed files.
    pub(crate) fn restore_sealed(
        data_root: &Path,
        manifest: &WalManifest,
        expected_license: &Token,
        before_checkpoint: impl FnOnce(&WalDirectory) -> Result<()>,
    ) -> Result<()> {
        manifest.validate(&manifest.source, &manifest.product)?;
        let [state, wal] = WAL_SUBDIRECTORIES;
        let dir = WalDirectory::open(
            data_root,
            &[
                state,
                wal,
                manifest.source.as_str(),
                manifest.product.as_str(),
            ],
        )?;
        let _lock = dir.lock()?;
        let prior = Checkpoint::decode_optional(
            dir.open_optional(CHECKPOINT)?,
            &manifest.source,
            &manifest.product,
        )?;
        if let Some(prior) = &prior {
            ensure!(
                prior.active_bytes.get() == 0 && &prior.manifest == manifest,
                "WAL restore would overwrite an existing checkpoint"
            );
        }
        ensure!(
            dir.segment_count()? == manifest.segments.len(),
            "WAL restore directory contains an unexpected segment set"
        );
        let mut restored = Checkpoint {
            generation: 0.into(),
            durable_position: manifest.sealed_through,
            active_bytes: 0.into(),
            manifest: manifest.clone(),
        };
        // A failed verification leaves no checkpoint and can be retried.
        let mut generation = 0;
        for range in restored.ranges() {
            let file = dir.open_segment(&segment_filename(range.first))?;
            let (last, mut index) =
                restored.verify_segment(&file, range, generation, Some(expected_license))?;
            generation = last;
            file.sync_all()?;
            index.publish(&dir, &file, range);
        }
        restored.generation = generation.into();
        dir.sync()?;
        if let Some(prior) = prior {
            ensure!(
                prior.generation >= restored.generation,
                "WAL checkpoint predates restored writer generation"
            );
            return before_checkpoint(&dir);
        }
        before_checkpoint(&dir)?;
        dir.publish_json(CHECKPOINT, &restored)
    }
}

#[derive(Clone, Copy)]
struct SegmentRange<'a> {
    first: u64,
    last: u64,
    bytes: u64,
    sha256: Option<&'a str>,
}

impl<'a> From<&'a WalSegment> for SegmentRange<'a> {
    fn from(segment: &'a WalSegment) -> Self {
        Self {
            first: segment.first.get(),
            last: segment.last.get(),
            bytes: segment.bytes.get(),
            sha256: Some(&segment.sha256),
        }
    }
}

struct SegmentReader<'a> {
    reader: BufReader<io::Take<&'a File>>,
    remaining: u64,
    next: Option<u64>,
    last: u64,
    generation: u64,
}

impl<'a> SegmentReader<'a> {
    fn new(file: &'a File, range: SegmentRange<'_>) -> Result<Self> {
        let size = file.metadata()?.len();
        ensure!(
            size >= range.bytes && (range.sha256.is_none() || size == range.bytes),
            "committed WAL segment length mismatch"
        );
        let mut reader = BufReader::new(file.take(range.bytes));
        let mut magic = [0; MAGIC.len()];
        reader.read_exact(&mut magic)?;
        ensure!(magic == *MAGIC, "unsupported WAL segment header");
        Ok(Self {
            reader,
            remaining: range.bytes - MAGIC.len() as u64,
            next: Some(range.first),
            last: range.last,
            generation: 0,
        })
    }

    fn after(
        dir: &WalDirectory,
        file: &'a File,
        range: SegmentRange<'_>,
        after: u64,
    ) -> Result<Self> {
        let mut reader = Self::new(file, range)?;
        if after.saturating_sub(range.first - 1) >= index::STRIDE
            && let Ok(offsets) = VerifiedOffsets::load(dir, file, range)
        {
            reader.skip_to_block(file, range, &offsets, after + 1)?;
        }
        Ok(reader)
    }

    /// Advance only over complete blocks covered by the verified offsets.
    /// Adjacent positions reuse the current buffered stream.
    fn skip_to_block(
        &mut self,
        mut file: &'a File,
        range: SegmentRange<'_>,
        offsets: &VerifiedOffsets,
        target: u64,
    ) -> Result<()> {
        let block = (target - range.first) / index::STRIDE;
        let first = range.first + block * index::STRIDE;
        if self.next.is_some_and(|next| next < first)
            && let Ok((offset, generation)) = offsets.lookup(range, block)
            && offset > range.bytes - self.remaining
            && generation >= self.generation
        {
            file.seek(SeekFrom::Start(offset))?;
            self.remaining = range.bytes - offset;
            self.reader = BufReader::new(file.take(self.remaining));
            self.next = Some(first);
            self.generation = generation;
        }
        Ok(())
    }

    fn next_record(&mut self) -> Result<Option<(WalRecord, usize)>> {
        let Some(expected) = self.next else {
            return Ok(None);
        };
        ensure!(
            self.remaining >= FRAME_HEADER as u64,
            "incomplete committed WAL frame header"
        );
        let mut header = [0; FRAME_HEADER];
        self.reader.read_exact(&mut header)?;
        let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let frame_bytes = FRAME_HEADER + len;
        ensure!(
            (FRAME_POSITION + 1..=FRAME_POSITION + MAX_EVENT_BYTES).contains(&len)
                && frame_bytes as u64 <= self.remaining,
            "invalid committed WAL frame length"
        );
        let mut body = vec![0; len];
        self.reader.read_exact(&mut body)?;
        let mut digest = Sha256::new();
        digest.update(&header[..4]);
        digest.update(&body);
        ensure!(
            digest.finalize()[..] == header[4..],
            "committed WAL frame checksum mismatch"
        );
        let position = u64::from_le_bytes(body[..8].try_into().unwrap());
        let generation = u64::from_le_bytes(body[8..16].try_into().unwrap());
        ensure!(
            position == expected && generation > 0,
            "invalid committed WAL frame coordinates"
        );
        ensure!(
            generation >= self.generation,
            "WAL writer generation regressed"
        );
        self.generation = generation;
        self.remaining -= frame_bytes as u64;
        ensure!(
            (position == self.last) == (self.remaining == 0),
            "committed WAL frame range does not match checkpoint"
        );
        self.next = (position < self.last).then(|| position + 1);
        let event = decode_json::<Event>(std::str::from_utf8(&body[FRAME_POSITION..])?)
            .context("invalid committed WAL event")?;
        Ok(Some((
            WalRecord {
                position: position.into(),
                generation: generation.into(),
                event,
            },
            frame_bytes,
        )))
    }
}

/// A segment is decoded forwards, but its newest matches are returned first.
/// Evict a match as soon as the newer matches alone fill the remaining page.
struct SegmentTail {
    matches: VecDeque<(WalRecord, usize)>,
    bytes: usize,
    budget: usize,
}

impl SegmentTail {
    fn new(budget: usize) -> Self {
        Self {
            matches: VecDeque::new(),
            bytes: 0,
            budget,
        }
    }

    fn push(&mut self, record: WalRecord, frame_bytes: usize) {
        self.bytes += frame_bytes;
        while let Some((_, oldest)) = self.matches.front()
            && self.bytes - oldest >= self.budget
        {
            self.bytes -= oldest;
            self.matches.pop_front();
        }
        self.matches.push_back((record, frame_bytes));
    }
}

/// Read-only snapshot of one product. Reopen to observe newer commits/seals.
pub struct WalReader {
    dir: Option<WalDirectory>,
    state: Checkpoint,
}

impl WalReader {
    pub fn open(root: &Path, source: &str, product: &str) -> Result<Self> {
        let source: Token = source.parse()?;
        let product: Token = product.parse()?;
        let dir = WalDirectory::open_existing(root, &[source.as_str(), product.as_str()])?;
        Self::open_in(dir, &source, &product)
    }

    pub(crate) fn from_directory(
        dir: &WalDirectory,
        source: &Token,
        product: &Token,
    ) -> Result<Self> {
        Self::open_in(Some(dir.try_clone()?), source, product)
    }

    fn open_in(dir: Option<WalDirectory>, source: &Token, product: &Token) -> Result<Self> {
        let checkpoint = if let Some(dir) = &dir {
            let checkpoint = Checkpoint::decode_optional(
                dir.open_optional_snapshot(CHECKPOINT)?,
                source,
                product,
            )?;
            if checkpoint.is_some() {
                // A reader can race the rename before the writer syncs the
                // directory. Make the visible prefix durable before a reader
                // can commit a projection cursor that depends on it. A
                // concurrent replacement only extends that committed prefix.
                dir.sync()
                    .context("stabilizing WAL checkpoint for replay")?;
            }
            checkpoint
        } else {
            None
        };
        let state =
            checkpoint.unwrap_or_else(|| Checkpoint::empty(source.clone(), product.clone()));
        Ok(Self { dir, state })
    }

    /// Enumerates products with a published checkpoint, in lexical order.
    pub fn products(root: &Path) -> Result<Vec<(Token, Token)>> {
        let mut products = Vec::new();
        let sources = match fs::read_dir(root) {
            Ok(sources) => sources,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(products),
            Err(error) => return Err(error.into()),
        };
        for entry in sources {
            let entry = entry?;
            let Some(source) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<Token>().ok())
            else {
                continue;
            };
            if !entry.file_type()?.is_dir() {
                continue;
            }
            for product in fs::read_dir(entry.path())? {
                let product = product?;
                if product.file_type()?.is_dir()
                    && product.path().join(CHECKPOINT).try_exists()?
                    && let Some(name) = product
                        .file_name()
                        .to_str()
                        .and_then(|name| name.parse::<Token>().ok())
                {
                    products.push((source.clone(), name));
                }
            }
        }
        products.sort_by(|(source_a, product_a), (source_b, product_b)| {
            (source_a.as_str(), product_a.as_str()).cmp(&(source_b.as_str(), product_b.as_str()))
        });
        Ok(products)
    }

    pub fn durable_position(&self) -> u64 {
        self.state.durable_position.get()
    }

    pub(crate) fn verify_sealed(&self, license: &Token) -> Result<()> {
        let dir = self.dir.as_ref().context("WAL directory is missing")?;
        self.state.verify_sealed(dir, Some(license), false)?;
        Ok(())
    }

    pub fn manifest(&self) -> WalManifest {
        self.state.manifest.clone()
    }

    /// Returns committed records in WAL order after an exclusive local cursor.
    /// Pages stop at the requested count or after roughly 16 MiB of frames.
    pub fn read_after(&self, after: u64, limit: usize) -> Result<Vec<WalRecord>> {
        ensure!(
            (1..=MAX_REPLAY_RECORDS).contains(&limit),
            "WAL replay limit out of range"
        );
        ensure!(
            after <= self.durable_position(),
            "WAL cursor is ahead of the durable cutoff"
        );
        let Some(dir) = &self.dir else {
            return Ok(Vec::new());
        };
        let mut records = Vec::new();
        let mut bytes = 0;
        for range in self.state.ranges().filter(|range| range.last > after) {
            let file = dir.open_segment(&segment_filename(range.first))?;
            let mut reader = SegmentReader::after(dir, &file, range, after)?;
            while let Some((record, frame_bytes)) = reader.next_record()? {
                self.state.check_product(&record.event)?;
                ensure!(
                    record.generation <= self.state.generation,
                    "WAL checkpoint predates a committed writer generation"
                );
                if record.position.get() > after {
                    records.push(record);
                    bytes += frame_bytes;
                    if records.len() == limit || bytes >= PAGE_BYTES {
                        return Ok(records);
                    }
                }
            }
        }
        Ok(records)
    }

    /// Read indexed positions in descending WAL order, opening each matching segment once.
    /// The same frame-byte budget as a sequential page applies to the returned prefix.
    pub fn read_latest_positions(&self, mut positions: &[u64]) -> Result<Vec<WalRecord>> {
        if positions.is_empty() {
            return Ok(Vec::new());
        }
        ensure!(
            positions.len() <= MAX_REPLAY_RECORDS
                && positions[0] <= self.durable_position()
                && positions.last() != Some(&0)
                && positions.windows(2).all(|pair| pair[0] > pair[1]),
            "invalid indexed WAL positions"
        );
        let dir = self
            .dir
            .as_ref()
            .context("indexed WAL directory is missing")?;
        let mut records = Vec::new();
        let mut bytes = 0;
        for range in self.state.ranges().rev() {
            ensure!(
                positions[0] <= range.last,
                "indexed WAL position is missing"
            );
            let count = positions.partition_point(|&position| position >= range.first);
            if count == 0 {
                continue;
            }
            let (wanted, remaining) = positions.split_at(count);
            let file = dir.open_segment(&segment_filename(range.first))?;
            let mut reader = SegmentReader::new(&file, range)?;
            let offsets = if wanted[0] - range.first >= index::STRIDE {
                VerifiedOffsets::load(dir, &file, range).ok()
            } else {
                None
            };
            let mut selected = SegmentTail::new(PAGE_BYTES - bytes);
            for &target in wanted.iter().rev() {
                if let Some(offsets) = &offsets {
                    reader.skip_to_block(&file, range, offsets, target)?;
                }
                loop {
                    let (record, frame_bytes) = reader
                        .next_record()?
                        .context("indexed WAL position is missing")?;
                    self.state.check_product(&record.event)?;
                    ensure!(
                        record.generation <= self.state.generation,
                        "WAL checkpoint predates a committed writer generation"
                    );
                    let position = record.position.get();
                    ensure!(position <= target, "indexed WAL position is missing");
                    if position == target {
                        selected.push(record, frame_bytes);
                        break;
                    }
                }
            }
            bytes += selected.bytes;
            records.extend(selected.matches.into_iter().rev().map(|(record, _)| record));
            if bytes >= PAGE_BYTES {
                return Ok(records);
            }
            positions = remaining;
            if positions.is_empty() {
                return Ok(records);
            }
        }
        bail!("indexed WAL position is missing")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_ingress::{BackupManifest, ProductPolicy, restore_backup, wal_root};
    use serde_json::Value;
    use std::{
        fs::OpenOptions,
        os::unix::fs::{MetadataExt, symlink},
        path::PathBuf,
        process::{Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    // Reuse the F1 synthetic fixture. The first two trades deliberately have
    // identical exchange timestamps and distinct native IDs and F1 positions.
    const EXAMPLES: &str = include_str!("../../../protocol/v1/examples.json");
    const SOURCE: &str = "fixture";
    const PRODUCT: &str = "us-etf-delayed";

    fn event(index: usize) -> Event {
        let examples: Value = serde_json::from_str(EXAMPLES).unwrap();
        decode_json(&examples["events"][index].to_string()).unwrap()
    }

    fn writer(root: &Path) -> WalWriter {
        WalWriter::open(root, SOURCE, PRODUCT).unwrap()
    }

    fn reader(root: &Path) -> WalReader {
        WalReader::open(root, SOURCE, PRODUCT).unwrap()
    }

    #[test]
    fn encoded_frame_preserves_the_v1_wire_layout_and_size_limit() {
        let trade = event(0);
        let mut body = Vec::new();
        body.extend_from_slice(&u64::MAX.to_le_bytes());
        body.extend_from_slice(&17_u64.to_le_bytes());
        body.extend_from_slice(&serde_json::to_vec(&trade).unwrap());
        let length = (body.len() as u32).to_le_bytes();
        let digest = Sha256::digest([length.as_slice(), &body].concat());
        assert_eq!(
            FrameBuffer::encode(&trade, u64::MAX, 17).unwrap(),
            [length.as_slice(), digest.as_slice(), &body].concat()
        );

        let mut frame = FrameBuffer(vec![0; FRAME_HEADER + FRAME_POSITION]);
        frame.write_all(&vec![0; MAX_EVENT_BYTES]).unwrap();
        assert_eq!(
            frame.write_all(&[0]).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            frame.0.len(),
            FRAME_HEADER + FRAME_POSITION + MAX_EVENT_BYTES
        );
    }

    #[test]
    fn oversized_append_keeps_preceding_staged_records_and_the_next_position() {
        let root = tempfile::tempdir().unwrap();
        let mut log = writer(root.path());
        let trade = event(0);
        let mut delta = event(10);
        delta.product = trade.product.clone();
        let finance_market_protocol::Message::Delta(changes) = &mut delta.message else {
            unreachable!()
        };
        changes.updates.resize(100_000, changes.updates[0].clone());
        log.append(&trade).unwrap();
        let error = log.append(&delta).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("exceeds the WAL frame size limit")
        );
        assert_eq!(reader(root.path()).durable_position(), 0);
        assert_eq!(log.append(&trade).unwrap(), 2);
        log.flush().unwrap();
        assert_eq!(reader(root.path()).read_after(0, 3).unwrap().len(), 2);
    }

    #[test]
    fn newest_segment_tail_matches_the_reverse_page_after_each_insert() {
        let trade = event(0);
        let sizes = [100, 270, 150, 310, 115, 500, 90, 105, 320];
        for budget in [1, 100, 101, 370, 500, 750, 1000, PAGE_BYTES] {
            let mut tail = SegmentTail::new(budget);
            for (i, size) in sizes.into_iter().enumerate() {
                tail.push(
                    WalRecord {
                        position: (i as u64 + 1).into(),
                        generation: 1.into(),
                        event: trade.clone(),
                    },
                    size,
                );
                let mut bytes = 0;
                let mut expected = Vec::new();
                for j in (0..=i).rev() {
                    expected.push(j as u64 + 1);
                    bytes += sizes[j];
                    if bytes >= budget {
                        break;
                    }
                }
                assert_eq!(tail.bytes, bytes);
                assert_eq!(
                    tail.matches
                        .iter()
                        .rev()
                        .map(|(record, _)| record.position.get())
                        .collect::<Vec<_>>(),
                    expected
                );
            }
        }
    }

    #[test]
    fn indexed_matches_sequential_across_blocks_reopens_and_concurrent_growth() {
        let root = tempfile::tempdir().unwrap();
        let stride = index::STRIDE;
        let trades = [event(0), event(1)];
        let append = |log: &mut WalWriter, count: u64| {
            for i in 0..count {
                log.append(&trades[(i % 2) as usize]).unwrap();
            }
        };
        let mut log = writer(root.path());
        append(&mut log, stride + 1);
        log.flush().unwrap();
        drop(log);
        let mut log = writer(root.path());
        append(&mut log, 3 * stride + 3);
        let sealed = log.seal().unwrap().sealed_through.get();
        append(&mut log, 4 * stride);
        let end = log.flush().unwrap();
        let view = reader(root.path());
        let all = view.read_after(0, MAX_REPLAY_RECORDS).unwrap();
        let positions = [
            end,
            end - stride + 1,
            end - stride,
            sealed + 1,
            sealed,
            sealed - 1,
            3 * stride + 1,
            stride + 2,
            stride + 1,
            stride,
            1,
        ];
        let check = || {
            let actual = view.read_latest_positions(&positions).unwrap();
            assert_eq!(actual.len(), positions.len());
            for (record, position) in actual.iter().zip(positions) {
                assert_eq!(record, &all[(position - 1) as usize]);
            }
        };
        check();
        append(&mut log, stride);
        check();
        log.flush().unwrap();
        check();
        assert!(view.read_latest_positions(&[end + 1]).is_err());
        assert!(view.read_latest_positions(&[stride, stride]).is_err());
        assert!(view.read_latest_positions(&[stride, sealed]).is_err());
        assert!(view.read_latest_positions(&[0]).is_err());
        fs::write(
            log.product_dir().join(format!("{}.seek", segment_id(1))),
            b"torn",
        )
        .unwrap();
        check();
    }

    fn damage_active(log: &WalWriter, replace: bool) {
        let path = log.product_dir().join(segment_filename(1));
        let mut bytes = fs::read(&path).unwrap();
        bytes[MAGIC.len() + FRAME_HEADER] ^= 1;
        if replace {
            let other = log.product_dir().join("replacement");
            fs::write(&other, bytes).unwrap();
            fs::rename(other, path).unwrap();
        } else {
            fs::write(path, bytes).unwrap();
        }
    }

    #[test]
    fn live_damage_never_recertifies_sparse_offsets_or_advances_the_checkpoint() {
        for stage_first in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let mut log = writer(root.path());
            let trade = event(0);
            let end = 2 * index::STRIDE + 1;
            for _ in 0..end {
                log.append(&trade).unwrap();
            }
            log.flush().unwrap();
            let checkpoint = log.product_dir().join(CHECKPOINT);
            let saved = fs::read(&checkpoint).unwrap();
            if stage_first {
                log.append(&trade).unwrap();
            }
            damage_active(&log, true);
            if !stage_first {
                let _ = log.append(&trade);
            }
            assert!(log.flush().is_err());
            assert!(log.seal().is_err());
            assert!(log.append(&trade).is_err());
            assert_eq!(fs::read(checkpoint).unwrap(), saved);
            assert!(reader(root.path()).read_latest_positions(&[end]).is_err());
        }
    }

    #[test]
    fn live_damage_prevents_seal_and_preserves_unconfirmed_tail() {
        for replace in [false, true] {
            for stage in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let mut log = writer(root.path());
                log.append(&event(0)).unwrap();
                log.flush().unwrap();
                if stage {
                    log.append(&event(1)).unwrap();
                }
                let checkpoint = log.product_dir().join(CHECKPOINT);
                let saved = fs::read(&checkpoint).unwrap();
                damage_active(&log, replace);
                assert!(log.seal().is_err());
                assert_eq!(fs::read(checkpoint).unwrap(), saved);
                assert!(log.flush().is_err());
                assert_eq!(log.durable_position(), 1);
            }
        }
    }

    #[test]
    fn seal_and_rollover_verify_frames_even_with_matching_file_metadata() {
        for rollover in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut log = writer(root.path());
            log.append(&event(0)).unwrap();
            log.flush().unwrap();
            let checkpoint = log.product_dir().join(CHECKPOINT);
            let saved = fs::read(&checkpoint).unwrap();
            damage_active(&log, false);
            let active = log.active.as_mut().unwrap();
            if rollover {
                // Sparse padding makes the next append cross the real limit.
                active.file.set_len(MAX_SEGMENT_BYTES).unwrap();
                log.staged_bytes = MAX_SEGMENT_BYTES;
            }
            // Model a storage change invisible to the metadata checks.
            active.stamp = Stamp::read(&active.file).unwrap();
            let error = if rollover {
                log.append(&event(1)).unwrap_err()
            } else {
                log.seal().unwrap_err()
            };
            assert!(
                error.to_string().contains("frame checksum mismatch"),
                "{error:#}"
            );
            assert_eq!(fs::read(checkpoint).unwrap(), saved);
            assert!(!log.product_dir().join(segment_filename(2)).exists());
            assert!(log.flush().is_err());
        }
    }

    #[test]
    fn a_changed_segment_cannot_skip_damage_between_sparse_matches() {
        let root = tempfile::tempdir().unwrap();
        let mut log = writer(root.path());
        let trade = event(0);
        let end = 4 * index::STRIDE + 1;
        for _ in 0..end {
            log.append(&trade).unwrap();
        }
        log.flush().unwrap();
        let view = reader(root.path());
        let dir = view.dir.as_ref().unwrap();
        let range = view.state.active().unwrap();
        let file = dir.open_segment(&segment_filename(1)).unwrap();
        let offsets = VerifiedOffsets::load(dir, &file, range).unwrap();
        let mut segment = SegmentReader::new(&file, range).unwrap();
        segment.next_record().unwrap();
        segment.skip_to_block(&file, range, &offsets, end).unwrap();
        assert_eq!(segment.next, Some(end));
        assert_eq!(
            segment.next_record().unwrap().unwrap().0.position.get(),
            end
        );
        let path = log.product_dir().join(segment_filename(1));
        let mut bytes = fs::read(&path).unwrap();
        let (offset, _) = offsets.lookup(range, 2).unwrap();
        bytes[offset as usize + FRAME_HEADER] ^= 1;
        let replacement = log.product_dir().join("changed");
        fs::write(&replacement, bytes).unwrap();
        fs::rename(replacement, path).unwrap();
        assert!(view.read_latest_positions(&[end, 1]).is_err());
    }

    #[test]
    fn sparse_replay_survives_reopens_rollovers_and_missing_or_stale_cache() {
        let root = tempfile::tempdir().unwrap();
        let mut first = writer(root.path());
        let trade = event(0);
        let stride = index::STRIDE;
        for _ in 0..stride {
            first.append(&trade).unwrap();
        }
        first.flush().unwrap();
        let cache = first.product_dir().join(format!("{}.seek", segment_id(1)));
        let initial = fs::read(&cache).unwrap();
        assert_eq!(initial.len(), 32 + 16);
        drop(first);
        let mut resumed = writer(root.path());
        assert_eq!(fs::read(&cache).unwrap(), initial);
        for _ in 0..stride {
            resumed.append(&trade).unwrap();
        }
        resumed.flush().unwrap();
        let second = fs::read(&cache).unwrap();
        assert_eq!(second.len(), 32 + 16 * 2);
        assert_eq!(initial[32..], second[32..48]);
        resumed.append(&trade).unwrap();
        resumed.append(&trade).unwrap();
        resumed.flush().unwrap();
        let saved = fs::read(&cache).unwrap();
        assert_eq!(saved[32..], second[32..]);
        assert_ne!(saved[..32], second[..32]);
        let active = reader(root.path());
        let dir = active.dir.as_ref().unwrap();
        let range = active.state.active().unwrap();
        let file = dir.open_segment(&segment_filename(1)).unwrap();
        let mut page = SegmentReader::after(dir, &file, range, 2 * stride + 1).unwrap();
        assert_eq!(page.next, Some(2 * stride + 1));
        assert_eq!(page.generation, 2);
        assert_eq!(
            page.next_record().unwrap().unwrap().0.position.get(),
            2 * stride + 1
        );
        let rows = active.read_after(stride - 1, 2).unwrap();
        assert_eq!((rows[0].generation.get(), rows[1].generation.get()), (1, 2));
        resumed.seal().unwrap();
        resumed.append(&trade).unwrap();
        resumed.flush().unwrap();
        let check_page = || {
            let rows = reader(root.path()).read_after(2 * stride, 3).unwrap();
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[2].position.get(), 2 * stride + 3);
            assert_eq!(
                reader(root.path())
                    .read_latest_positions(&[2 * stride + 2, 2 * stride + 1])
                    .unwrap(),
                [rows[1].clone(), rows[0].clone()]
            );
        };
        check_page();
        fs::write(&cache, b"torn").unwrap();
        check_page();
        let mut damaged = saved.clone();
        *damaged.last_mut().unwrap() ^= 1;
        fs::write(&cache, damaged).unwrap();
        check_page();
        fs::remove_file(&cache).unwrap();
        check_page();
        fs::write(&cache, saved).unwrap();

        // Same-sized corruption before the seek point invalidates the
        // fingerprint, even when the original cache remains in place.
        let segment = resumed.product_dir().join(segment_filename(1));
        let mut bytes = fs::read(&segment).unwrap();
        bytes[MAGIC.len() + FRAME_HEADER] ^= 1;
        let replacement = resumed.product_dir().join("replaced");
        fs::write(&replacement, bytes).unwrap();
        fs::rename(&replacement, segment).unwrap();
        assert!(reader(root.path()).read_after(2 * stride, 1).is_err());
    }

    #[test]
    fn committed_snapshot_and_sealed_manifest_survive_later_appends() {
        let root = tempfile::tempdir().unwrap();
        let mut writer = writer(root.path());
        assert_eq!(writer.generation(), 1);
        assert!(WalWriter::open(root.path(), SOURCE, PRODUCT).is_err());
        assert_eq!(writer.append(&event(0)).unwrap(), 1);
        let empty = reader(root.path());
        assert_eq!(empty.durable_position(), 0);
        assert!(empty.read_after(0, 10).unwrap().is_empty());
        assert_eq!(writer.flush().unwrap(), 1);
        let snapshot = reader(root.path());
        assert_eq!(snapshot.durable_position(), 1);
        assert!(snapshot.manifest().segments.is_empty());

        writer.append(&event(1)).unwrap();
        let manifest = writer.seal().unwrap();
        assert_eq!(manifest.sealed_through.get(), 2);
        assert_eq!(manifest.segments.len(), 1);
        assert_eq!(writer.seal().unwrap(), manifest);
        let first = &manifest.segments[0];
        let file = root.path().join(&first.path);
        let bytes = fs::read(&file).unwrap();
        assert_eq!(first.first.get(), 1);
        assert_eq!(first.last.get(), 2);
        assert_eq!(first.bytes.get(), bytes.len() as u64);
        assert_eq!(first.sha256, format!("{:x}", Sha256::digest(&bytes)));
        assert_eq!(
            serde_json::to_value(&manifest).unwrap()["sealed_through"],
            "2"
        );

        writer.append(&event(2)).unwrap();
        writer.flush().unwrap();
        assert_eq!(fs::read(file).unwrap(), bytes);
        let old = snapshot.read_after(0, 10).unwrap();
        assert_eq!(old.len(), 1);
        assert_eq!(old[0].event, event(0));
        assert!(snapshot.read_after(2, 10).is_err());
        let current = reader(root.path());
        let one = current.read_after(1, 1).unwrap();
        assert_eq!(one[0].event, event(1));
        assert_eq!(one[0].position.get(), 2);
        let two = current.read_after(1, 2).unwrap();
        assert_eq!(two[1].event, event(2));
        assert_eq!(two[1].position.get(), 3);
        assert_eq!(two[1].generation.get(), 1);
        assert_eq!(current.manifest(), manifest);
        assert_eq!(
            WalReader::products(root.path()).unwrap(),
            [(SOURCE.parse().unwrap(), PRODUCT.parse().unwrap())]
        );
    }

    #[test]
    fn partial_tail_is_truncated_without_skipping_the_next_position() {
        let root = tempfile::tempdir().unwrap();
        let mut writer = writer(root.path());
        writer.append(&event(0)).unwrap();
        writer.flush().unwrap();
        let segment = writer.product_dir().join(segment_filename(1));
        let committed_bytes = fs::metadata(&segment).unwrap().len();
        drop(writer);
        let mut file = OpenOptions::new().append(true).open(&segment).unwrap();
        file.write_all(&400_u32.to_le_bytes()).unwrap();
        file.write_all(b"half-a-frame").unwrap();
        file.sync_all().unwrap();
        drop(file);
        let before = reader(root.path());
        assert_eq!(before.read_after(0, 10).unwrap().len(), 1);
        let mut restarted = self::writer(root.path());
        assert_eq!(fs::metadata(&segment).unwrap().len(), committed_bytes);
        assert_eq!(restarted.generation(), 2);
        assert_eq!(restarted.append(&event(1)).unwrap(), 2);
        assert_eq!(restarted.flush().unwrap(), 2);
        let rows = reader(root.path()).read_after(0, 10).unwrap();
        assert_eq!((rows[0].generation.get(), rows[1].generation.get()), (1, 2));
    }

    #[test]
    fn reader_keeps_opened_checkpoint_during_atomic_commit() {
        let root = tempfile::tempdir().unwrap();
        let mut writer = writer(root.path());
        writer.append(&event(0)).unwrap();
        assert_eq!(writer.flush().unwrap(), 1);
        writer.append(&event(1)).unwrap();

        WalDirectory::after_next_snapshot_open(move |checkpoint| {
            assert_eq!(checkpoint.metadata().unwrap().nlink(), 1);
            assert_eq!(writer.flush().unwrap(), 2);
            assert_eq!(checkpoint.metadata().unwrap().nlink(), 0);
        });
        let old = reader(root.path());
        assert_eq!(old.durable_position(), 1);
        let old_rows = old.read_after(0, 5).unwrap();
        assert_eq!(old_rows.len(), 1);
        assert_eq!(old_rows[0].event, event(0));

        let new = reader(root.path());
        assert_eq!(new.durable_position(), 2);
        let new_rows = new.read_after(1, 5).unwrap();
        assert_eq!(new_rows.len(), 1);
        assert_eq!(new_rows[0].event, event(1));
    }

    #[test]
    fn reader_rejects_checkpoint_linked_to_another_path() {
        let root = tempfile::tempdir().unwrap();
        let writer = writer(root.path());
        let checkpoint = writer.product_dir().join(CHECKPOINT);
        fs::hard_link(&checkpoint, root.path().join("checkpoint-link")).unwrap();
        assert_eq!(checkpoint.metadata().unwrap().nlink(), 2);
        assert!(WalReader::open(root.path(), SOURCE, PRODUCT).is_err());
    }

    #[test]
    fn unconfirmed_first_segment_does_not_become_a_backup_object() {
        let root = tempfile::tempdir().unwrap();
        let mut original = writer(root.path());
        assert_eq!(original.append(&event(0)).unwrap(), 1);
        let segment = original.product_dir().join(segment_filename(1));
        assert!(segment.exists());
        drop(original);

        let mut restarted = writer(root.path());
        assert!(!segment.exists());
        assert!(restarted.seal().unwrap().segments.is_empty());
        assert_eq!(restarted.append(&event(1)).unwrap(), 1);
        assert_eq!(restarted.flush().unwrap(), 1);
        let rows = reader(root.path()).read_after(0, 10).unwrap();
        assert_eq!(rows[0].event, event(1));
    }

    #[test]
    fn committed_corruption_fails_closed_and_is_not_truncated() {
        let root = tempfile::tempdir().unwrap();
        let mut writer = writer(root.path());
        writer.append(&event(0)).unwrap();
        writer.flush().unwrap();
        let path = writer.product_dir().join(segment_filename(1));
        drop(writer);
        let mut bytes = fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(reader(root.path()).read_after(0, 10).is_err());
        assert!(WalWriter::open(root.path(), SOURCE, PRODUCT).is_err());
        assert_eq!(fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn restore_accepts_only_the_verified_sealed_prefix_and_resumes_positions() {
        let source = tempfile::tempdir().unwrap();
        let mut writer = writer(source.path());
        writer.append(&event(0)).unwrap();
        let first = writer.seal().unwrap();
        writer.append(&event(1)).unwrap();
        let both = writer.seal().unwrap();
        assert_eq!(both.segments[..1], first.segments);
        writer.append(&event(2)).unwrap();
        writer.flush().unwrap();

        let target = tempfile::tempdir().unwrap();
        let target_wal = wal_root(target.path());
        for segment in &both.segments {
            let destination = target_wal.join(&segment.path);
            fs::create_dir_all(destination.parent().unwrap()).unwrap();
            fs::copy(source.path().join(&segment.path), destination).unwrap();
        }

        let mut wrong_digest = both.clone();
        wrong_digest.segments[1].sha256 = "0".repeat(64);
        let license = event(0).license;
        let wrong_license = "fixture.other".parse().unwrap();
        assert!(
            WalWriter::restore_sealed(target.path(), &wrong_digest, &license, |_| {
                panic!("policy callback must follow successful verification")
            })
            .is_err()
        );
        assert!(
            WalWriter::restore_sealed(target.path(), &both, &wrong_license, |_| Ok(())).is_err()
        );
        assert_eq!(reader(&target_wal).durable_position(), 0);
        assert!(WalWriter::open(&target_wal, SOURCE, PRODUCT).is_err());
        WalWriter::restore_sealed(target.path(), &both, &license, |directory| {
            assert!(directory.open_optional(CHECKPOINT)?.is_none());
            Ok(())
        })
        .unwrap();
        WalWriter::restore_sealed(target.path(), &both, &license, |_| Ok(())).unwrap();
        let restored = reader(&target_wal);
        assert_eq!(restored.manifest(), both);
        let events: Vec<_> = restored
            .read_after(0, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.event)
            .collect();
        assert_eq!(events, vec![event(0), event(1)]);

        let mut new_writer = self::writer(&target_wal);
        assert_eq!(new_writer.generation(), 2);
        assert_eq!(new_writer.append(&event(2)).unwrap(), 3);
        assert_eq!(new_writer.flush().unwrap(), 3);
    }

    #[test]
    fn restore_rejects_valid_segment_linked_from_outside_the_data_root() {
        let outside = tempfile::tempdir().unwrap();
        let mut writer = writer(outside.path());
        let event = event(0);
        writer.append(&event).unwrap();
        let manifest = writer.seal().unwrap();
        let relative = &manifest.segments[0].path;
        let outside_segment = outside.path().join(relative);
        let target = tempfile::tempdir().unwrap();
        let inside = wal_root(target.path()).join(relative);
        fs::create_dir_all(inside.parent().unwrap()).unwrap();

        let assert_link_rejected = || {
            let error = WalWriter::restore_sealed(target.path(), &manifest, &event.license, |_| {
                panic!("the policy callback must not run for a linked object")
            })
            .unwrap_err();
            assert_eq!(error.to_string(), "opening WAL restore segment");
            assert!(!inside.parent().unwrap().join(CHECKPOINT).exists());
            fs::remove_file(&inside).unwrap();
        };
        symlink(&outside_segment, &inside).unwrap();
        assert_link_rejected();
        fs::hard_link(&outside_segment, &inside).unwrap();
        assert_link_rejected();

        // The same exact bytes succeed when the object is actually copied in.
        fs::copy(&outside_segment, &inside).unwrap();
        WalWriter::restore_sealed(target.path(), &manifest, &event.license, |_| Ok(())).unwrap();
        assert_eq!(
            reader(&wal_root(target.path())).read_after(0, 1).unwrap()[0].event,
            event
        );
    }

    #[test]
    fn restore_rejects_links_in_the_data_root_and_its_wal_directory_chain() {
        let outside = tempfile::tempdir().unwrap();
        let mut writer = writer(&wal_root(outside.path()));
        let event = event(0);
        writer.append(&event).unwrap();
        let manifest = writer.seal().unwrap();
        drop(writer);
        let target = tempfile::tempdir().unwrap();
        let linked_root = target.path().join("linked-root");
        symlink(outside.path(), &linked_root).unwrap();
        let error =
            WalWriter::restore_sealed(&linked_root.join(""), &manifest, &event.license, |_| {
                panic!("the linked data root must be rejected")
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "opening WAL restore data root");

        let [state, wal] = WAL_SUBDIRECTORIES;
        let restore_root = target.path().join("restore");
        fs::create_dir(&restore_root).unwrap();
        let mut destination = restore_root.clone();
        let mut origin = outside.path().to_owned();
        for component in [state, wal, SOURCE, PRODUCT] {
            destination.push(component);
            origin.push(component);
            symlink(&origin, &destination).unwrap();
            let error = WalWriter::restore_sealed(&restore_root, &manifest, &event.license, |_| {
                panic!("the linked directory component must be rejected")
            })
            .unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("opening WAL restore directory {component}")
            );
            fs::remove_file(&destination).unwrap();
            fs::create_dir(&destination).unwrap();
        }
        assert!(!destination.join(CHECKPOINT).exists());
    }

    #[test]
    fn restore_does_not_follow_links_for_its_lock_checkpoint_or_access_policy() {
        let outside = tempfile::tempdir().unwrap();
        let mut writer = writer(&wal_root(outside.path()));
        let event = event(0);
        writer.append(&event).unwrap();
        let manifest = BackupManifest {
            wal: writer.seal().unwrap(),
            access: ProductPolicy {
                source: event.source,
                product: event.product,
                license: event.license,
                display_live: false,
                record_local: true,
                derive_non_display: false,
                backup_personal_drive: true,
            },
        };
        let outside_product = writer.product_dir().to_owned();
        drop(writer);
        fs::write(
            outside_product.join("access.json"),
            serde_json::to_vec(&manifest.access).unwrap(),
        )
        .unwrap();
        let target = tempfile::tempdir().unwrap();
        let relative = &manifest.wal.segments[0].path;
        let inside = wal_root(target.path()).join(relative);
        let destination = inside.parent().unwrap();
        fs::create_dir_all(destination).unwrap();
        fs::copy(wal_root(outside.path()).join(relative), &inside).unwrap();
        for name in ["writer.lock", CHECKPOINT, "access.json"] {
            let local = destination.join(name);
            symlink(outside_product.join(name), &local).unwrap();
            let error = restore_backup(target.path(), &manifest).unwrap_err();
            assert!(
                error.to_string().starts_with("opening WAL restore"),
                "{error:#}"
            );
            fs::remove_file(local).unwrap();
            assert!(!destination.join(CHECKPOINT).exists());
        }
        restore_backup(target.path(), &manifest).unwrap();
        assert!(destination.join("access.json").is_file());
    }

    #[test]
    #[cfg(unix)]
    fn sigkill_replays_acknowledged_and_discards_unconfirmed() {
        use std::os::unix::process::ExitStatusExt;

        const CHILD_ROOT: &str = "FIN32_WAL_SIGKILL_TEST_CHILD_ROOT";
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let root = PathBuf::from(root);
            let mut writer = writer(&root);
            writer.append(&event(0)).unwrap();
            writer.append(&event(1)).unwrap();
            assert_eq!(writer.flush().unwrap(), 2);
            writer.append(&event(2)).unwrap();
            fs::write(root.join(".kill-ready"), b"2").unwrap();
            fs::rename(root.join(".kill-ready"), root.join("kill-ready")).unwrap();
            loop {
                thread::park();
            }
        }
        let root = tempfile::tempdir().unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "market_wal::tests::sigkill_replays_acknowledged_and_discards_unconfirmed",
            ])
            .env(CHILD_ROOT, root.path())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !root.path().join("kill-ready").exists() && Instant::now() < deadline {
            assert!(child.try_wait().unwrap().is_none());
            thread::sleep(Duration::from_millis(10));
        }
        child.kill().unwrap();
        assert_eq!(child.wait().unwrap().signal(), Some(9));
        assert_eq!(fs::read(root.path().join("kill-ready")).unwrap(), b"2");

        let mut recovered = writer(root.path());
        assert_eq!(recovered.durable_position(), 2);
        let rows = reader(root.path()).read_after(0, 10).unwrap();
        assert_eq!(
            rows.iter().map(|row| &row.event).collect::<Vec<_>>(),
            [&event(0), &event(1)]
        );
        assert_eq!(recovered.append(&event(2)).unwrap(), 3);
        assert_eq!(recovered.flush().unwrap(), 3);
    }
}
