//! Optional, rebuildable offsets for independent replay processes. A miss
//! (including a concurrent append or an interrupted cache write) always
//! falls back to the normal segment scan.

use std::{
    fs::File,
    os::unix::fs::{FileExt, MetadataExt},
};

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};

use super::{FRAME_HEADER, FRAME_POSITION, MAGIC, SegmentRange, WalDirectory, segment_id};

pub(super) const STRIDE: u64 = 128;
const HEADER: usize = 32;
const ENTRY: usize = 16;

fn name(first: u64) -> String {
    format!("{}.seek", segment_id(first))
}

// The header authenticates all offset pairs against this exact file and
// committed range. Cloning the running hash keeps flush work incremental.
fn checksum(mut hash: Sha256, file: &File, range: SegmentRange<'_>) -> Result<[u8; HEADER]> {
    let meta = file.metadata()?;
    ensure!(meta.len() == range.bytes, "WAL segment changed");
    for field in [
        STRIDE,
        range.first,
        range.last,
        range.bytes,
        meta.dev(),
        meta.ino(),
        meta.ctime() as u64,
        meta.ctime_nsec() as u64,
    ] {
        hash.update(field.to_le_bytes());
    }
    Ok(hash.finalize().into())
}

#[derive(Default)]
pub(super) struct SeekIndex {
    entries: Vec<u8>,
    hash: Sha256,
    published: usize,
}

impl SeekIndex {
    pub(super) fn record(&mut self, count: u64, offset: u64, generation: u64) {
        if count.is_multiple_of(STRIDE) {
            for field in [offset, generation] {
                self.entries.extend_from_slice(&field.to_le_bytes());
                self.hash.update(field.to_le_bytes());
            }
        }
    }

    pub(super) fn publish(&mut self, dir: &WalDirectory, file: &File, range: SegmentRange<'_>) {
        if self.entries.is_empty() {
            return;
        }
        let write = || -> Result<()> {
            let header = checksum(self.hash.clone(), file, range)?;
            let cache = dir.open_cache(&name(range.first))?;
            let len = cache.metadata()?.len();
            let size = (HEADER + self.entries.len()) as u64;
            if self.published == 0 && len == size {
                // Reopening a writer verifies every old segment. Reuse the
                // offsets if they still match the fully verified records.
                let mut old = vec![0; size as usize];
                cache.read_exact_at(&mut old, 0)?;
                if old[..HEADER] == header && old[HEADER..] == self.entries {
                    return Ok(());
                }
            }
            let start = if len == (HEADER + self.published) as u64 {
                self.published
            } else {
                0
            };
            cache.write_all_at(&self.entries[start..], (HEADER + start) as u64)?;
            if len > size {
                cache.set_len(size)?;
            }
            cache.write_all_at(&header, 0)?;
            Ok(())
        };
        match write() {
            Ok(()) => self.published = self.entries.len(),
            Err(error) => {
                self.published = 0;
                tracing::debug!(%error, "WAL seek cache unavailable");
            }
        }
    }
}

/// A single, verified snapshot of all offsets for an open segment. Never
/// combine entries from different checkpoint publications in the same read.
pub(super) struct VerifiedOffsets(Vec<u8>);

impl VerifiedOffsets {
    pub(super) fn load(dir: &WalDirectory, file: &File, range: SegmentRange<'_>) -> Result<Self> {
        let cache = dir
            .open_optional(&name(range.first))?
            .context("no seek cache")?;
        let count = range.last - range.first + 1;
        ensure!(
            count <= range.bytes / (FRAME_HEADER + FRAME_POSITION + 1) as u64,
            "invalid WAL record count"
        );
        let size = HEADER + (count / STRIDE) as usize * ENTRY;
        ensure!(
            cache.metadata()?.len() == size as u64,
            "stale WAL seek cache"
        );
        let mut bytes = vec![0; size];
        cache.read_exact_at(&mut bytes, 0)?;
        let (header, entries) = bytes.split_at(HEADER);
        ensure!(
            checksum(Sha256::new_with_prefix(entries), file, range)? == header,
            "invalid WAL seek cache"
        );
        Ok(Self(bytes))
    }

    pub(super) fn lookup(&self, range: SegmentRange<'_>, block: u64) -> Result<(u64, u64)> {
        let entry = self.0[HEADER..]
            .chunks_exact(ENTRY)
            .nth(block.checked_sub(1).context("invalid WAL offset block")? as usize)
            .context("missing WAL offset")?;
        let offset = u64::from_le_bytes(entry[..8].try_into().unwrap());
        let generation = u64::from_le_bytes(entry[8..].try_into().unwrap());
        ensure!(
            offset > MAGIC.len() as u64 && offset < range.bytes && generation > 0,
            "invalid WAL offset"
        );
        Ok((offset, generation))
    }
}
