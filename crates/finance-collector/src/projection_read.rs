//! A projection reader keeps the selected directory open for the whole read.

use std::{
    fs::File,
    io::{self, ErrorKind},
    os::fd::{AsFd, AsRawFd},
    path::{Path, PathBuf},
};

use finance_market_protocol::Token;
use rustix::{
    fs::{AtFlags, FileType, statat},
    io::Errno,
};

use crate::market_wal::WalDirectory;

const INDEX: &str = "projection.sqlite3";

/// Pins one product's projection state across directory renames.
pub struct ProjectionDirectory {
    directory: WalDirectory,
}

fn projection_error(error: io::Error) -> io::Error {
    // O_DIRECTORY | O_NOFOLLOW reports ENOTDIR for linked directories on
    // Linux. Preserve real OS permission errors when mapping worktree checks.
    if matches!(
        error.kind(),
        ErrorKind::NotADirectory | ErrorKind::InvalidData
    ) || error.raw_os_error() == Some(Errno::LOOP.raw_os_error())
        || (error.kind() == ErrorKind::PermissionDenied && error.raw_os_error().is_none())
    {
        io::Error::new(ErrorKind::InvalidInput, error)
    } else {
        error
    }
}

impl ProjectionDirectory {
    /// Missing data roots and unpublished products are normal before projection.
    pub fn open(data_root: &Path, source: &Token, product: &Token) -> io::Result<Option<Self>> {
        let path = data_root
            .join("finance-state/market-projection")
            .join(source.as_str())
            .join(product.as_str());
        Ok(WalDirectory::open_outside_worktree(&path)
            .map_err(projection_error)?
            .map(|directory| Self { directory }))
    }

    fn regular_file(&self, name: &str) -> io::Result<bool> {
        // Closing another descriptor for a live SQLite database can release
        // this process's POSIX locks. Inspect the entry without opening it.
        match statat(&self.directory, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat)
                if FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile
                    && stat.st_nlink == 1 =>
            {
                Ok(true)
            }
            Ok(_) => Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("invalid projection file {name}"),
            )),
            Err(Errno::NOENT) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// Keep this object alive until the SQLite connection is closed. SQLite
    /// needs the database and its sidecars in the same directory.
    pub fn index_path(&self) -> io::Result<Option<PathBuf>> {
        if !self.regular_file(INDEX)? {
            return Ok(None);
        }
        for name in [
            "projection.sqlite3-journal",
            "projection.sqlite3-wal",
            "projection.sqlite3-shm",
        ] {
            self.regular_file(name)?;
        }
        let fd = self.directory.as_fd().as_raw_fd();
        Ok(Some(PathBuf::from(format!("/proc/self/fd/{fd}/{INDEX}"))))
    }

    pub(crate) fn watermark(&self) -> anyhow::Result<Option<File>> {
        self.directory
            .open_optional_snapshot("watermark.json")
            .map_err(|error| match error.downcast::<io::Error>() {
                Ok(cause) => projection_error(cause).into(),
                Err(error) => error,
            })
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::symlink};

    use super::*;

    const PRODUCT: &str = "finance-state/market-projection/fixture/trades";

    fn open(root: &Path) -> io::Result<Option<ProjectionDirectory>> {
        ProjectionDirectory::open(
            root,
            &"fixture".parse().unwrap(),
            &"trades".parse().unwrap(),
        )
    }

    #[test]
    fn missing_projection_is_not_created_by_readers() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("absent");
        assert!(open(&root).unwrap().is_none());
        assert!(!root.exists());
        let path = root.join(PRODUCT);
        fs::create_dir_all(&path).unwrap();
        let projection = open(&root).unwrap().unwrap();
        assert!(projection.index_path().unwrap().is_none());
        assert!(projection.watermark().unwrap().is_none());
        assert_eq!(fs::read_dir(path).unwrap().count(), 0);
    }

    #[test]
    fn index_sidecars_and_watermark_stay_with_the_opened_product_directory() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(PRODUCT);
        let held = root.path().join("held");
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join(INDEX), b"old").unwrap();
        fs::write(path.join("watermark.json"), br#"{"projected_through":"2"}"#).unwrap();
        let projection = open(root.path()).unwrap().unwrap();
        let index = projection.index_path().unwrap().unwrap();

        fs::rename(&path, &held).unwrap();
        fs::create_dir(&path).unwrap();
        fs::write(path.join(INDEX), b"new").unwrap();
        fs::write(path.join("watermark.json"), br#"{"projected_through":"3"}"#).unwrap();
        assert_eq!(fs::read(&index).unwrap(), b"old");
        assert_eq!(projection.index_path().unwrap().unwrap(), index);
        assert_eq!(
            io::read_to_string(projection.watermark().unwrap().unwrap()).unwrap(),
            r#"{"projected_through":"2"}"#
        );

        symlink(path.join(INDEX), held.join("projection.sqlite3-wal")).unwrap();
        assert_eq!(
            projection.index_path().unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        let newer = open(root.path()).unwrap().unwrap();
        assert_eq!(
            fs::read(newer.index_path().unwrap().unwrap()).unwrap(),
            b"new"
        );
        assert_eq!(
            io::read_to_string(newer.watermark().unwrap().unwrap()).unwrap(),
            r#"{"projected_through":"3"}"#
        );
    }

    #[test]
    fn projection_links_and_worktrees_are_invalid_input() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("original/data");
        let path = root.join(PRODUCT);
        fs::create_dir_all(&path).unwrap();
        symlink(root.parent().unwrap(), temp.path().join("alias")).unwrap();
        assert!(
            matches!(open(&temp.path().join("alias/data")), Err(e) if e.kind() == ErrorKind::InvalidInput)
        );

        let marker = root.parent().unwrap().join(".git");
        fs::create_dir(&marker).unwrap();
        fs::write(marker.join("HEAD"), b"ref: refs/heads/main").unwrap();
        assert!(matches!(open(&root), Err(e) if e.kind() == ErrorKind::InvalidInput));
        fs::remove_file(marker.join("HEAD")).unwrap();
        fs::write(path.join(".git"), b"gitdir: elsewhere").unwrap();
        assert!(matches!(open(&root), Err(e) if e.kind() == ErrorKind::InvalidInput));
        fs::remove_file(path.join(".git")).unwrap();

        let projection = open(&root).unwrap().unwrap();
        let other = temp.path().join("other");
        fs::write(&other, b"fixture").unwrap();
        for name in [
            INDEX,
            "projection.sqlite3-journal",
            "projection.sqlite3-wal",
            "projection.sqlite3-shm",
            "watermark.json",
        ] {
            let file = path.join(name);
            for hard_link in [false, true] {
                if hard_link {
                    fs::hard_link(&other, &file).unwrap();
                } else {
                    symlink(&other, &file).unwrap();
                }
                let error = if name == "watermark.json" {
                    projection
                        .watermark()
                        .unwrap_err()
                        .downcast::<io::Error>()
                        .unwrap()
                } else {
                    projection.index_path().unwrap_err()
                };
                assert_eq!(error.kind(), ErrorKind::InvalidInput, "{name}");
                fs::remove_file(&file).unwrap();
            }
            if name == INDEX {
                fs::write(&file, b"index").unwrap();
            }
        }
    }
}
