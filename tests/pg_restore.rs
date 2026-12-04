//! Tests that archives written by libpgdump are readable by pg_restore.
//!
//! These tests need the `pg_restore` binary on PATH. The ones driven by
//! `build/data` also need the fixtures created by `just bootstrap`; they skip
//! when either is missing.

mod common;
use common::{copy_archive, data_path, fixture_path};

use std::path::{Path, PathBuf};
use std::process::Command;

use libpgdump::{ArchiveReader, ArchiveWriter, CompressionAlgorithm, Format};

/// Run pg_restore with the given arguments, or `None` if pg_restore is missing.
fn pg_restore(args: &[&str]) -> Option<std::process::Output> {
    match Command::new("pg_restore").args(args).output() {
        Ok(output) => Some(output),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => panic!("failed to run pg_restore: {err}"),
    }
}

/// The major version of the pg_restore on PATH, or `None` if it is missing.
fn pg_restore_major_version() -> Option<u32> {
    let output = pg_restore(&["--version"])?;
    let text = String::from_utf8_lossy(&output.stdout);
    // "pg_restore (PostgreSQL) 16.4 (Debian 16.4-1.pgdg120+1)"
    let version = text.split_whitespace().nth(2)?;
    version.split(['.', 'a', 'b', 'r']).next()?.parse().ok()
}

/// The compression algorithms the pg_restore on PATH can actually read.
///
/// lz4 and zstd arrived in PostgreSQL 16, together with archive version 1.15,
/// which carries the compression-algorithm byte they need. Older pg_restore
/// rejects such an archive outright with "unsupported version (1.15)", so
/// there is nothing to assert for them before 16.
fn restorable_compression() -> Vec<CompressionAlgorithm> {
    let mut algorithms = vec![CompressionAlgorithm::Gzip];
    match pg_restore_major_version() {
        Some(major) if major >= 16 => {
            algorithms.push(CompressionAlgorithm::Lz4);
            algorithms.push(CompressionAlgorithm::Zstd);
        }
        Some(major) => eprintln!("skipping lz4 and zstd: pg_restore {major} cannot read them"),
        None => eprintln!("skipping: pg_restore not found"),
    }
    algorithms
}

/// Assert that pg_restore can read the whole archive, TOC and data alike.
///
/// `pg_restore -l` only parses the TOC, so this converts to SQL instead to
/// force every data member to be read.
fn assert_readable(path: &Path) {
    let path = path.to_string_lossy().to_string();
    let Some(output) = pg_restore(&["-f", "-", &path]) else {
        eprintln!("skipping: pg_restore not found");
        return;
    };
    assert!(
        output.status.success(),
        "pg_restore failed for {path}: status {}, stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Load `source`, save it in `format` and `compression`, and check pg_restore
/// can read the result.
fn round_trip_through_pg_restore(
    source: &Path,
    format: Format,
    compression: CompressionAlgorithm,
    out_name: &str,
) {
    let mut dump = libpgdump::load(source).expect("failed to load dump");
    dump.set_format(format);
    dump.set_compression(compression);

    let tmp = tempfile::TempDir::new().expect("failed to create temp dir");
    let out_path = tmp.path().join(out_name);
    dump.save(&out_path).expect("failed to save dump");

    assert_readable(&out_path);
}

/// Resolve a generated fixture, or `None` when `just bootstrap` has not run.
fn bootstrap_fixture(name: &str) -> Option<PathBuf> {
    let path = fixture_path(name);
    if path.is_none() {
        eprintln!("skipping: fixture {name} not found, run `just bootstrap`");
    }
    path
}

#[test]
fn test_pg_restore_reads_custom() {
    let Some(path) = bootstrap_fixture("dump.not-compressed") else {
        return;
    };
    round_trip_through_pg_restore(
        &path,
        Format::Custom,
        CompressionAlgorithm::None,
        "out.dump",
    );
}

/// Regression test: the directory writer used to store a NULL filename for
/// entries without a data file, which crashes pg_restore's `_ReadExtraToc`.
#[test]
fn test_pg_restore_reads_directory() {
    let Some(path) = bootstrap_fixture("dump.directory") else {
        return;
    };
    round_trip_through_pg_restore(
        &path,
        Format::Directory,
        CompressionAlgorithm::None,
        "out.dir",
    );
}

/// Regression test: tar members used to be written in filename order, which
/// pg_restore rejects when it does not match the TOC order.
#[test]
fn test_pg_restore_reads_tar() {
    let Some(path) = bootstrap_fixture("dump.directory") else {
        return;
    };
    round_trip_through_pg_restore(&path, Format::Tar, CompressionAlgorithm::None, "out.tar");
}

#[test]
fn test_pg_restore_reads_compressed_custom() {
    let Some(path) = bootstrap_fixture("dump.not-compressed") else {
        return;
    };
    for compression in restorable_compression() {
        round_trip_through_pg_restore(&path, Format::Custom, compression, "out.dump");
    }
}

#[test]
fn test_pg_restore_reads_compressed_directory() {
    let Some(path) = bootstrap_fixture("dump.directory") else {
        return;
    };
    for compression in restorable_compression() {
        round_trip_through_pg_restore(&path, Format::Directory, compression, "out.dir");
    }
}

/// Regression test: reading an empty string as NULL produced archives that
/// crash pg_restore before PostgreSQL 12. Modern pg_restore tolerates it, so
/// this only proves the rewritten archives stay readable; the fidelity itself
/// is checked in `legacy_archives.rs`.
#[test]
fn test_pg_restore_reads_legacy_archives() {
    for name in ["pg11-archive-1.13.dump", "pg13-archive-1.14.dump"] {
        for (format, out_name) in [
            (Format::Custom, "out.dump"),
            (Format::Directory, "out.dir"),
            (Format::Tar, "out.tar"),
        ] {
            round_trip_through_pg_restore(
                &data_path(name),
                format,
                CompressionAlgorithm::None,
                out_name,
            );
        }
    }
}

/// Regression test: compressing an archive older than 1.15 used to fail,
/// because those versions have no compression-algorithm byte. Unlike the
/// `bootstrap_fixture` cases, the source archive is checked in rather than
/// written by the local pg_dump, so the pre-1.15 path is exercised on every
/// matrix version instead of only where pg_dump happens to write 1.14.
#[test]
fn test_pg_restore_reads_compressed_legacy_archive() {
    for compression in restorable_compression() {
        for (format, out_name) in [(Format::Custom, "out.dump"), (Format::Directory, "out.dir")] {
            round_trip_through_pg_restore(
                &data_path("pg13-archive-1.14.dump"),
                format,
                compression,
                out_name,
            );
        }
    }
}

/// A custom archive streamed to output that cannot seek has no data
/// offsets, as `pg_dump -Fc | cat` writes. pg_restore must read it.
#[test]
fn test_pg_restore_reads_streamed_custom() {
    let Some(source) = bootstrap_fixture("dump.tar") else {
        return;
    };
    let reader = ArchiveReader::open(&source).unwrap();
    let metadata = reader.metadata().clone();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streamed.dump");
    let file = std::fs::File::create(&path).unwrap();
    copy_archive(
        reader,
        ArchiveWriter::new(file, Format::Custom, &metadata).unwrap(),
    );
    assert_readable(&path);
}

/// A directory archive written one entry at a time must restore, from a
/// tar source (whose TOC stores `<dump_id>.dat` for its BLOBS entry).
#[test]
fn test_pg_restore_reads_streamed_directory() {
    let Some(source) = bootstrap_fixture("dump.tar") else {
        return;
    };
    let reader = ArchiveReader::open(&source).unwrap();
    let metadata = reader.metadata().clone();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streamed");
    copy_archive(
        reader,
        ArchiveWriter::create(&path, Format::Directory, &metadata).unwrap(),
    );
    assert_readable(&path);
}

/// A tar archive streamed to a pipe must restore, from a custom source
/// with compressed data.
#[test]
fn test_pg_restore_reads_streamed_tar() {
    let Some(source) = bootstrap_fixture("dump.compressed") else {
        return;
    };
    let reader = ArchiveReader::open(&source).unwrap();
    let mut metadata = reader.metadata().clone();
    metadata.header.compression = CompressionAlgorithm::None;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streamed.tar");
    let file = std::fs::File::create(&path).unwrap();
    copy_archive(
        reader,
        ArchiveWriter::new(file, Format::Tar, &metadata).unwrap(),
    );
    assert_readable(&path);
}
