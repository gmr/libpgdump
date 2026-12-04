//! `ArchiveReader` against archives written by pg_dump.
//!
//! Each fixture is read in one pass and compared with the uncompressed
//! custom fixture as read by `CustomReader`, which seeks to each entry's
//! data offset and so does not share the streaming code path.

mod common;
use common::{copy_archive, fixture_path};

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, Cursor, Read};

use libpgdump::{
    ArchiveReader, ArchiveWriter, CompressionAlgorithm, CustomReader, DataKind, EntryData, Format,
};

type Blobs = Vec<(i32, Vec<u8>)>;

#[derive(Debug, Default, PartialEq)]
struct AllData {
    tables: HashMap<i32, Vec<u8>>,
    blobs: HashMap<i32, Blobs>,
}

fn stream<R: Read>(mut reader: ArchiveReader<R>) -> AllData {
    let mut all = AllData::default();
    while let Some(item) = reader.next_data().expect("next_data failed") {
        let dump_id = item.entry.dump_id;
        match item.kind {
            DataKind::Table(mut data) => {
                let mut buf = Vec::new();
                data.read_to_end(&mut buf).unwrap();
                all.tables.insert(dump_id, buf);
            }
            DataKind::Blobs(mut blobs) => {
                let mut list = Vec::new();
                while let Some((oid, mut data)) = blobs.next_blob().unwrap() {
                    let mut buf = Vec::new();
                    data.read_to_end(&mut buf).unwrap();
                    list.push((oid, buf));
                }
                all.blobs.insert(dump_id, list);
            }
        }
    }
    all
}

/// The data of dump.not-compressed, read entry by entry with seeks.
fn reference() -> Option<AllData> {
    let path = fixture_path("dump.not-compressed")?;
    let mut reader = CustomReader::open(BufReader::new(File::open(path).unwrap())).unwrap();
    let ids: Vec<i32> = reader.entries().iter().map(|e| e.dump_id).collect();
    let mut all = AllData::default();
    for id in ids {
        match reader.read_entry_data(id).unwrap() {
            Some(EntryData::Data(data)) => {
                all.tables.insert(id, data);
            }
            Some(EntryData::Blobs(blobs)) => {
                let list = blobs.into_iter().map(|b| (b.oid, b.data)).collect();
                all.blobs.insert(id, list);
            }
            None => {}
        }
    }
    Some(all)
}

#[test]
fn test_stream_matches_reference_for_every_format() {
    let Some(expected) = reference() else {
        eprintln!("Skipping: fixture not found. Run `just bootstrap` to generate.");
        return;
    };
    assert!(!expected.tables.is_empty() && !expected.blobs.is_empty());

    for name in [
        "dump.not-compressed",
        "dump.compressed",
        "dump.piped",
        "dump.lz4",
        "dump.zstd",
        "dump.directory",
        "dump.directory-compressed",
        "dump.directory-lz4",
        "dump.directory-zstd",
        "dump.tar",
    ] {
        let Some(path) = fixture_path(name) else {
            eprintln!("Skipping {name}: fixture not found.");
            continue;
        };
        let reader = ArchiveReader::open(&path).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert!(
            stream(reader) == expected,
            "{name} data differs from reference"
        );
    }
}

#[test]
fn test_stream_skips_unread_data() {
    let Some(path) = fixture_path("dump.tar") else {
        eprintln!("Skipping: fixture not found. Run `just bootstrap` to generate.");
        return;
    };
    let Some(expected) = reference() else {
        eprintln!("Skipping: reference fixture not found. Run `just bootstrap` to generate.");
        return;
    };

    // Read one byte of every table and nothing of the large objects; every
    // entry must still start where it should.
    let mut reader = ArchiveReader::open(&path).unwrap();
    let mut seen = 0;
    while let Some(item) = reader.next_data().unwrap() {
        if let DataKind::Table(mut data) = item.kind {
            let mut byte = [0u8; 1];
            let n = data.read(&mut byte).unwrap();
            let want = &expected.tables[&item.entry.dump_id];
            assert_eq!(n, want.len().min(1));
            assert_eq!(&byte[..n], &want[..n]);
        }
        seen += 1;
    }
    assert_eq!(seen, expected.tables.len() + expected.blobs.len());
}

#[test]
fn test_stream_copy_matches_reference() {
    let Some(expected) = reference() else {
        eprintln!("Skipping: fixture not found. Run `just bootstrap` to generate.");
        return;
    };
    for name in [
        "dump.compressed",
        "dump.zstd",
        "dump.directory-lz4",
        "dump.tar",
    ] {
        let Some(path) = fixture_path(name) else {
            eprintln!("Skipping {name}: fixture not found.");
            continue;
        };
        let open = || ArchiveReader::open(&path).unwrap();
        let metadata = open().into_metadata();

        // To a pipe, and to an output that can seek, as pg_dump writes.
        let mut piped = Vec::new();
        copy_archive(
            open(),
            ArchiveWriter::new(&mut piped, Format::Custom, &metadata).unwrap(),
        );
        let mut seekable = Cursor::new(Vec::new());
        copy_archive(
            open(),
            ArchiveWriter::seekable(&mut seekable, Format::Custom, &metadata).unwrap(),
        );
        let seekable = seekable.into_inner();
        for bytes in [piped, seekable] {
            let reader = ArchiveReader::from_reader(bytes.as_slice()).unwrap();
            assert!(stream(reader) == expected, "{name} copy differs");
        }

        // To a directory archive.
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        copy_archive(
            open(),
            ArchiveWriter::create(&out, Format::Directory, &metadata).unwrap(),
        );
        let reader = ArchiveReader::open(&out).unwrap();
        assert!(stream(reader) == expected, "{name} directory copy differs");

        // To a tar archive, through a pipe. Tar has no compression.
        let mut tar_metadata = metadata.clone();
        tar_metadata.header.compression = CompressionAlgorithm::None;
        let mut piped = Vec::new();
        copy_archive(
            open(),
            ArchiveWriter::new(&mut piped, Format::Tar, &tar_metadata).unwrap(),
        );
        let reader = ArchiveReader::from_reader(piped.as_slice()).unwrap();
        assert!(stream(reader) == expected, "{name} tar copy differs");
    }
}
