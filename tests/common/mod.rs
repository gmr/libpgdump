use std::path::{Path, PathBuf};

/// Return the path to a test fixture file, or `None` if it doesn't exist.
/// Run `just bootstrap` to generate fixture files.
#[allow(dead_code)]
pub fn fixture_path(name: &str) -> Option<PathBuf> {
    let path = Path::new("build/data").join(name);
    if path.exists() { Some(path) } else { None }
}

/// Return the path to a checked-in archive under `tests/data`.
///
/// These are committed rather than generated because the PostgreSQL versions
/// that wrote them are no longer part of the CI matrix.
#[allow(dead_code)]
pub fn data_path(name: &str) -> PathBuf {
    Path::new("tests/data").join(name)
}

/// Copy every entry's data from `reader` to `writer`, one entry at a time,
/// and finish the writer.
#[allow(dead_code)]
pub fn copy_archive<R: std::io::Read, W: std::io::Write>(
    mut reader: libpgdump::ArchiveReader<R>,
    mut writer: libpgdump::ArchiveWriter<W>,
) -> W {
    use libpgdump::DataKind;
    while let Some(item) = reader.next_data().unwrap() {
        match item.kind {
            DataKind::Table(mut data) => {
                let mut out = writer.table_data(item.entry.dump_id).unwrap();
                std::io::copy(&mut data, &mut out).unwrap();
                out.finish().unwrap();
            }
            DataKind::Blobs(mut blobs) => {
                let mut out = writer.blobs(item.entry.dump_id).unwrap();
                while let Some((oid, mut data)) = blobs.next_blob().unwrap() {
                    out.add(oid, &mut data).unwrap();
                }
                out.finish().unwrap();
            }
        }
    }
    writer.finish().unwrap()
}
