//! Streaming writes: an archive's data, one entry at a time.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::entry::Entry;
use crate::error::{Error, Result};
use crate::format::ArchiveMetadata;
use crate::format::custom::{CustomBlobs, CustomData, CustomWriter, OffsetPatch};
use crate::types::{Blob, Format, ObjectType};

/// Writes an archive one entry at a time.
///
/// [`Dump::save`](crate::Dump::save) needs all of an archive's data in
/// memory. `ArchiveWriter` writes the TOC first, then takes each entry's
/// data as it comes, so it can write archives of any size, also to a
/// [`Write`] that cannot seek, such as a pipe.
///
/// The TOC in `metadata` says which entries have data: an entry gets data
/// when [`Entry::has_data`](crate::Entry::has_data) is true. Write the data
/// of each of these entries once, and the data of no other entry. For
/// [`seekable`](ArchiveWriter::seekable) and
/// [`create`](ArchiveWriter::create) output, the data can come in any
/// order. For [`new`](ArchiveWriter::new) output, write the data in TOC
/// order, as pg_dump does: pg_restore cannot go back on an input that it
/// cannot seek, such as a pipe.
///
/// ```no_run
/// use libpgdump::{ArchiveReader, ArchiveWriter, DataKind, Format};
///
/// // Convert a tar archive to the custom format, one entry at a time.
/// let mut reader = ArchiveReader::open("dump.tar")?;
/// let mut writer = ArchiveWriter::create("dump.custom", Format::Custom, reader.metadata())?;
/// while let Some(item) = reader.next_data()? {
///     match item.kind {
///         DataKind::Table(mut data) => {
///             let mut out = writer.table_data(item.entry.dump_id)?;
///             std::io::copy(&mut data, &mut out)?;
///             out.finish()?;
///         }
///         DataKind::Blobs(mut blobs) => {
///             let mut out = writer.blobs(item.entry.dump_id)?;
///             while let Some((oid, mut data)) = blobs.next_blob()? {
///                 out.add(oid, &mut data)?;
///             }
///             out.finish()?;
///         }
///     }
/// }
/// writer.finish()?;
/// # Ok::<(), libpgdump::Error>(())
/// ```
pub struct ArchiveWriter<W: Write = File> {
    inner: CustomWriter<BufWriter<W>>,
    /// What each TOC entry still expects.
    toc: BTreeMap<i32, Expect>,
    /// The entry whose data writer is not finished yet.
    open: Option<i32>,
    /// Sets the data offsets in the TOC, when the output can seek.
    set_offsets: Option<SetOffsets<W>>,
    /// For [`create`](ArchiveWriter::create): the temporary file to rename.
    tmp: Option<TmpFile>,
}

/// What a TOC entry expects from the writer.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Expect {
    NoData,
    Table,
    Blobs,
    Written,
}

/// Writes the data offsets into a TOC that was already written.
type SetOffsets<W> = fn(&mut W, &[OffsetPatch]) -> std::io::Result<()>;

/// The data of one TABLE DATA (or similar) entry.
///
/// Write the data, usually COPY text, then call
/// [`finish`](DataWriter::finish).
pub struct DataWriter<'a> {
    data: CustomData<'a>,
    open: &'a mut Option<i32>,
    /// A write failed, so the output can hold part of a chunk.
    failed: bool,
}

impl DataWriter<'_> {
    /// End the entry's data.
    ///
    /// This is an error after a write or flush failed: then the data is
    /// not complete, and the archive cannot be finished.
    pub fn finish(self) -> Result<()> {
        if self.failed {
            return Err(failed_error(*self.open));
        }
        self.data.finish()?;
        *self.open = None;
        Ok(())
    }
}

impl Write for DataWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.failed {
            return Err(std::io::Error::other(failed_error(*self.open)));
        }
        let result = self.data.write(buf);
        self.failed = result.is_err();
        result
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if self.failed {
            return Err(std::io::Error::other(failed_error(*self.open)));
        }
        let result = self.data.flush();
        self.failed = result.is_err();
        result
    }
}

/// The error for a data writer after a write failed.
fn failed_error(dump_id: Option<i32>) -> Error {
    Error::DataIntegrity(format!(
        "dump_id {}: an earlier write of its data failed",
        dump_id.unwrap_or_default()
    ))
}

/// The large objects of one BLOBS entry.
///
/// Add each large object, then call [`finish`](BlobWriter::finish).
pub struct BlobWriter<'a> {
    blobs: CustomBlobs<'a>,
    open: &'a mut Option<i32>,
    /// A large object was not written completely.
    failed: bool,
}

impl BlobWriter<'_> {
    /// Write one large object, with the data that `data` reads.
    ///
    /// When this fails after it started to write, the writer cannot be
    /// used again, and the archive cannot be finished.
    pub fn add<R: Read>(&mut self, oid: i32, data: &mut R) -> Result<()> {
        if self.failed {
            return Err(failed_error(*self.open));
        }
        let result = self.blobs.add(oid, data);
        // OID 0 is rejected before anything is written.
        self.failed = result.is_err() && oid != 0;
        result
    }

    /// End the entry's large objects.
    pub fn finish(self) -> Result<()> {
        if self.failed {
            return Err(failed_error(*self.open));
        }
        self.blobs.finish()?;
        *self.open = None;
        Ok(())
    }
}

impl ArchiveWriter<File> {
    /// Create an archive file at `path`, and write its header and TOC.
    ///
    /// The archive is written to a temporary file, which
    /// [`finish`](ArchiveWriter::finish) renames to `path`. If the writer is
    /// dropped before `finish` completes, the temporary file is removed and
    /// `path` does not change.
    pub fn create<P: AsRef<Path>>(
        path: P,
        format: Format,
        metadata: &ArchiveMetadata,
    ) -> Result<Self> {
        let path = path.as_ref();
        // Add ".tmp" to the full file name, so that the temporary path is
        // never the same as `path`, also when `path` ends in ".tmp".
        let mut tmp_name = path.as_os_str().to_owned();
        tmp_name.push(".tmp");
        let tmp_path = PathBuf::from(tmp_name);
        let file = File::create(&tmp_path)?;
        let tmp = TmpFile {
            sync: file.try_clone()?,
            tmp: Some(tmp_path),
            path: path.to_path_buf(),
        };
        let mut writer = Self::seekable(file, format, metadata)?;
        writer.tmp = Some(tmp);
        Ok(writer)
    }
}

impl<W: Write + Seek> ArchiveWriter<W> {
    /// Write an archive to `out`, which can seek. As pg_dump does for a
    /// file, [`finish`](ArchiveWriter::finish) goes back to set each data
    /// offset in the TOC, so that readers can seek to the data.
    pub fn seekable(mut out: W, format: Format, metadata: &ArchiveMetadata) -> Result<Self> {
        let start = out.stream_position()?;
        let mut writer = Self::open(out, start, format, metadata)?;
        writer.set_offsets = Some(set_offsets::<W>);
        Ok(writer)
    }
}

impl<W: Write> ArchiveWriter<W> {
    /// Write an archive to `out`, for example a pipe, and write its header
    /// and TOC. As pg_dump does when it writes to a pipe, the TOC has no
    /// data offsets, so readers must read the data in order.
    pub fn new(out: W, format: Format, metadata: &ArchiveMetadata) -> Result<Self> {
        Self::open(out, 0, format, metadata)
    }

    fn open(out: W, start: u64, format: Format, metadata: &ArchiveMetadata) -> Result<Self> {
        if format != Format::Custom {
            return Err(Error::UnsupportedFormat(format as u8));
        }
        let toc = (metadata.entries.iter())
            .map(|e| {
                let expect = match (e.has_data(), e.desc == ObjectType::Blobs) {
                    (false, _) => Expect::NoData,
                    (true, false) => Expect::Table,
                    (true, true) => Expect::Blobs,
                };
                (e.dump_id, expect)
            })
            .collect();
        Ok(Self {
            inner: CustomWriter::new(BufWriter::new(out), start, metadata)?,
            toc,
            open: None,
            set_offsets: None,
            tmp: None,
        })
    }

    /// Start the data of the TABLE DATA (or similar) entry `dump_id`.
    pub fn table_data(&mut self, dump_id: i32) -> Result<DataWriter<'_>> {
        self.start(dump_id, Expect::Table)?;
        Ok(DataWriter {
            data: self.inner.table_data(dump_id)?,
            open: &mut self.open,
            failed: false,
        })
    }

    /// Start the large objects of the BLOBS entry `dump_id`.
    pub fn blobs(&mut self, dump_id: i32) -> Result<BlobWriter<'_>> {
        self.start(dump_id, Expect::Blobs)?;
        Ok(BlobWriter {
            blobs: self.inner.blobs(dump_id)?,
            open: &mut self.open,
            failed: false,
        })
    }

    /// Check that the TOC expects this data now, and mark it written.
    fn start(&mut self, dump_id: i32, kind: Expect) -> Result<()> {
        self.check_finished()?;
        let expect = self
            .toc
            .get_mut(&dump_id)
            .ok_or(Error::InvalidDumpId(dump_id))?;
        let problem = match *expect {
            Expect::NoData => "the TOC says it has no data",
            Expect::Written => "its data was already written",
            e if e != kind => "the data is not of the kind its TOC entry has",
            _ => {
                *expect = Expect::Written;
                self.open = Some(dump_id);
                return Ok(());
            }
        };
        Err(Error::DataIntegrity(format!(
            "dump_id {dump_id}: {problem}"
        )))
    }

    fn check_finished(&self) -> Result<()> {
        match self.open {
            Some(id) => Err(Error::DataIntegrity(format!(
                "the data writer for dump_id {id} was not finished"
            ))),
            None => Ok(()),
        }
    }

    /// End the archive, and return the output.
    ///
    /// This is an error when an entry that the TOC says has data did not
    /// get it, or when the last data writer was not finished.
    pub fn finish(self) -> Result<W> {
        self.check_finished()?;
        if let Some((id, _)) =
            (self.toc.iter()).find(|(_, e)| matches!(e, Expect::Table | Expect::Blobs))
        {
            return Err(Error::DataIntegrity(format!(
                "no data was written for dump_id {id}"
            )));
        }
        let (out, offsets) = self.inner.finish()?;
        let mut out = out.into_inner().map_err(|e| Error::Io(e.into_error()))?;
        if let Some(set_offsets) = self.set_offsets {
            set_offsets(&mut out, &offsets)?;
        }
        if let Some(tmp) = self.tmp {
            tmp.commit()?;
        }
        Ok(out)
    }
}

/// Write the data of each entry in `entries`, in order, from in-memory
/// maps, and finish the archive.
pub(crate) fn write_entries<W: Write>(
    mut writer: ArchiveWriter<W>,
    entries: &[Entry],
    data: &HashMap<i32, Vec<u8>>,
    blobs: &HashMap<i32, Vec<Blob>>,
) -> Result<W> {
    for entry in entries {
        if let Some(list) = blobs.get(&entry.dump_id) {
            let mut out = writer.blobs(entry.dump_id)?;
            for blob in list {
                out.add(blob.oid, &mut blob.data.as_slice())?;
            }
            out.finish()?;
        } else if let Some(bytes) = data.get(&entry.dump_id) {
            let mut out = writer.table_data(entry.dump_id)?;
            out.write_all(bytes)?;
            out.finish()?;
        }
    }
    writer.finish()
}

/// Write each offset at its position, then go back to the end.
fn set_offsets<W: Write + Seek>(out: &mut W, offsets: &[OffsetPatch]) -> std::io::Result<()> {
    for (pos, bytes) in offsets {
        out.seek(SeekFrom::Start(*pos))?;
        out.write_all(bytes)?;
    }
    out.seek(SeekFrom::End(0))?;
    out.flush()
}

/// A temporary file that is renamed on commit and removed otherwise.
struct TmpFile {
    /// A handle to the same file, to sync it.
    sync: File,
    /// The temporary path. A successful commit sets it to `None`.
    tmp: Option<PathBuf>,
    path: PathBuf,
}

impl TmpFile {
    fn commit(mut self) -> Result<()> {
        self.sync.sync_all()?;
        if let Some(tmp) = &self.tmp {
            std::fs::rename(tmp, &self.path)?;
        }
        // The rename is complete, so drop must not remove a file.
        self.tmp = None;
        Ok(())
    }
}

impl Drop for TmpFile {
    fn drop(&mut self) {
        // Only when commit did not run or failed.
        if let Some(tmp) = &self.tmp {
            let _ = std::fs::remove_file(tmp);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;
    use crate::reader::ArchiveReader;
    use crate::types::ObjectType;

    /// A TOC with a TABLE DATA entry (`table`) and a BLOBS entry (`blobs`),
    /// both with data, and an entry with no data (`none`).
    fn toc() -> (ArchiveMetadata, i32, i32, i32) {
        let mut dump = crate::new("db", "UTF8", "17.0").unwrap();
        let none = dump.entries()[0].dump_id;
        let table = dump
            .add_entry(
                ObjectType::TableData,
                Some("public"),
                Some("t"),
                None,
                None,
                None,
                None,
                &[],
            )
            .unwrap();
        dump.set_entry_data(table, b"1\n".to_vec()).unwrap();
        dump.add_blob(100, b"blob".to_vec()).unwrap();
        let blobs = dump
            .entries()
            .iter()
            .find(|e| e.desc == ObjectType::Blobs)
            .unwrap()
            .dump_id;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        dump.save(tmp.path()).unwrap();
        let metadata = ArchiveReader::open(tmp.path()).unwrap().into_metadata();
        (metadata, table, blobs, none)
    }

    fn writer(toc: &ArchiveMetadata) -> ArchiveWriter<Vec<u8>> {
        ArchiveWriter::new(Vec::new(), Format::Custom, toc).unwrap()
    }

    #[test]
    fn test_writer_rejects_data_that_does_not_match_the_toc() {
        let (toc, table, blobs, none) = toc();
        let is_integrity = |r: Result<_>| matches!(r, Err(Error::DataIntegrity(_)));

        assert!(is_integrity(writer(&toc).table_data(none).map(drop)));
        assert!(is_integrity(writer(&toc).table_data(blobs).map(drop)));
        assert!(is_integrity(writer(&toc).blobs(table).map(drop)));
        assert!(matches!(
            writer(&toc).table_data(999).map(drop),
            Err(Error::InvalidDumpId(999))
        ));

        // The same entry twice.
        let mut w = writer(&toc);
        w.table_data(table).unwrap().finish().unwrap();
        assert!(is_integrity(w.table_data(table).map(drop)));

        // A data writer that was not finished.
        let mut w = writer(&toc);
        drop(w.table_data(table).unwrap());
        assert!(is_integrity(w.blobs(blobs).map(drop)));

        // An entry with data that did not get it.
        let mut w = writer(&toc);
        w.table_data(table).unwrap().finish().unwrap();
        assert!(is_integrity(w.finish().map(drop)));
    }

    #[test]
    fn test_writer_round_trip_to_a_pipe_and_a_seekable_output() {
        let (toc, table, blobs, _) = toc();
        let write = |mut w: ArchiveWriter<_>| {
            let mut out = w.table_data(table).unwrap();
            out.write_all(b"1\tAlice\n").unwrap();
            out.finish().unwrap();
            let mut out = w.blobs(blobs).unwrap();
            out.add(100, &mut &b"one"[..]).unwrap();
            out.add(200, &mut &b""[..]).unwrap();
            out.finish().unwrap();
            w.finish().unwrap()
        };
        let piped =
            write(ArchiveWriter::new(Cursor::new(Vec::new()), Format::Custom, &toc).unwrap());
        let seekable =
            write(ArchiveWriter::seekable(Cursor::new(Vec::new()), Format::Custom, &toc).unwrap());

        for (bytes, state) in [
            (piped.into_inner(), crate::types::OffsetState::NotSet),
            (seekable.into_inner(), crate::types::OffsetState::Set),
        ] {
            let archive = ArchiveReader::from_reader(bytes.as_slice())
                .unwrap()
                .read_all()
                .unwrap();
            let entry = archive.entries.iter().find(|e| e.dump_id == table).unwrap();
            assert_eq!(entry.data_state, state);
            assert_eq!(archive.data[&table], b"1\tAlice\n");
            let blobs: Vec<_> = archive.blobs[&blobs]
                .iter()
                .map(|b| (b.oid, b.data.as_slice()))
                .collect();
            assert_eq!(blobs, [(100, &b"one"[..]), (200, &b""[..])]);
        }
    }

    #[test]
    fn test_custom_reader_reads_blobs_after_an_empty_lz4_blob() {
        let (mut toc, table, blobs, _) = toc();
        toc.header.compression = crate::types::CompressionAlgorithm::Lz4;
        let mut w = ArchiveWriter::seekable(Cursor::new(Vec::new()), Format::Custom, &toc).unwrap();
        w.table_data(table).unwrap().finish().unwrap();
        let mut out = w.blobs(blobs).unwrap();
        out.add(100, &mut &b""[..]).unwrap();
        out.add(200, &mut &b"two"[..]).unwrap();
        out.finish().unwrap();
        let mut bytes = w.finish().unwrap();
        bytes.set_position(0);

        let mut reader = crate::format::custom::CustomReader::open(bytes).unwrap();
        let Some(crate::format::custom::EntryData::Blobs(read)) =
            reader.read_entry_data(blobs).unwrap()
        else {
            panic!("expected blobs");
        };
        let read: Vec<_> = read.iter().map(|b| (b.oid, b.data.as_slice())).collect();
        assert_eq!(read, [(100, &b""[..]), (200, &b"two"[..])]);
    }

    #[test]
    fn test_data_writers_fail_after_a_failed_write() {
        /// An output that takes no bytes.
        struct Broken;
        impl Write for Broken {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("broken"))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        /// An input that gives an error.
        struct BadInput;
        impl Read for BadInput {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("bad input"))
            }
        }
        let is_integrity = |r: Result<()>| matches!(r, Err(Error::DataIntegrity(_)));
        let (toc, table, blobs, _) = toc();

        // The TOC stays in the BufWriter, so only the flush fails.
        let mut w = ArchiveWriter::new(Broken, Format::Custom, &toc).unwrap();
        let mut out = w.table_data(table).unwrap();
        out.write_all(b"1\n").unwrap();
        assert!(out.flush().is_err());
        assert!(out.write_all(b"2\n").is_err());
        assert!(is_integrity(out.finish()));
        assert!(w.finish().is_err());

        let mut w = writer(&toc);
        let mut out = w.blobs(blobs).unwrap();
        // OID 0 is rejected before output starts, so the writer stays usable.
        assert!(out.add(0, &mut &b"x"[..]).is_err());
        out.add(100, &mut &b"one"[..]).unwrap();
        assert!(out.add(200, &mut BadInput).is_err());
        assert!(is_integrity(out.add(300, &mut &b"x"[..])));
        assert!(is_integrity(out.finish()));
        assert!(w.finish().is_err());
    }

    #[test]
    fn test_create_leaves_no_file_when_not_finished() {
        let (toc, _, _, _) = toc();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.dump");
        drop(ArchiveWriter::create(&path, Format::Custom, &toc).unwrap());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn test_create_keeps_a_destination_that_ends_in_tmp() {
        let (toc, table, blobs, _) = toc();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("backup.tmp");
        let mut w = ArchiveWriter::create(&path, Format::Custom, &toc).unwrap();
        let mut out = w.table_data(table).unwrap();
        out.write_all(b"1\n").unwrap();
        out.finish().unwrap();
        let mut out = w.blobs(blobs).unwrap();
        out.add(100, &mut &b"blob"[..]).unwrap();
        out.finish().unwrap();
        w.finish().unwrap();

        assert!(path.exists());
        let archive = ArchiveReader::open(&path).unwrap().read_all().unwrap();
        assert_eq!(archive.data[&table], b"1\n");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
