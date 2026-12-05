//! Streaming writes: an archive's data, one entry at a time.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::entry::Entry;
use crate::error::{Error, Result};
use crate::format::ArchiveMetadata;
use crate::format::custom::{CustomWriter, OffsetPatch};
use crate::format::directory::DirectoryWriter;
use crate::format::tar::TarWriter;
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
/// custom [`seekable`](ArchiveWriter::seekable) output and custom or
/// directory [`create`](ArchiveWriter::create) output, the data can come in
/// any order. For [`new`](ArchiveWriter::new) output and for the tar format,
/// write the data in TOC order, as pg_dump does: pg_restore cannot go back
/// on an input that it cannot seek, such as a pipe or a tar archive. Data
/// out of TOC order is then an error.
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
    sink: Sink<W>,
    /// Sets the data offsets in a custom archive's TOC, when the output can
    /// seek.
    set_offsets: Option<SetOffsets<W>>,
    /// For [`create`](ArchiveWriter::create): the temporary file to rename.
    tmp: Option<TmpFile>,
    /// Each TOC entry's position in the TOC, and what it still expects.
    toc: BTreeMap<i32, (usize, Expect)>,
    /// The data must come in TOC order: for a pipe, and for the tar format.
    ordered: bool,
    /// The first TOC position that can get data next, when `ordered`.
    next: usize,
    /// The entry whose data writer is not finished yet.
    open: Option<i32>,
}

/// The format-specific part of the writer.
enum Sink<W: Write> {
    Custom(CustomWriter<BufWriter<W>>),
    Directory(DirectoryWriter),
    Tar(TarWriter<BufWriter<W>>),
}

/// The data of one entry, in a format-specific writer.
pub(crate) trait DataSink: Write {
    /// End the entry's data.
    fn finish(self: Box<Self>) -> Result<()>;
}

/// The large objects of one entry, in a format-specific writer.
pub(crate) trait BlobSink {
    /// Write one large object. `oid` is not 0.
    fn add(&mut self, oid: i32, data: &mut dyn Read) -> Result<()>;
    /// End the entry's large objects.
    fn finish(self: Box<Self>) -> Result<()>;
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
    data: Box<dyn DataSink + 'a>,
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
    blobs: Box<dyn BlobSink + 'a>,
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
        if oid == 0 {
            return Err(Error::DataIntegrity(
                "large object OID 0 is not valid".into(),
            ));
        }
        let result = self.blobs.add(oid, data);
        self.failed = result.is_err();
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
    /// Create an archive at `path`, and write its header and TOC.
    ///
    /// A custom or tar archive is written to a temporary file, which
    /// [`finish`](ArchiveWriter::finish) renames to `path`. If the writer is
    /// dropped before `finish` completes, the temporary file is removed and
    /// `path` does not change.
    ///
    /// A directory archive is written into the directory `path`, which is
    /// made when it does not exist. Each entry's data goes into its own
    /// file, and `finish` writes `toc.dat`.
    pub fn create<P: AsRef<Path>>(
        path: P,
        format: Format,
        metadata: &ArchiveMetadata,
    ) -> Result<Self> {
        let path = path.as_ref();
        if format == Format::Directory {
            let sink = Sink::Directory(DirectoryWriter::create(path, metadata)?);
            return Ok(Self::with_sink(sink, metadata));
        }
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
    /// Write a custom archive to `out`, which can seek. As pg_dump does for
    /// a file, [`finish`](ArchiveWriter::finish) goes back to set each data
    /// offset in the TOC, so that readers can seek to the data.
    ///
    /// A tar archive has no offsets to set, so this is the same as
    /// [`new`](ArchiveWriter::new) for it.
    pub fn seekable(mut out: W, format: Format, metadata: &ArchiveMetadata) -> Result<Self> {
        if format == Format::Tar {
            return Self::new(out, format, metadata);
        }
        let start = out.stream_position()?;
        let mut writer = Self::custom(out, start, format, metadata)?;
        writer.set_offsets = Some(set_offsets_at::<W>);
        Ok(writer)
    }
}

impl<W: Write> ArchiveWriter<W> {
    /// Write a custom or tar archive to `out`, for example a pipe, and
    /// write its header and TOC. As pg_dump does when it writes to a pipe,
    /// a custom archive's TOC has no data offsets, so readers must read the
    /// data in order.
    ///
    /// A tar archive keeps each member's data in a temporary file until the
    /// member is complete, because a tar header holds the member's size.
    /// Its data must come in TOC order.
    ///
    /// A directory archive is not a single stream; use
    /// [`create`](ArchiveWriter::create) for it.
    pub fn new(out: W, format: Format, metadata: &ArchiveMetadata) -> Result<Self> {
        let mut writer = if format == Format::Tar {
            let sink = Sink::Tar(TarWriter::new(BufWriter::new(out), metadata)?);
            Self::with_sink(sink, metadata)
        } else {
            Self::custom(out, 0, format, metadata)?
        };
        writer.ordered = true;
        Ok(writer)
    }

    fn custom(out: W, start: u64, format: Format, metadata: &ArchiveMetadata) -> Result<Self> {
        if format != Format::Custom {
            return Err(Error::UnsupportedFormat(format as u8));
        }
        let sink = Sink::Custom(CustomWriter::new(BufWriter::new(out), start, metadata)?);
        Ok(Self::with_sink(sink, metadata))
    }

    fn with_sink(sink: Sink<W>, metadata: &ArchiveMetadata) -> Self {
        let toc = (metadata.entries.iter().enumerate())
            .map(|(i, e)| {
                let expect = match (e.has_data(), e.desc == ObjectType::Blobs) {
                    (false, _) => Expect::NoData,
                    (true, false) => Expect::Table,
                    (true, true) => Expect::Blobs,
                };
                (e.dump_id, (i, expect))
            })
            .collect();
        Self {
            sink,
            set_offsets: None,
            tmp: None,
            toc,
            ordered: false,
            next: 0,
            open: None,
        }
    }

    /// Start the data of the TABLE DATA (or similar) entry `dump_id`.
    pub fn table_data(&mut self, dump_id: i32) -> Result<DataWriter<'_>> {
        self.start(dump_id, Expect::Table)?;
        let data: Box<dyn DataSink> = match &mut self.sink {
            Sink::Custom(writer) => Box::new(writer.table_data(dump_id)?),
            Sink::Directory(writer) => Box::new(writer.table_data(dump_id)?),
            Sink::Tar(writer) => Box::new(writer.table_data(dump_id)?),
        };
        Ok(DataWriter {
            data,
            open: &mut self.open,
            failed: false,
        })
    }

    /// Start the large objects of the BLOBS entry `dump_id`.
    pub fn blobs(&mut self, dump_id: i32) -> Result<BlobWriter<'_>> {
        self.start(dump_id, Expect::Blobs)?;
        let blobs: Box<dyn BlobSink> = match &mut self.sink {
            Sink::Custom(writer) => Box::new(writer.blobs(dump_id)?),
            Sink::Directory(writer) => Box::new(writer.blobs(dump_id)?),
            Sink::Tar(writer) => Box::new(writer.blobs(dump_id)?),
        };
        Ok(BlobWriter {
            blobs,
            open: &mut self.open,
            failed: false,
        })
    }

    /// Check that the TOC expects this data now, and mark it written.
    fn start(&mut self, dump_id: i32, kind: Expect) -> Result<()> {
        self.check_finished()?;
        let (position, expect) = self
            .toc
            .get_mut(&dump_id)
            .ok_or(Error::InvalidDumpId(dump_id))?;
        let problem = match *expect {
            Expect::NoData => "the TOC says it has no data",
            Expect::Written => "its data was already written",
            e if e != kind => "the data is not of the kind its TOC entry has",
            _ if self.ordered && *position < self.next => {
                "this output needs the data in TOC order, and a later entry was already written"
            }
            _ => {
                *expect = Expect::Written;
                self.next = *position + 1;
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

    /// End the archive.
    ///
    /// This is an error when an entry that the TOC says has data did not
    /// get it, or when the last data writer was not finished.
    pub fn finish(self) -> Result<()> {
        self.check_finished()?;
        if let Some((id, _)) =
            (self.toc.iter()).find(|(_, (_, e))| matches!(e, Expect::Table | Expect::Blobs))
        {
            return Err(Error::DataIntegrity(format!(
                "no data was written for dump_id {id}"
            )));
        }
        match self.sink {
            Sink::Custom(writer) => {
                let (out, offsets) = writer.finish()?;
                let mut out = out.into_inner().map_err(|e| Error::Io(e.into_error()))?;
                if let Some(set_offsets) = self.set_offsets {
                    set_offsets(&mut out, &offsets)?;
                }
                out.flush()?;
            }
            Sink::Directory(writer) => writer.finish()?,
            Sink::Tar(writer) => {
                let out = writer.finish()?;
                out.into_inner()
                    .map_err(|e| Error::Io(e.into_error()))?
                    .flush()?;
            }
        }
        if let Some(tmp) = self.tmp {
            tmp.commit()?;
        }
        Ok(())
    }
}

/// Write the data of each entry in `entries`, in order, from in-memory
/// maps, and finish the archive.
pub(crate) fn write_entries<W: Write>(
    mut writer: ArchiveWriter<W>,
    entries: &[Entry],
    data: &HashMap<i32, Vec<u8>>,
    blobs: &HashMap<i32, Vec<Blob>>,
) -> Result<()> {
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

#[cfg(test)]
/// The TOC of `archive`, where an entry has data when the archive has
/// data for it.
pub(crate) fn toc_of(archive: &crate::types::ArchiveData) -> ArchiveMetadata {
    let mut entries = archive.entries.clone();
    for entry in &mut entries {
        let id = entry.dump_id;
        entry.had_dumper = archive.data.contains_key(&id) || archive.blobs.contains_key(&id);
        entry.data_state = if entry.had_dumper {
            crate::types::OffsetState::NotSet
        } else {
            crate::types::OffsetState::NoData
        };
    }
    ArchiveMetadata {
        header: archive.header.clone(),
        timestamp: archive.timestamp.clone(),
        dbname: archive.dbname.clone(),
        server_version: archive.server_version.clone(),
        dump_version: archive.dump_version.clone(),
        entries,
    }
}

/// Write each offset at its position, then go back to the end.
fn set_offsets_at<W: Write + Seek>(out: &mut W, offsets: &[OffsetPatch]) -> std::io::Result<()> {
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
        assert!(is_integrity(w.finish()));
    }

    /// Write the test data of `dump_id`, a table or the BLOBS entry.
    fn write_test_data<W: Write>(w: &mut ArchiveWriter<W>, dump_id: i32, table: i32) -> Result<()> {
        if dump_id == table {
            let mut out = w.table_data(dump_id)?;
            out.write_all(b"1\tAlice\n")?;
            out.finish()
        } else {
            let mut out = w.blobs(dump_id)?;
            out.add(100, &mut &b"one"[..])?;
            out.add(200, &mut &b""[..])?;
            out.finish()
        }
    }

    #[test]
    fn test_pipe_and_tar_outputs_need_toc_order() {
        let (mut toc, table, blobs, _) = toc();
        toc.header.compression = crate::types::CompressionAlgorithm::None;
        let position = |id| toc.entries.iter().position(|e| e.dump_id == id);
        let (first, second) = if position(table) < position(blobs) {
            (table, blobs)
        } else {
            (blobs, table)
        };

        // Both outputs that need TOC order reject the entry, and keep
        // their state: the entry can still be written in order.
        for format in [Format::Tar, Format::Custom] {
            let mut w = ArchiveWriter::new(Vec::new(), format, &toc).unwrap();
            write_test_data(&mut w, second, table).unwrap();
            assert!(matches!(
                write_test_data(&mut w, first, table),
                Err(Error::DataIntegrity(_))
            ));
            let mut w = ArchiveWriter::new(Vec::new(), format, &toc).unwrap();
            write_test_data(&mut w, first, table).unwrap();
            write_test_data(&mut w, second, table).unwrap();
        }

        // A custom output that can seek takes the data in any order.
        let mut w = ArchiveWriter::seekable(Cursor::new(Vec::new()), Format::Custom, &toc).unwrap();
        write_test_data(&mut w, second, table).unwrap();
        write_test_data(&mut w, first, table).unwrap();
        w.finish().unwrap();

        // To a pipe, in TOC order.
        let mut piped = Vec::new();
        let mut w = ArchiveWriter::new(&mut piped, Format::Tar, &toc).unwrap();
        write_test_data(&mut w, first, table).unwrap();
        write_test_data(&mut w, second, table).unwrap();
        w.finish().unwrap();
        let archive = ArchiveReader::from_reader(piped.as_slice())
            .unwrap()
            .read_all()
            .unwrap();
        assert_eq!(archive.data[&table], b"1\tAlice\n");
        let oids: Vec<i32> = archive.blobs[&blobs].iter().map(|b| b.oid).collect();
        assert_eq!(oids, [100, 200]);
        assert_eq!(archive.blobs[&blobs][0].data, b"one");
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
        let mut piped = Cursor::new(Vec::new());
        write(ArchiveWriter::new(&mut piped, Format::Custom, &toc).unwrap());
        let mut seekable = Cursor::new(Vec::new());
        write(ArchiveWriter::seekable(&mut seekable, Format::Custom, &toc).unwrap());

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
        let mut bytes = Cursor::new(Vec::new());
        let mut w = ArchiveWriter::seekable(&mut bytes, Format::Custom, &toc).unwrap();
        w.table_data(table).unwrap().finish().unwrap();
        let mut out = w.blobs(blobs).unwrap();
        out.add(100, &mut &b""[..]).unwrap();
        out.add(200, &mut &b"two"[..]).unwrap();
        out.finish().unwrap();
        w.finish().unwrap();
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
