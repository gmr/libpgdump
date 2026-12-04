//! Streaming reads: an archive's data, one entry at a time.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io::{BufReader, Chain, Cursor, Read};
use std::path::{Path, PathBuf};

use crate::dump::{detect_file_format, format_from_magic};
use crate::entry::Entry;
use crate::error::{Error, Result};
use crate::format::custom::{self, ChunkState};
use crate::format::{ArchiveMetadata, directory, tar};
use crate::io::primitives::read_int;
use crate::types::{ArchiveData, Blob, BlockType, CompressionAlgorithm, Format, ObjectType};

/// The input, with the bytes read to detect the format put back in front.
type Input<R> = Chain<Cursor<Vec<u8>>, R>;

/// Reads an archive's data one entry at a time, in the order it is stored.
///
/// [`Dump::load`](crate::Dump::load) holds all of an archive's data in
/// memory. `ArchiveReader` holds the TOC and one chunk of data, so it can
/// read archives of any size. Custom and tar archives can also come from any
/// [`Read`], such as a pipe, because the data is read in a single pass.
///
/// Data that the caller does not read is skipped.
///
/// ```no_run
/// use std::io;
/// use libpgdump::{ArchiveReader, DataKind};
///
/// let mut reader = ArchiveReader::open("dump.sql")?;
/// while let Some(mut item) = reader.next_data()? {
///     println!("{} {:?}", item.entry.dump_id, item.entry.tag);
///     match &mut item.kind {
///         DataKind::Table(data) => {
///             io::copy(data, &mut io::sink())?;
///         }
///         DataKind::Blobs(blobs) => {
///             while let Some((oid, mut data)) = blobs.next_blob()? {
///                 io::copy(&mut data, &mut io::sink())?;
///             }
///         }
///     }
/// }
/// # Ok::<(), libpgdump::Error>(())
/// ```
pub struct ArchiveReader<R: Read = BufReader<File>> {
    metadata: ArchiveMetadata,
    source: Source<R>,
}

/// One entry's data, from [`ArchiveReader::next_data`].
pub struct DataItem<'a> {
    /// The TOC entry that the data belongs to.
    pub entry: &'a Entry,
    /// The data.
    pub kind: DataKind<'a>,
}

/// The data of one entry.
pub enum DataKind<'a> {
    /// The decompressed data of a TABLE DATA (or similar) entry, usually
    /// COPY text.
    Table(DataReader<'a>),
    /// The large objects of a BLOBS entry.
    Blobs(BlobReader<'a>),
}

/// A [`Read`] over decompressed data.
pub struct DataReader<'a>(Box<dyn Read + 'a>);

impl Read for DataReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

/// The large objects of one BLOBS entry, one at a time.
pub struct BlobReader<'a>(Blobs<'a>);

enum Blobs<'a> {
    Custom {
        input: &'a mut dyn Read,
        chunk: &'a mut ChunkState,
        pos: &'a mut CustomPos,
        int_size: u8,
        compression: CompressionAlgorithm,
    },
    Tar {
        state: &'a mut TarState,
        input: &'a mut dyn Read,
    },
    Directory {
        dir: &'a Path,
        files: std::vec::IntoIter<(i32, String)>,
    },
}

impl BlobReader<'_> {
    /// Return the next large object's OID and data, or `None` after the
    /// last one. Data of the previous large object that was not read is
    /// skipped.
    pub fn next_blob(&mut self) -> Result<Option<(i32, DataReader<'_>)>> {
        match &mut self.0 {
            Blobs::Custom {
                input,
                chunk,
                pos,
                int_size,
                compression,
            } => {
                if **pos == CustomPos::BlobsDone {
                    return Ok(None);
                }
                skip_chunks(*input, chunk, *int_size)?;
                let oid = read_int(*input, *int_size)?;
                if oid == 0 {
                    **pos = CustomPos::BlobsDone;
                    return Ok(None);
                }
                **chunk = ChunkState::default();
                let chunks = Chunks {
                    input: &mut **input,
                    chunk,
                    int_size: *int_size,
                };
                Ok(Some((oid, decompress(*compression, chunks)?)))
            }
            Blobs::Tar { state, input } => state.next_blob(*input),
            Blobs::Directory { dir, files } => {
                let Some((oid, name)) = files.next() else {
                    return Ok(None);
                };
                Ok(Some((oid, open_data_file(dir, &name)?)))
            }
        }
    }
}

enum Source<R: Read> {
    Custom {
        input: Input<R>,
        chunk: ChunkState,
        pos: CustomPos,
    },
    Tar {
        input: Input<R>,
        state: TarState,
    },
    Directory {
        dir: PathBuf,
        next: usize,
    },
}

impl ArchiveReader<BufReader<File>> {
    /// Open an archive file or directory, and read its TOC.
    ///
    /// The format is detected as [`Dump::load`](crate::Dump::load) does.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref();
        if detect_file_format(path)? == Format::Directory {
            return Ok(Self {
                metadata: directory::read_metadata(path)?,
                source: Source::Directory {
                    dir: path.to_path_buf(),
                    next: 0,
                },
            });
        }
        Self::from_reader(BufReader::new(File::open(path)?))
    }
}

impl<R: Read> ArchiveReader<R> {
    /// Read a custom or tar archive from `reader`, and read its TOC.
    ///
    /// `reader` does not need to support seeking. A directory archive is
    /// not a single stream; use [`open`](ArchiveReader::open) for it.
    pub fn from_reader(mut reader: R) -> Result<Self> {
        // Enough bytes to see the custom magic or the tar header's "ustar".
        let mut head = Vec::with_capacity(tar::TAR_BLOCK_SIZE);
        (&mut reader)
            .take(tar::TAR_BLOCK_SIZE as u64)
            .read_to_end(&mut head)?;
        let format = format_from_magic(&head);
        let mut input = Cursor::new(head).chain(reader);

        if format == Format::Tar {
            let mut state = TarState::default();
            let (name, _) = state
                .next_header(&mut input)?
                .ok_or_else(|| Error::DataIntegrity("empty tar archive".into()))?;
            if name != "toc.dat" {
                return Err(Error::DataIntegrity(format!(
                    "tar archive starts with '{name}', not toc.dat"
                )));
            }
            // Not sized from the header: its size field is untrusted input.
            let mut toc = Vec::new();
            state.member(&mut input).read_to_end(&mut toc)?;
            let metadata = directory::read_toc_data(&toc, Format::Tar)?;
            state.blob_entries = (0..metadata.entries.len())
                .filter(|&i| expects_data(&metadata.entries[i], Format::Tar))
                .filter(|&i| metadata.entries[i].desc == ObjectType::Blobs)
                .collect();
            return Ok(Self {
                metadata,
                source: Source::Tar { input, state },
            });
        }

        let metadata = custom::read_metadata(&mut input)?;
        Ok(Self {
            metadata,
            source: Source::Custom {
                input,
                chunk: ChunkState::default(),
                pos: CustomPos::Between,
            },
        })
    }

    /// The archive header and TOC.
    pub fn metadata(&self) -> &ArchiveMetadata {
        &self.metadata
    }

    /// Return the archive header and TOC, and drop the reader.
    pub fn into_metadata(self) -> ArchiveMetadata {
        self.metadata
    }

    /// Return the next entry's data, or `None` after the last one.
    ///
    /// Data of the previous entry that was not read is skipped.
    pub fn next_data(&mut self) -> Result<Option<DataItem<'_>>> {
        let metadata = &self.metadata;
        let header = &metadata.header;
        match &mut self.source {
            Source::Custom { input, chunk, pos } => {
                skip_custom_block(input, chunk, pos, header.int_size)?;
                let mut type_byte = [0u8; 1];
                if input.read(&mut type_byte)? == 0 {
                    return Ok(None);
                }
                let block_type = custom::parse_block_type(type_byte[0])?;
                let entry = find_entry(metadata, read_int(input, header.int_size)?)?;
                *chunk = ChunkState::default();
                let kind = match block_type {
                    BlockType::Data => {
                        *pos = CustomPos::Table;
                        let chunks = Chunks {
                            input,
                            chunk,
                            int_size: header.int_size,
                        };
                        DataKind::Table(decompress(header.compression, chunks)?)
                    }
                    BlockType::Blobs => {
                        // No blob is open until next_blob reads an OID.
                        chunk.done = true;
                        *pos = CustomPos::Blobs;
                        DataKind::Blobs(BlobReader(Blobs::Custom {
                            input,
                            chunk,
                            pos,
                            int_size: header.int_size,
                            compression: header.compression,
                        }))
                    }
                };
                Ok(Some(DataItem { entry, kind }))
            }
            Source::Tar { input, state } => state.next_data(input, metadata),
            Source::Directory { dir, next } => {
                while let Some(entry) = metadata.entries.get(*next) {
                    *next += 1;
                    if !expects_data(entry, Format::Directory) {
                        continue;
                    }
                    let filename = entry.filename.as_deref().unwrap_or_default();
                    let kind = if entry.desc == ObjectType::Blobs {
                        let files = directory::read_blob_toc(dir, filename)?.into_iter();
                        DataKind::Blobs(BlobReader(Blobs::Directory { dir, files }))
                    } else {
                        DataKind::Table(open_data_file(dir, filename)?)
                    };
                    return Ok(Some(DataItem { entry, kind }));
                }
                Ok(None)
            }
        }
    }

    /// Read all of the remaining data into memory, and check that every
    /// entry that should have data has it.
    pub(crate) fn read_all(mut self) -> Result<ArchiveData> {
        let format = self.metadata.header.format;
        let mut data = HashMap::new();
        let mut blobs = HashMap::new();
        while let Some(item) = self.next_data()? {
            let dump_id = item.entry.dump_id;
            match item.kind {
                DataKind::Table(mut reader) => {
                    let mut buf = Vec::new();
                    reader.read_to_end(&mut buf)?;
                    data.insert(dump_id, buf);
                }
                DataKind::Blobs(mut reader) => {
                    let mut list = Vec::new();
                    while let Some((oid, mut blob)) = reader.next_blob()? {
                        let mut buf = Vec::new();
                        blob.read_to_end(&mut buf)?;
                        list.push(Blob { oid, data: buf });
                    }
                    blobs.insert(dump_id, list);
                }
            }
        }
        let metadata = self.metadata;
        if let Some(missing) = metadata.entries.iter().find(|e| {
            expects_data(e, format)
                && !data.contains_key(&e.dump_id)
                && !blobs.contains_key(&e.dump_id)
        }) {
            return Err(Error::DataIntegrity(format!(
                "data for dump_id {} not found in archive",
                missing.dump_id
            )));
        }
        Ok(ArchiveData {
            header: metadata.header,
            timestamp: metadata.timestamp,
            dbname: metadata.dbname,
            server_version: metadata.server_version,
            dump_version: metadata.dump_version,
            entries: metadata.entries,
            data,
            blobs,
        })
    }
}

/// Whether the TOC says that `entry` has data in the archive.
fn expects_data(entry: &Entry, format: Format) -> bool {
    match format {
        Format::Directory | Format::Tar => entry.filename.as_deref().is_some_and(|f| !f.is_empty()),
        _ => entry.had_dumper && entry.data_state != crate::types::OffsetState::NoData,
    }
}

fn find_entry(metadata: &ArchiveMetadata, dump_id: i32) -> Result<&Entry> {
    metadata
        .entries
        .iter()
        .find(|e| e.dump_id == dump_id)
        .ok_or_else(|| {
            Error::DataIntegrity(format!(
                "data for dump_id {dump_id}, which is not in the TOC"
            ))
        })
}

fn decompress<'a, R: Read + 'a>(alg: CompressionAlgorithm, r: R) -> Result<DataReader<'a>> {
    Ok(DataReader(crate::compress::decompressor(alg, r)?))
}

/// Open a directory-format data file, with the compression its name shows.
fn open_data_file<'a>(dir: &Path, name: &str) -> Result<DataReader<'a>> {
    let (path, alg) = directory::find_data_file(dir, name).ok_or_else(|| {
        Error::DataIntegrity(format!("data file not found: {name} in {}", dir.display()))
    })?;
    let file = BufReader::new(File::open(path)?);
    Ok(DataReader(directory::file_decompressor(alg, file)?))
}

// -- Custom format --

/// Where a custom-format reader is between and within data blocks.
#[derive(Debug, PartialEq, Eq)]
enum CustomPos {
    Between,
    Table,
    /// In a blobs block. The chunk state says whether a blob is open.
    Blobs,
    /// The blobs block's terminating zero OID has been read.
    BlobsDone,
}

/// A [`Read`] over the chunks of one data block or blob.
struct Chunks<'a, R: Read + ?Sized> {
    input: &'a mut R,
    chunk: &'a mut ChunkState,
    int_size: u8,
}

impl<R: Read + ?Sized> Read for Chunks<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.chunk.read(self.input, self.int_size, buf)
    }
}

fn skip_chunks<R: Read + ?Sized>(
    input: &mut R,
    chunk: &mut ChunkState,
    int_size: u8,
) -> Result<()> {
    let mut chunks = Chunks {
        input,
        chunk,
        int_size,
    };
    std::io::copy(&mut chunks, &mut std::io::sink())?;
    Ok(())
}

/// Skip what is left of the current block, up to the next block header.
fn skip_custom_block<R: Read>(
    input: &mut R,
    chunk: &mut ChunkState,
    pos: &mut CustomPos,
    int_size: u8,
) -> Result<()> {
    match pos {
        CustomPos::Between | CustomPos::BlobsDone => {}
        CustomPos::Table => skip_chunks(input, chunk, int_size)?,
        CustomPos::Blobs => {
            skip_chunks(input, chunk, int_size)?;
            while read_int(input, int_size)? != 0 {
                *chunk = ChunkState::default();
                skip_chunks(input, chunk, int_size)?;
            }
        }
    }
    *pos = CustomPos::Between;
    Ok(())
}

// -- Tar format --

/// Where a tar reader is in the archive's members.
///
/// pg_dump writes `toc.dat`, then a member for each entry with data in TOC
/// order, then `restore.sql`. A table's data is `<dump_id>.dat`. A BLOBS
/// entry is a `blob_<oid>.dat` member per large object, then
/// `blobs_<dump_id>.toc` (`blobs.toc` before PostgreSQL 17). libpgdump 2.x
/// wrote the blobs TOC member before the blob members, so the reader also
/// accepts that order.
#[derive(Default)]
struct TarState {
    /// Unread bytes of the current member's data.
    remaining: u64,
    /// Padding after the current member's data.
    padding: u64,
    /// Indexes of the BLOBS entries whose members have not been read yet.
    blob_entries: VecDeque<usize>,
    blobs: TarBlobs,
}

#[derive(Default, PartialEq, Eq)]
enum TarBlobs {
    /// Not in a BLOBS entry's members.
    #[default]
    None,
    /// In the members of the BLOBS entry with this dump_id.
    Open {
        dump_id: i32,
        /// The OID of a blob member whose header has been read already.
        first: Option<i32>,
        /// The OIDs still to come, when the blobs TOC came first.
        expected: Option<VecDeque<i32>>,
    },
    /// Read up to and including the entry's blobs TOC member.
    Done,
}

impl TarState {
    /// A [`Read`] over the current member's data.
    fn member<'a>(&'a mut self, input: &'a mut dyn Read) -> impl Read + 'a {
        TarMember { state: self, input }
    }

    /// Skip the rest of the current member and read the next header.
    /// Returns `None` at the end of the archive.
    fn next_header(&mut self, input: &mut dyn Read) -> Result<Option<(String, usize)>> {
        let skip = self.remaining + self.padding;
        std::io::copy(&mut input.take(skip), &mut std::io::sink())?;
        self.remaining = 0;
        self.padding = 0;

        let mut header = [0u8; tar::TAR_BLOCK_SIZE];
        let mut filled = 0;
        while filled < header.len() {
            match input.read(&mut header[filled..])? {
                0 if filled == 0 => return Ok(None),
                0 => return Err(Error::DataIntegrity("truncated tar header".into())),
                n => filled += n,
            }
        }
        // A zero block marks the end of the archive.
        if header.iter().all(|&b| b == 0) {
            return Ok(None);
        }
        let name = tar::parse_tar_name(&header);
        let size = tar::parse_tar_size(&header)?;
        self.remaining = size as u64;
        self.padding =
            ((tar::TAR_BLOCK_SIZE - size % tar::TAR_BLOCK_SIZE) % tar::TAR_BLOCK_SIZE) as u64;
        Ok(Some((name, size)))
    }

    fn next_data<'a>(
        &'a mut self,
        input: &'a mut dyn Read,
        metadata: &'a ArchiveMetadata,
    ) -> Result<Option<DataItem<'a>>> {
        if let TarBlobs::Open { .. } = self.blobs {
            while self.next_blob(input)?.is_some() {}
        }
        self.blobs = TarBlobs::None;
        loop {
            let Some((name, _)) = self.next_header(input)? else {
                return Ok(None);
            };
            if name == "restore.sql" {
                continue;
            }
            if let Some(dump_id) = name.strip_suffix(".dat").and_then(|n| n.parse().ok()) {
                let entry = find_entry(metadata, dump_id)?;
                let kind = DataKind::Table(DataReader(Box::new(self.member(input))));
                return Ok(Some(DataItem { entry, kind }));
            }
            let blob = blob_member_oid(&name);
            let toc_id = blobs_toc_dump_id(&name);
            if blob.is_none() && toc_id.is_none() {
                return Err(Error::DataIntegrity(format!(
                    "unexpected tar member '{name}'"
                )));
            }
            let idx = self.blob_entries.pop_front().ok_or_else(|| {
                Error::DataIntegrity(format!("tar member '{name}' has no BLOBS entry"))
            })?;
            let entry = &metadata.entries[idx];
            self.blobs = match blob {
                Some(oid) => TarBlobs::Open {
                    dump_id: entry.dump_id,
                    first: Some(oid),
                    expected: None,
                },
                // The blobs TOC first: it lists the blob members to come.
                None => {
                    check_blobs_toc(toc_id.flatten(), entry.dump_id)?;
                    let toc = directory::parse_blob_toc(BufReader::new(self.member(input)))?;
                    TarBlobs::Open {
                        dump_id: entry.dump_id,
                        first: None,
                        expected: Some(toc.into_iter().map(|(oid, _)| oid).collect()),
                    }
                }
            };
            let kind = DataKind::Blobs(BlobReader(Blobs::Tar { state: self, input }));
            return Ok(Some(DataItem { entry, kind }));
        }
    }

    fn next_blob<'a>(
        &'a mut self,
        input: &'a mut dyn Read,
    ) -> Result<Option<(i32, DataReader<'a>)>> {
        let TarBlobs::Open {
            dump_id,
            first,
            expected,
        } = &mut self.blobs
        else {
            return Ok(None);
        };
        let dump_id = *dump_id;
        if let Some(oid) = first.take() {
            return Ok(Some((oid, DataReader(Box::new(self.member(input))))));
        }
        let want = match expected {
            Some(oids) => match oids.pop_front() {
                Some(oid) => Some(oid),
                None => {
                    self.blobs = TarBlobs::Done;
                    return Ok(None);
                }
            },
            None => None,
        };
        let (name, _) = self
            .next_header(input)?
            .ok_or_else(|| Error::DataIntegrity("tar archive ends inside large objects".into()))?;
        if let Some(oid) = blob_member_oid(&name) {
            if want.is_some_and(|want| want != oid) {
                return Err(Error::DataIntegrity(format!(
                    "tar member '{name}' is not the large object its blobs TOC lists next"
                )));
            }
            return Ok(Some((oid, DataReader(Box::new(self.member(input))))));
        }
        if want.is_some() {
            return Err(Error::DataIntegrity(format!(
                "unexpected tar member '{name}' among large objects"
            )));
        }
        match blobs_toc_dump_id(&name) {
            Some(toc_id) => {
                check_blobs_toc(toc_id, dump_id)?;
                self.blobs = TarBlobs::Done;
                Ok(None)
            }
            None => Err(Error::DataIntegrity(format!(
                "unexpected tar member '{name}' among large objects"
            ))),
        }
    }
}

struct TarMember<'a> {
    state: &'a mut TarState,
    input: &'a mut dyn Read,
}

impl Read for TarMember<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let max = buf
            .len()
            .min(usize::try_from(self.state.remaining).unwrap_or(usize::MAX));
        if max == 0 {
            return Ok(0);
        }
        let n = self.input.read(&mut buf[..max])?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        self.state.remaining -= n as u64;
        Ok(n)
    }
}

/// The OID in a `blob_<oid>.dat` member name.
fn blob_member_oid(name: &str) -> Option<i32> {
    name.strip_prefix("blob_")?
        .strip_suffix(".dat")?
        .parse()
        .ok()
}

/// For a blobs TOC member, `Some(Some(dump_id))` for `blobs_<dump_id>.toc`
/// and `Some(None)` for `blobs.toc`.
fn blobs_toc_dump_id(name: &str) -> Option<Option<i32>> {
    if name == "blobs.toc" {
        return Some(None);
    }
    let id = name
        .strip_prefix("blobs_")?
        .strip_suffix(".toc")?
        .parse()
        .ok()?;
    Some(Some(id))
}

/// Check that a `blobs_<dump_id>.toc` member belongs to the entry with
/// `dump_id`. `blobs.toc` names no entry, so it always matches.
fn check_blobs_toc(toc_id: Option<i32>, dump_id: i32) -> Result<()> {
    match toc_id {
        Some(id) if id != dump_id => Err(Error::DataIntegrity(format!(
            "blobs TOC for dump_id {id} where dump_id {dump_id} was expected"
        ))),
        _ => Ok(()),
    }
}
