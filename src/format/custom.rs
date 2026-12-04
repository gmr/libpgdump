use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};

use crate::compress;
use crate::constants::MAGIC;
use crate::entry::Entry;
use crate::error::{Error, Result};
use crate::format::ArchiveMetadata;
use crate::header::Header;
use crate::io::primitives::{
    read_byte, read_int, read_offset, read_string, read_timestamp, write_byte, write_int,
    write_offset, write_string, write_timestamp,
};
use crate::types::{BlockType, CompressionAlgorithm, Format, ObjectType, OffsetState, Section};
use crate::version::{ArchiveVersion, MAX_VERSION, MIN_VERSION};

pub use crate::types::{ArchiveData, Blob, Timestamp};

/// The data content of a TOC entry, read on demand from a [`CustomReader`].
#[derive(Debug)]
pub enum EntryData {
    /// Raw (decompressed) bytes for a TABLE DATA entry.
    Data(Vec<u8>),
    /// List of large objects for a BLOBS entry.
    Blobs(Vec<Blob>),
}

/// A lazy reader for custom format (`-Fc`) PostgreSQL dump archives.
///
/// Parses the header and TOC entries on construction, but defers reading
/// data blocks until explicitly requested. This allows working with
/// archives too large to fit in memory.
///
/// # Example
///
/// ```no_run
/// use std::fs::File;
/// use std::io::BufReader;
/// use libpgdump::CustomReader;
///
/// let file = File::open("dump.sql").unwrap();
/// let mut reader = CustomReader::open(BufReader::new(file)).unwrap();
///
/// // Inspect TOC without loading data
/// for entry in reader.entries() {
///     println!("{}: {:?}", entry.dump_id, entry.desc);
/// }
///
/// // Read a specific entry's data on demand
/// if let Some(data) = reader.read_entry_data(1).unwrap() {
///     // process data
/// }
/// ```
pub struct CustomReader<R: Read + Seek> {
    reader: R,
    header: Header,
    timestamp: Timestamp,
    dbname: String,
    server_version: String,
    dump_version: String,
    entries: Vec<Entry>,
    /// Data block offsets found by scanning, for `NotSet` entries.
    block_offsets: HashMap<i32, u64>,
}

impl<R: Read + Seek> CustomReader<R> {
    /// Open a custom format archive, reading only the header and TOC.
    ///
    /// No data blocks are read until explicitly requested via
    /// [`read_entry_data`](Self::read_entry_data) or
    /// [`read_entry_reader`](Self::read_entry_reader). The exception is an
    /// archive that pg_dump wrote to a pipe: its TOC has no data offsets, so
    /// the data blocks are scanned once here to find them.
    pub fn open(mut reader: R) -> Result<Self> {
        let metadata = read_metadata(&mut reader)?;
        let block_offsets =
            scan_unpositioned_blocks(&mut reader, metadata.header.int_size, &metadata.entries)?;

        Ok(Self {
            reader,
            header: metadata.header,
            timestamp: metadata.timestamp,
            dbname: metadata.dbname,
            server_version: metadata.server_version,
            dump_version: metadata.dump_version,
            entries: metadata.entries,
            block_offsets,
        })
    }

    /// The archive header.
    pub fn header(&self) -> &Header {
        &self.header
    }

    /// The archive creation timestamp.
    pub fn timestamp(&self) -> &Timestamp {
        &self.timestamp
    }

    /// The database name.
    pub fn dbname(&self) -> &str {
        &self.dbname
    }

    /// The PostgreSQL server version string.
    pub fn server_version(&self) -> &str {
        &self.server_version
    }

    /// The pg_dump version string.
    pub fn dump_version(&self) -> &str {
        &self.dump_version
    }

    /// All TOC entries.
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// Read and decompress an entry's data block into memory.
    ///
    /// Returns `Ok(None)` if the entry has no data (`had_dumper` is false or
    /// `data_state` is `NoData`). Returns an error if `dump_id` is not found
    /// in the TOC.
    pub fn read_entry_data(&mut self, dump_id: i32) -> Result<Option<EntryData>> {
        let block_type = match self.seek_to_data_block(dump_id)? {
            Some(bt) => bt,
            None => return Ok(None),
        };

        match block_type {
            BlockType::Blobs => {
                let blobs = read_blob_data(&mut self.reader, &self.header)?;
                Ok(Some(EntryData::Blobs(blobs)))
            }
            BlockType::Data => {
                let data = read_compressed_data(&mut self.reader, &self.header)?;
                Ok(Some(EntryData::Data(data)))
            }
        }
    }

    /// Return a streaming [`EntryReader`] for an entry's data.
    ///
    /// The returned reader implements [`Read`] and streams data
    /// one chunk at a time, keeping memory usage proportional to a single
    /// chunk rather than the entire entry.
    ///
    /// If the entry is compressed, the reader will automatically decompress on the fly.
    ///
    /// Returns `Ok(None)` if the entry has no data.
    ///
    /// Returns an error for `BLOBS` entries — use [`read_entry_data`](Self::read_entry_data)
    /// instead, because blobs have internal OID framing that doesn't map
    /// to a flat byte stream.
    pub fn read_entry_reader(&mut self, dump_id: i32) -> Result<Option<EntryReader<'_, R>>> {
        let block_type = match self.seek_to_data_block(dump_id)? {
            Some(bt) => bt,
            None => return Ok(None),
        };

        if block_type == BlockType::Blobs {
            return Err(Error::StreamingNotSupported("BLOBS".to_string()));
        }
        Ok(Some(EntryReader::new(
            &mut self.reader,
            self.header.int_size,
            self.header.compression,
        )?))
    }

    /// Seek to an entry's data block and return the block type.
    ///
    /// Returns `Ok(None)` if the entry has no data. Validates the block header
    /// (type byte and dump_id) after seeking.
    fn seek_to_data_block(&mut self, dump_id: i32) -> Result<Option<BlockType>> {
        let entry = self
            .entries
            .iter()
            .find(|e| e.dump_id == dump_id)
            .ok_or(Error::InvalidDumpId(dump_id))?;

        let Some(offset) = data_block_offset(entry, &self.block_offsets)? else {
            return Ok(None);
        };

        self.reader.seek(SeekFrom::Start(offset))?;
        read_block_header(&mut self.reader, self.header.int_size, dump_id).map(Some)
    }

    /// Read all data blocks eagerly and convert to a full [`Dump`].
    ///
    /// This is equivalent to [`Dump::load`](crate::Dump::load) but allows
    /// inspecting the TOC first before deciding to load everything.
    pub fn into_dump(mut self) -> Result<crate::dump::Dump> {
        let (data, blobs) = read_data_blocks(
            &mut self.reader,
            &self.header,
            &self.entries,
            &self.block_offsets,
        )?;

        let archive = ArchiveData {
            header: self.header,
            timestamp: self.timestamp,
            dbname: self.dbname,
            server_version: self.server_version,
            dump_version: self.dump_version,
            entries: self.entries,
            data,
            blobs,
        };

        Ok(crate::dump::Dump::from_archive_data(archive))
    }
}

/// Either a [`RawEntryReader`] for uncompressed TABLE DATA or a [`CompressedEntryReader`] for compressed data.
#[derive(Debug)]
pub enum EntryReader<'a, R: Read> {
    /// A streaming reader for uncompressed TABLE DATA.
    Raw(RawEntryReader<'a, R>),
    /// A streaming reader for compressed data
    Compressed(CompressedEntryReader<'a, R>),
}

impl<'a, R: Read> EntryReader<'a, R> {
    pub fn new(reader: &'a mut R, int_size: u8, compression: CompressionAlgorithm) -> Result<Self> {
        let raw_reader = RawEntryReader::new(reader, int_size);
        if compression == CompressionAlgorithm::None {
            return Ok(EntryReader::Raw(raw_reader));
        }

        let decompressor = compress::decompressor(compression, raw_reader)?;
        Ok(EntryReader::Compressed(CompressedEntryReader::new(
            decompressor,
        )))
    }
}

impl<R: Read> Read for EntryReader<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            EntryReader::Raw(reader) => reader.read(buf),
            EntryReader::Compressed(reader) => reader.read(buf),
        }
    }
}

/// A streaming reader for an entry's raw (decompressed) data.
///
/// This typically wraps a RawEntryReader, but any Read will work.
///
/// The result from read() is the next chunk of uncompressed data.
pub struct CompressedEntryReader<'a, R: Read> {
    decompressor: Box<dyn Read + 'a>,
    _marker: std::marker::PhantomData<R>,
}

impl<R: Read> std::fmt::Debug for CompressedEntryReader<'_, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompressedEntryReader").finish()
    }
}

impl<'a, R: Read> CompressedEntryReader<'a, R> {
    fn new(decompressor: Box<dyn Read + 'a>) -> Self {
        Self {
            decompressor,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<R: Read> Read for CompressedEntryReader<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.decompressor.read(buf)
    }
}

/// A streaming reader over a single entry's raw data.
///
/// If the entry is compressed, you will need to wrap it with a decompressor.
///
/// Implements [`Read`] so it can be used with standard I/O adapters
/// like `BufReader` or `read_to_string`.
///
/// The data format is a sequence of chunks:
/// Each chunk: length (int), then that many bytes of raw (either compressed or uncompressed) data.
/// A length of 0 terminates the sequence.
pub struct RawEntryReader<'a, R: Read> {
    reader: &'a mut R,
    int_size: u8,
    state: ChunkState,
}

impl<R: Read> std::fmt::Debug for RawEntryReader<'_, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntryReader")
            .field("done", &self.state.done)
            .field("chunk_remaining", &self.state.remaining)
            .finish()
    }
}

impl<R: Read> RawEntryReader<'_, R> {
    fn new(reader: &mut R, int_size: u8) -> RawEntryReader<'_, R> {
        RawEntryReader {
            reader,
            int_size,
            state: ChunkState::default(),
        }
    }

    /// Return the remaining bytes in the current chunk.
    ///
    /// If no chunk is currently active, this reads the next chunk header so
    /// callers can size their output buffer before calling `read`.
    pub fn remaining_bytes_in_chunk(&mut self) -> std::io::Result<usize> {
        if self.state.remaining == 0 {
            self.state.next_chunk(self.reader, self.int_size)?;
        }
        Ok(self.state.remaining)
    }
}

impl<R: Read> Read for RawEntryReader<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.state.read(self.reader, self.int_size, buf)
    }
}

/// Where a reader is within one sequence of length-prefixed chunks.
///
/// It is kept apart from the reader, so that a caller can stop reading in
/// the middle of a sequence and later skip the rest of it.
#[derive(Debug, Default)]
pub(crate) struct ChunkState {
    /// Bytes left in the current chunk.
    remaining: usize,
    /// The zero-length terminator has been read.
    pub(crate) done: bool,
}

impl ChunkState {
    /// Read the next chunk's length. A length of 0 ends the sequence.
    fn next_chunk<R: Read + ?Sized>(&mut self, r: &mut R, int_size: u8) -> std::io::Result<()> {
        if self.done {
            return Ok(());
        }
        let chunk_size = read_int(r, int_size).map_err(std::io::Error::other)?;
        if chunk_size < 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("negative chunk size: {chunk_size}"),
            ));
        }
        self.done = chunk_size == 0;
        self.remaining = chunk_size as usize;
        Ok(())
    }

    /// Read chunk bytes from `r`; returns 0 after the terminator.
    pub(crate) fn read<R: Read + ?Sized>(
        &mut self,
        r: &mut R,
        int_size: u8,
        buf: &mut [u8],
    ) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.remaining == 0 {
            self.next_chunk(r, int_size)?;
        }
        if self.remaining == 0 {
            return Ok(0);
        }
        let to_copy = self.remaining.min(buf.len());
        r.read_exact(&mut buf[..to_copy])?;
        self.remaining -= to_copy;
        Ok(to_copy)
    }
}

/// The data blocks of a custom archive, read in one pass.
///
/// [`Read`] gives the chunk data of the current table or blob, still
/// compressed. Data that is not read is skipped.
pub(crate) struct CustomStream<R> {
    input: R,
    int_size: u8,
    chunk: ChunkState,
    /// In a blobs block whose terminating zero OID is not read yet.
    in_blobs: bool,
}

impl<R: Read> CustomStream<R> {
    /// `input` must be at the first data block, after the TOC.
    pub(crate) fn new(input: R, int_size: u8) -> Self {
        Self {
            input,
            int_size,
            chunk: ChunkState {
                remaining: 0,
                done: true,
            },
            in_blobs: false,
        }
    }

    /// Skip the rest of the current block, then read the next block's type
    /// and dump_id. Returns `None` at the end of the archive.
    pub(crate) fn next_block(&mut self) -> Result<Option<(BlockType, i32)>> {
        std::io::copy(self, &mut std::io::sink())?;
        while self.next_blob()?.is_some() {}
        let block = next_block_header(&mut self.input, self.int_size)?;
        match block {
            Some((BlockType::Data, _)) => self.chunk = ChunkState::default(),
            Some((BlockType::Blobs, _)) => self.in_blobs = true,
            None => {}
        }
        Ok(block)
    }

    /// Skip the rest of the current blob, then start the next blob of the
    /// current blobs block. Returns its OID, or `None` after the last one.
    pub(crate) fn next_blob(&mut self) -> Result<Option<i32>> {
        if !self.in_blobs {
            return Ok(None);
        }
        std::io::copy(self, &mut std::io::sink())?;
        let oid = read_int(&mut self.input, self.int_size)?;
        if oid == 0 {
            self.in_blobs = false;
            return Ok(None);
        }
        self.chunk = ChunkState::default();
        Ok(Some(oid))
    }
}

impl<R: Read> Read for CustomStream<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.chunk.read(&mut self.input, self.int_size, buf)
    }
}

/// Read a data block's type and dump_id. Returns `None` at the end of the
/// archive.
fn next_block_header<R: Read + ?Sized>(
    r: &mut R,
    int_size: u8,
) -> Result<Option<(BlockType, i32)>> {
    let mut type_byte = [0u8; 1];
    // read_exact retries Interrupted reads; EOF here ends the data blocks.
    match r.read_exact(&mut type_byte) {
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        result => result?,
    }
    let block_type = parse_block_type(type_byte[0])?;
    Ok(Some((block_type, read_int(r, int_size)?)))
}

/// Read the header, timestamp, metadata strings, and all TOC entries.
/// Shared by `ArchiveReader` and `CustomReader`.
pub fn read_metadata<R: Read>(r: &mut R) -> Result<ArchiveMetadata> {
    let header = read_header(r)?;
    let int_size = header.int_size;

    let timestamp = read_timestamp(r, int_size)?;
    let dbname = read_string(r, int_size)?.unwrap_or_default();
    let server_version = read_string(r, int_size)?.unwrap_or_default();
    let dump_version = read_string(r, int_size)?.unwrap_or_default();

    let toc_count = read_int(r, int_size)?;
    if toc_count < 0 {
        return Err(Error::DataIntegrity(format!(
            "invalid TOC entry count: {toc_count}"
        )));
    }
    // Not sized from toc_count: it is untrusted input.
    let mut entries = Vec::new();
    for _ in 0..toc_count {
        entries.push(read_entry(r, &header)?);
    }

    Ok(ArchiveMetadata {
        header,
        timestamp,
        dbname,
        server_version,
        dump_version,
        entries,
    })
}

fn read_header<R: Read>(r: &mut R) -> Result<Header> {
    // Read and validate magic bytes
    let mut magic = [0u8; 5];
    r.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(Error::InvalidHeader(format!(
            "invalid magic bytes: expected PGDMP, got {:?}",
            String::from_utf8_lossy(&magic)
        )));
    }

    // Read version
    let major = read_byte(r)?;
    let minor = read_byte(r)?;
    let rev = if major > 1 || (major == 1 && minor > 0) {
        read_byte(r)?
    } else {
        0
    };
    let version = ArchiveVersion::new(major, minor, rev);

    if version < MIN_VERSION || version > MAX_VERSION {
        return Err(Error::UnsupportedVersion(version));
    }

    let int_size = read_byte(r)?;
    if !(1..=8).contains(&int_size) {
        return Err(Error::InvalidHeader(format!(
            "invalid integer size: {int_size} (expected 1-8)"
        )));
    }

    // Offset size was added in v1.7
    let off_size = if version >= ArchiveVersion::new(1, 7, 0) {
        let s = read_byte(r)?;
        if !(1..=8).contains(&s) {
            return Err(Error::InvalidHeader(format!(
                "invalid offset size: {s} (expected 1-8)"
            )));
        }
        s
    } else {
        int_size
    };

    let format_byte = read_byte(r)?;
    let format = Format::from_byte(format_byte).ok_or(Error::UnsupportedFormat(format_byte))?;

    // Compression handling varies by version
    let compression = if version >= ArchiveVersion::new(1, 15, 0) {
        // v1.15+: explicit compression algorithm byte in header
        let comp_byte = read_byte(r)?;
        CompressionAlgorithm::from_byte(comp_byte)
            .ok_or(Error::UnsupportedCompression(comp_byte))?
    } else {
        // Pre-1.15: compression level integer follows; 0=none, >0=gzip
        let comp_level = read_int(r, int_size)?;
        if comp_level == 0 {
            CompressionAlgorithm::None
        } else {
            CompressionAlgorithm::Gzip
        }
    };

    Ok(Header {
        version,
        int_size,
        off_size,
        format,
        compression,
    })
}

fn read_entry<R: Read>(r: &mut R, header: &Header) -> Result<Entry> {
    let int_size = header.int_size;
    let off_size = header.off_size;
    let version = header.version;

    let dump_id = read_int(r, int_size)?;
    let had_dumper = read_int(r, int_size)? != 0;
    let table_oid = read_string(r, int_size)?.unwrap_or_else(|| "0".to_string());
    let oid = read_string(r, int_size)?.unwrap_or_else(|| "0".to_string());
    let tag = read_string(r, int_size)?;
    let desc: ObjectType = read_string(r, int_size)?
        .ok_or_else(|| Error::DataIntegrity("entry has no descriptor".into()))?
        .into();

    // Section integer is in the file (v>=1.11)
    let section = if version >= ArchiveVersion::new(1, 11, 0) {
        let sec_int = read_int(r, int_size)?;
        Section::from_int(sec_int).unwrap_or(Section::None)
    } else {
        Section::None
    };

    let defn = read_string(r, int_size)?;
    let drop_stmt = read_string(r, int_size)?;

    let copy_stmt = if version >= ArchiveVersion::new(1, 3, 0) {
        read_string(r, int_size)?
    } else {
        None
    };

    let namespace = if version >= ArchiveVersion::new(1, 6, 0) {
        read_string(r, int_size)?
    } else {
        None
    };

    let tablespace = if version >= ArchiveVersion::new(1, 10, 0) {
        read_string(r, int_size)?
    } else {
        None
    };

    let tableam = if version >= ArchiveVersion::new(1, 14, 0) {
        read_string(r, int_size)?
    } else {
        None
    };

    let relkind = if version >= ArchiveVersion::new(1, 16, 0) {
        let rk = read_int(r, int_size)?;
        if rk != 0 {
            char::from_u32(rk as u32)
        } else {
            None
        }
    } else {
        None
    };

    let owner = read_string(r, int_size)?;

    let with_oids = if version >= ArchiveVersion::new(1, 9, 0) {
        let s = read_string(r, int_size)?;
        s.as_deref() == Some("true")
    } else {
        false
    };

    // Dependencies: list of string dump IDs terminated by a NULL string
    let mut dependencies = Vec::new();
    if version >= ArchiveVersion::new(1, 5, 0) {
        loop {
            let dep_str = read_string(r, int_size)?;
            match dep_str {
                Some(s) if !s.is_empty() => {
                    if let Ok(dep_id) = s.parse::<i32>() {
                        dependencies.push(dep_id);
                    }
                }
                _ => break,
            }
        }
    }

    // Custom format extra TOC data: the data offset
    let (data_state, offset) = read_offset(r, off_size)?;

    Ok(Entry {
        dump_id,
        had_dumper,
        table_oid,
        oid,
        tag,
        desc,
        section,
        defn,
        drop_stmt,
        copy_stmt,
        namespace,
        tablespace,
        tableam,
        relkind,
        owner,
        with_oids,
        dependencies,
        data_state,
        offset,
        filename: None,
    })
}

/// Read and validate a data block header (block type byte + dump_id).
/// The reader must already be positioned at the start of the block.
fn read_block_header<R: Read>(r: &mut R, int_size: u8, expected_dump_id: i32) -> Result<BlockType> {
    let block_type = parse_block_type(read_byte(r)?)?;
    let block_dump_id = read_int(r, int_size)?;
    if block_dump_id != expected_dump_id {
        return Err(Error::DataIntegrity(format!(
            "block dump_id {block_dump_id} does not match entry dump_id {expected_dump_id}"
        )));
    }
    Ok(block_type)
}

fn parse_block_type(byte: u8) -> Result<BlockType> {
    BlockType::from_byte(byte)
        .ok_or_else(|| Error::DataIntegrity(format!("unknown block type: {byte}")))
}

/// Read all data blocks from the archive, decompressing them.
///
/// Returns (table_data, blobs) where table_data maps dump_id to decompressed
/// bytes and blobs maps dump_id to a list of individual large objects.
#[allow(clippy::type_complexity)]
fn read_data_blocks<R: Read + Seek>(
    r: &mut R,
    header: &Header,
    entries: &[Entry],
    block_offsets: &HashMap<i32, u64>,
) -> Result<(HashMap<i32, Vec<u8>>, HashMap<i32, Vec<Blob>>)> {
    let mut data_map: HashMap<i32, Vec<u8>> = HashMap::new();
    let mut blob_map: HashMap<i32, Vec<Blob>> = HashMap::new();

    for entry in entries {
        let Some(offset) = data_block_offset(entry, block_offsets)? else {
            continue;
        };

        r.seek(SeekFrom::Start(offset))?;
        let block_type = read_block_header(r, header.int_size, entry.dump_id)?;

        match block_type {
            BlockType::Blobs => {
                blob_map.insert(entry.dump_id, read_blob_data(r, header)?);
            }
            BlockType::Data => {
                data_map.insert(entry.dump_id, read_compressed_data(r, header)?);
            }
        }
    }

    Ok((data_map, blob_map))
}

/// Return the offset of an entry's data block, or `None` if it has no data.
///
/// `block_offsets` holds the offsets for `NotSet` entries, from
/// [`scan_unpositioned_blocks`].
fn data_block_offset(entry: &Entry, block_offsets: &HashMap<i32, u64>) -> Result<Option<u64>> {
    if !entry.has_data() {
        return Ok(None);
    }
    match entry.data_state {
        OffsetState::NoData => Ok(None),
        OffsetState::Set => Ok(Some(entry.offset)),
        OffsetState::NotSet => {
            let offset = block_offsets.get(&entry.dump_id).ok_or_else(|| {
                Error::DataIntegrity(format!(
                    "data block for dump_id {} not found in archive",
                    entry.dump_id
                ))
            })?;
            Ok(Some(*offset))
        }
    }
}

/// Find the data blocks of entries whose TOC offset is `NotSet`.
///
/// When pg_dump writes to output it cannot seek (a pipe), it cannot go back
/// to record offsets. As pg_restore does, read the blocks in order from the
/// current position, which must be the end of the TOC, and record the offset
/// of each block by dump_id. Returns an empty map, and reads nothing, when no
/// entry needs it.
fn scan_unpositioned_blocks<R: Read + Seek>(
    r: &mut R,
    int_size: u8,
    entries: &[Entry],
) -> Result<HashMap<i32, u64>> {
    let mut offsets = HashMap::new();
    if !entries
        .iter()
        .any(|e| e.had_dumper && e.data_state == OffsetState::NotSet)
    {
        return Ok(offsets);
    }
    loop {
        let pos = r.stream_position()?;
        let Some((block_type, dump_id)) = next_block_header(r, int_size)? else {
            return Ok(offsets);
        };
        offsets.insert(dump_id, pos);
        // Read through the chunks instead of seeking past them: a seek
        // empties a BufReader's buffer, and chunks are small.
        match block_type {
            BlockType::Data => {
                std::io::copy(&mut RawEntryReader::new(r, int_size), &mut std::io::sink())?;
            }
            BlockType::Blobs => {
                // Each blob is an OID and its chunks; OID 0 ends the block.
                while read_int(r, int_size)? != 0 {
                    std::io::copy(&mut RawEntryReader::new(r, int_size), &mut std::io::sink())?;
                }
            }
        }
    }
}

/// Read blob data from a BLK_BLOBS block.
///
/// Structure: oid(int) compressed_chunks oid(int) compressed_chunks ... 0(int)
/// Each blob's data is preceded by its OID. A zero OID terminates the sequence.
/// Returns individual (oid, decompressed_data) pairs.
fn read_blob_data<R: Read>(r: &mut R, header: &Header) -> Result<Vec<Blob>> {
    let mut blobs = Vec::new();

    loop {
        let oid = read_int(r, header.int_size)?;
        if oid == 0 {
            break;
        }
        let data = read_compressed_data(r, header)?;
        blobs.push(Blob { oid, data });
    }

    Ok(blobs)
}

/// Read and (if needed) decompress all of the chunks of an entry
///
/// Each chunk: length (int), then that many bytes of compressed data.
/// A length of 0 terminates the sequence.
fn read_compressed_data<R: Read>(r: &mut R, header: &Header) -> Result<Vec<u8>> {
    let mut raw = RawEntryReader::new(r, header.int_size);
    let mut decompressed_data = Vec::new();
    compress::decompressor(header.compression, &mut raw)?.read_to_end(&mut decompressed_data)?;
    // A decompressor can stop at the end of its frame, before the
    // zero-length chunk that ends the data. Read up to that chunk, so that
    // the next read starts after the data.
    std::io::copy(&mut raw, &mut std::io::sink())?;
    Ok(decompressed_data)
}

/// Writes a custom archive in one pass: the header and TOC, then each
/// entry's data block.
///
/// The TOC comes first, so each data offset is written as `NotSet`.
/// [`finish`](Self::finish) returns the bytes that set the offsets, for an
/// output that can seek back. Which entries get data is checked by
/// [`ArchiveWriter`](crate::ArchiveWriter), not here.
pub(crate) struct CustomWriter<W: Write> {
    out: Counter<W>,
    int_size: u8,
    off_size: u8,
    compression: CompressionAlgorithm,
    /// The position of each entry's data offset in the output.
    offset_pos: HashMap<i32, u64>,
    /// The offset position and data block position of each block written.
    blocks: Vec<(u64, u64)>,
}

/// The position of a data offset in the TOC, and the bytes to write there.
pub(crate) type OffsetPatch = (u64, Vec<u8>);

impl<W: Write> CustomWriter<W> {
    /// Write the header and TOC. `start` is the output's position, so that
    /// the data offsets are positions in the whole output.
    pub(crate) fn new(out: W, start: u64, metadata: &ArchiveMetadata) -> Result<Self> {
        let header = Header {
            format: Format::Custom,
            ..metadata.header.clone()
        };
        let int_size = header.int_size;
        let mut out = Counter {
            inner: out,
            pos: start,
        };
        write_header(&mut out, &header)?;
        write_timestamp(&mut out, &metadata.timestamp, int_size)?;
        write_string(&mut out, Some(&metadata.dbname), int_size)?;
        write_string(&mut out, Some(&metadata.server_version), int_size)?;
        write_string(&mut out, Some(&metadata.dump_version), int_size)?;
        write_int(&mut out, metadata.entries.len() as i32, int_size)?;

        let mut offset_pos = HashMap::new();
        for entry in &metadata.entries {
            write_entry(&mut out, entry, &header)?;
            offset_pos.insert(entry.dump_id, out.pos);
            let state = if entry.has_data() {
                OffsetState::NotSet
            } else {
                OffsetState::NoData
            };
            write_offset(&mut out, state, 0, header.off_size)?;
        }
        Ok(Self {
            out,
            int_size,
            off_size: header.off_size,
            compression: header.compression,
            offset_pos,
            blocks: Vec::new(),
        })
    }

    /// Start the data block of `dump_id`, and return a writer of its data.
    pub(crate) fn table_data(&mut self, dump_id: i32) -> Result<CustomData<'_>> {
        self.start_block(dump_id, BlockType::Data)?;
        Ok(CustomData(compress::compressor(
            self.compression,
            ChunkWriter::new(&mut self.out, self.int_size),
        )?))
    }

    /// Start the blobs block of `dump_id`.
    pub(crate) fn blobs(&mut self, dump_id: i32) -> Result<CustomBlobs<'_>> {
        self.start_block(dump_id, BlockType::Blobs)?;
        Ok(CustomBlobs {
            out: &mut self.out,
            int_size: self.int_size,
            compression: self.compression,
        })
    }

    fn start_block(&mut self, dump_id: i32, block_type: BlockType) -> Result<()> {
        self.blocks.push((self.offset_pos[&dump_id], self.out.pos));
        write_byte(&mut self.out, block_type as u8)?;
        write_int(&mut self.out, dump_id, self.int_size)
    }

    /// Return the output, and the position and bytes of each data offset
    /// to set.
    pub(crate) fn finish(self) -> Result<(W, Vec<OffsetPatch>)> {
        let mut patches = Vec::with_capacity(self.blocks.len());
        for (offset_pos, block_pos) in self.blocks {
            let mut bytes = Vec::new();
            write_offset(&mut bytes, OffsetState::Set, block_pos, self.off_size)?;
            patches.push((offset_pos, bytes));
        }
        Ok((self.out.inner, patches))
    }
}

/// The data of one data block, compressed into chunks.
pub(crate) struct CustomData<'a>(Box<dyn compress::Compressor<ChunkWriter<'a>> + 'a>);

impl CustomData<'_> {
    /// End the compressed data, then the block.
    pub(crate) fn finish(self) -> Result<()> {
        self.0.finish()?.finish()
    }
}

impl Write for CustomData<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

/// The large objects of one blobs block.
pub(crate) struct CustomBlobs<'a> {
    out: &'a mut dyn Write,
    int_size: u8,
    compression: CompressionAlgorithm,
}

impl CustomBlobs<'_> {
    /// Write one large object: its OID, then its data as compressed chunks.
    pub(crate) fn add(&mut self, oid: i32, data: &mut dyn Read) -> Result<()> {
        if oid == 0 {
            return Err(Error::DataIntegrity(
                "large object OID 0 is not valid".into(),
            ));
        }
        write_int(self.out, oid, self.int_size)?;
        let chunks = ChunkWriter::new(&mut *self.out, self.int_size);
        let mut blob = CustomData(compress::compressor(self.compression, chunks)?);
        std::io::copy(data, &mut blob)?;
        blob.finish()
    }

    /// Write the zero OID that ends the block.
    pub(crate) fn finish(self) -> Result<()> {
        write_int(self.out, 0, self.int_size)
    }
}

/// Writes data as chunks of up to [`CHUNK_SIZE`] bytes: each is its length,
/// then its bytes. [`finish`](ChunkWriter::finish) writes the zero-length
/// chunk that ends the data.
pub(crate) struct ChunkWriter<'a> {
    out: &'a mut dyn Write,
    int_size: u8,
    /// The largest chunk: [`CHUNK_SIZE`], or less when a length of that
    /// size does not fit in `int_size` bytes.
    max: usize,
    buf: Vec<u8>,
}

/// The largest chunk that the writer makes. Small chunks waste space on
/// their lengths, and pg_restore holds a whole chunk in memory.
const CHUNK_SIZE: usize = 32 * 1024;

impl<'a> ChunkWriter<'a> {
    fn new(out: &'a mut dyn Write, int_size: u8) -> Self {
        // A length of 2 or more bytes holds CHUNK_SIZE.
        let fits = (1usize << (8 * u32::from(int_size.min(2)))) - 1;
        Self {
            out,
            int_size,
            max: CHUNK_SIZE.min(fits),
            buf: Vec::new(),
        }
    }

    fn write_chunk(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        write_int(self.out, self.buf.len() as i32, self.int_size).map_err(std::io::Error::other)?;
        self.out.write_all(&self.buf)?;
        self.buf.clear();
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        self.write_chunk()?;
        write_int(self.out, 0, self.int_size)
    }
}

impl Write for ChunkWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = buf.len().min(self.max - self.buf.len());
        self.buf.extend_from_slice(&buf[..n]);
        if self.buf.len() == self.max {
            self.write_chunk()?;
        }
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.write_chunk()?;
        self.out.flush()
    }
}

/// A writer that counts the bytes written, to know block positions.
struct Counter<W> {
    inner: W,
    pos: u64,
}

impl<W: Write> Write for Counter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.pos += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn write_header<W: std::io::Write>(w: &mut W, header: &Header) -> Result<()> {
    w.write_all(MAGIC)?;
    write_byte(w, header.version.major)?;
    write_byte(w, header.version.minor)?;
    write_byte(w, header.version.rev)?;
    write_byte(w, header.int_size)?;

    if header.version >= ArchiveVersion::new(1, 7, 0) {
        write_byte(w, header.off_size)?;
    }

    write_byte(w, header.format as u8)?;

    if header.version >= ArchiveVersion::new(1, 15, 0) {
        write_byte(w, header.compression as u8)?;
    } else {
        // Pre-1.15: only none and gzip are valid; write compression level
        let level = match header.compression {
            CompressionAlgorithm::None => 0,
            CompressionAlgorithm::Gzip => 6,
            other => {
                return Err(Error::UnsupportedCompression(other as u8));
            }
        };
        write_int(w, level, header.int_size)?;
    }

    Ok(())
}

/// Write a TOC entry, up to and not including its data offset.
fn write_entry<W: Write>(w: &mut W, entry: &Entry, header: &Header) -> Result<()> {
    let int_size = header.int_size;
    let version = header.version;

    write_int(w, entry.dump_id, int_size)?;
    write_int(w, if entry.had_dumper { 1 } else { 0 }, int_size)?;
    write_string(w, Some(&entry.table_oid), int_size)?;
    write_string(w, Some(&entry.oid), int_size)?;
    write_string(w, entry.tag.as_deref(), int_size)?;
    write_string(w, Some(entry.desc.as_str()), int_size)?;

    if version >= ArchiveVersion::new(1, 11, 0) {
        write_int(w, entry.section.to_int(), int_size)?;
    }

    write_string(w, entry.defn.as_deref(), int_size)?;
    write_string(w, entry.drop_stmt.as_deref(), int_size)?;

    if version >= ArchiveVersion::new(1, 3, 0) {
        write_string(w, entry.copy_stmt.as_deref(), int_size)?;
    }

    if version >= ArchiveVersion::new(1, 6, 0) {
        write_string(w, entry.namespace.as_deref(), int_size)?;
    }

    if version >= ArchiveVersion::new(1, 10, 0) {
        write_string(w, entry.tablespace.as_deref(), int_size)?;
    }

    if version >= ArchiveVersion::new(1, 14, 0) {
        write_string(w, entry.tableam.as_deref(), int_size)?;
    }

    if version >= ArchiveVersion::new(1, 16, 0) {
        let rk = entry.relkind.map(|c| c as i32).unwrap_or(0);
        write_int(w, rk, int_size)?;
    }

    write_string(w, entry.owner.as_deref(), int_size)?;

    if version >= ArchiveVersion::new(1, 9, 0) {
        write_string(
            w,
            Some(if entry.with_oids { "true" } else { "false" }),
            int_size,
        )?;
    }

    if version >= ArchiveVersion::new(1, 5, 0) {
        for dep in &entry.dependencies {
            write_string(w, Some(&dep.to_string()), int_size)?;
        }
        // Terminate with NULL
        write_string(w, None, int_size)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;
    use crate::writer::ArchiveWriter;

    /// Read a whole archive in one pass, as `Dump::load` does.
    fn read_archive<R: Read>(r: &mut R) -> Result<ArchiveData> {
        crate::reader::ArchiveReader::from_reader(r)?.read_all()
    }

    /// Write a whole archive to `buf`, with the data offsets set.
    fn write_archive(buf: &mut Cursor<Vec<u8>>, archive: &ArchiveData) -> Result<()> {
        let writer = ArchiveWriter::seekable(buf, Format::Custom, &toc_of(archive))?;
        write_data(writer, archive).map(drop)
    }

    /// The TOC of `archive`, where an entry has data when the archive has
    /// data for it.
    fn toc_of(archive: &ArchiveData) -> ArchiveMetadata {
        let mut entries = archive.entries.clone();
        for entry in &mut entries {
            let id = entry.dump_id;
            entry.had_dumper = archive.data.contains_key(&id) || archive.blobs.contains_key(&id);
            entry.data_state = if entry.had_dumper {
                OffsetState::NotSet
            } else {
                OffsetState::NoData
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

    fn write_data<W: Write>(writer: ArchiveWriter<W>, archive: &ArchiveData) -> Result<W> {
        crate::writer::write_entries(writer, &archive.entries, &archive.data, &archive.blobs)
    }

    fn make_test_header() -> Header {
        Header {
            version: ArchiveVersion::new(1, 14, 0),
            int_size: 4,
            off_size: 8,
            format: Format::Custom,
            compression: CompressionAlgorithm::None,
        }
    }

    fn make_test_timestamp() -> Timestamp {
        Timestamp {
            second: 30,
            minute: 15,
            hour: 10,
            day: 25,
            month: 3,
            year: 2025,
            is_dst: 0,
        }
    }

    #[test]
    fn test_header_round_trip() {
        let header = make_test_header();
        let mut buf = Vec::new();
        write_header(&mut buf, &header).unwrap();

        let mut cursor = Cursor::new(&buf);
        let parsed = read_header(&mut cursor).unwrap();
        assert_eq!(parsed.version, header.version);
        assert_eq!(parsed.int_size, header.int_size);
        assert_eq!(parsed.off_size, header.off_size);
        assert_eq!(parsed.format, header.format);
        assert_eq!(parsed.compression, header.compression);
    }

    #[test]
    fn test_full_archive_round_trip_no_data() {
        let archive = ArchiveData {
            header: make_test_header(),
            timestamp: make_test_timestamp(),
            dbname: "testdb".to_string(),
            server_version: "17.0".to_string(),
            dump_version: "pg_dump (PostgreSQL) 17.0".to_string(),
            entries: vec![Entry {
                dump_id: 1,
                had_dumper: false,
                table_oid: "0".to_string(),
                oid: "0".to_string(),
                tag: Some("ENCODING".to_string()),
                desc: ObjectType::Encoding,
                section: Section::PreData,
                defn: Some("SET client_encoding = 'UTF8';\n".to_string()),
                drop_stmt: None,
                copy_stmt: None,
                namespace: None,
                tablespace: None,
                tableam: None,
                relkind: None,
                owner: None,
                with_oids: false,
                dependencies: vec![],
                data_state: OffsetState::NoData,
                offset: 0,
                filename: None,
            }],
            data: HashMap::new(),
            blobs: HashMap::new(),
        };

        let mut buf = Cursor::new(Vec::new());
        write_archive(&mut buf, &archive).unwrap();

        buf.seek(SeekFrom::Start(0)).unwrap();
        let parsed = read_archive(&mut buf).unwrap();

        assert_eq!(parsed.dbname, "testdb");
        assert_eq!(parsed.server_version, "17.0");
        assert_eq!(parsed.dump_version, "pg_dump (PostgreSQL) 17.0");
        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(parsed.entries[0].desc, ObjectType::Encoding);
        assert_eq!(
            parsed.entries[0].defn.as_deref(),
            Some("SET client_encoding = 'UTF8';\n")
        );
    }

    #[test]
    fn test_custom_reader_open() {
        // Build an archive with one no-data entry and one data entry
        let data_content = b"1\tAlice\t30\n2\tBob\t25\n";
        let mut archive = ArchiveData {
            header: make_test_header(),
            timestamp: make_test_timestamp(),
            dbname: "testdb".to_string(),
            server_version: "17.0".to_string(),
            dump_version: "pg_dump (PostgreSQL) 17.0".to_string(),
            entries: vec![
                Entry {
                    dump_id: 1,
                    had_dumper: false,
                    table_oid: "0".to_string(),
                    oid: "0".to_string(),
                    tag: Some("ENCODING".to_string()),
                    desc: ObjectType::Encoding,
                    section: Section::PreData,
                    defn: Some("SET client_encoding = 'UTF8';\n".to_string()),
                    drop_stmt: None,
                    copy_stmt: None,
                    namespace: None,
                    tablespace: None,
                    tableam: None,
                    relkind: None,
                    owner: None,
                    with_oids: false,
                    dependencies: vec![],
                    data_state: OffsetState::NoData,
                    offset: 0,
                    filename: None,
                },
                Entry {
                    dump_id: 2,
                    had_dumper: true,
                    table_oid: "16384".to_string(),
                    oid: "0".to_string(),
                    tag: Some("users".to_string()),
                    desc: ObjectType::TableData,
                    section: Section::Data,
                    defn: None,
                    drop_stmt: None,
                    copy_stmt: Some("COPY public.users (id, name, age) FROM stdin;\n".to_string()),
                    namespace: Some("public".to_string()),
                    tablespace: None,
                    tableam: None,
                    relkind: None,
                    owner: Some("postgres".to_string()),
                    with_oids: false,
                    dependencies: vec![],
                    data_state: OffsetState::NotSet,
                    offset: 0,
                    filename: None,
                },
            ],
            data: HashMap::new(),
            blobs: HashMap::new(),
        };
        archive.data.insert(2, data_content.to_vec());

        let mut buf = Cursor::new(Vec::new());
        write_archive(&mut buf, &archive).unwrap();

        // Open with CustomReader — should parse header + TOC only
        buf.seek(SeekFrom::Start(0)).unwrap();
        let reader = CustomReader::open(buf).unwrap();

        assert_eq!(reader.timestamp(), &make_test_timestamp());
        assert_eq!(reader.dbname(), "testdb");
        assert_eq!(reader.server_version(), "17.0");
        assert_eq!(reader.dump_version(), "pg_dump (PostgreSQL) 17.0");
        assert_eq!(reader.header().version, ArchiveVersion::new(1, 14, 0));
        assert_eq!(reader.entries().len(), 2);
        assert_eq!(reader.entries()[0].desc, ObjectType::Encoding);
        assert_eq!(reader.entries()[1].desc, ObjectType::TableData);
    }

    #[test]
    fn test_custom_reader_read_entry_data() {
        let data_content = b"1\tAlice\t30\n2\tBob\t25\n";
        let bytes = make_data_archive(make_test_header(), data_content);

        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        let result = reader.read_entry_data(1).unwrap();
        match result {
            Some(EntryData::Data(bytes)) => assert_eq!(bytes, data_content),
            other => panic!("expected Some(EntryData::Data), got {other:?}"),
        }
    }

    #[test]
    fn test_custom_reader_no_data_entry() {
        let archive = ArchiveData {
            header: make_test_header(),
            timestamp: make_test_timestamp(),
            dbname: "testdb".to_string(),
            server_version: "17.0".to_string(),
            dump_version: "pg_dump (PostgreSQL) 17.0".to_string(),
            entries: vec![Entry {
                dump_id: 1,
                had_dumper: false,
                table_oid: "0".to_string(),
                oid: "0".to_string(),
                tag: Some("ENCODING".to_string()),
                desc: ObjectType::Encoding,
                section: Section::PreData,
                defn: Some("SET client_encoding = 'UTF8';\n".to_string()),
                drop_stmt: None,
                copy_stmt: None,
                namespace: None,
                tablespace: None,
                tableam: None,
                relkind: None,
                owner: None,
                with_oids: false,
                dependencies: vec![],
                data_state: OffsetState::NoData,
                offset: 0,
                filename: None,
            }],
            data: HashMap::new(),
            blobs: HashMap::new(),
        };

        let mut buf = Cursor::new(Vec::new());
        write_archive(&mut buf, &archive).unwrap();

        buf.seek(SeekFrom::Start(0)).unwrap();
        let mut reader = CustomReader::open(buf).unwrap();

        let result = reader.read_entry_data(1).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_custom_reader_read_entry_reader() {
        let data_content = b"1\tAlice\t30\n2\tBob\t25\n";
        let bytes = make_data_archive(make_test_header(), data_content);

        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        let mut entry_reader = reader.read_entry_reader(1).unwrap().unwrap();
        let mut streamed = Vec::new();
        entry_reader.read_to_end(&mut streamed).unwrap();
        assert_eq!(streamed, data_content);
    }

    #[test]
    fn test_raw_entry_reader_remaining_bytes_in_chunk() {
        // Chunks are at most CHUNK_SIZE bytes: here two, the second short.
        let data = vec![b'x'; CHUNK_SIZE + 904];
        let bytes = make_data_archive(make_test_header(), &data);

        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        let mut entry_reader = reader.read_entry_reader(1).unwrap().unwrap();

        match &mut entry_reader {
            EntryReader::Raw(raw) => {
                assert_eq!(raw.remaining_bytes_in_chunk().unwrap(), CHUNK_SIZE);

                let mut first = vec![0u8; raw.remaining_bytes_in_chunk().unwrap()];
                raw.read_exact(&mut first).unwrap();
                assert!(first.iter().all(|b| *b == b'x'));

                assert_eq!(raw.remaining_bytes_in_chunk().unwrap(), 904);

                let mut second = vec![0u8; raw.remaining_bytes_in_chunk().unwrap()];
                raw.read_exact(&mut second).unwrap();
                assert!(second.iter().all(|b| *b == b'x'));

                assert_eq!(raw.remaining_bytes_in_chunk().unwrap(), 0);
            }
            EntryReader::Compressed(_) => panic!("expected raw entry reader"),
        }
    }

    #[test]
    fn test_custom_reader_into_dump() {
        use crate::Dump;

        let data_content = b"1\tAlice\t30\n2\tBob\t25\n";
        let archive_bytes = make_data_archive(make_test_header(), data_content);

        // Load via Dump (eager) for comparison
        let mut eager_cursor = Cursor::new(archive_bytes.clone());
        let eager_archive = read_archive(&mut eager_cursor).unwrap();
        let eager_dump = Dump::from_archive_data(eager_archive);

        // Load via CustomReader -> into_dump
        let lazy_reader = CustomReader::open(Cursor::new(archive_bytes)).unwrap();
        let lazy_dump = lazy_reader.into_dump().unwrap();

        assert_eq!(lazy_dump.dbname(), eager_dump.dbname());
        assert_eq!(lazy_dump.server_version(), eager_dump.server_version());
        assert_eq!(lazy_dump.entries().len(), eager_dump.entries().len());
        assert_eq!(
            lazy_dump.entry_data(1).unwrap(),
            eager_dump.entry_data(1).unwrap()
        );
    }

    fn make_test_header_gzip() -> Header {
        Header {
            version: ArchiveVersion::new(1, 15, 0),
            int_size: 4,
            off_size: 8,
            format: Format::Custom,
            compression: CompressionAlgorithm::Gzip,
        }
    }

    fn make_data_archive(header: Header, data: &[u8]) -> Vec<u8> {
        let mut archive = ArchiveData {
            header,
            timestamp: make_test_timestamp(),
            dbname: "testdb".to_string(),
            server_version: "17.0".to_string(),
            dump_version: "pg_dump (PostgreSQL) 17.0".to_string(),
            entries: vec![Entry {
                dump_id: 1,
                had_dumper: true,
                table_oid: "16384".to_string(),
                oid: "0".to_string(),
                tag: Some("users".to_string()),
                desc: ObjectType::TableData,
                section: Section::Data,
                defn: None,
                drop_stmt: None,
                copy_stmt: Some("COPY public.users (id, name, age) FROM stdin;\n".to_string()),
                namespace: Some("public".to_string()),
                tablespace: None,
                tableam: None,
                relkind: None,
                owner: Some("postgres".to_string()),
                with_oids: false,
                dependencies: vec![],
                data_state: OffsetState::NotSet,
                offset: 0,
                filename: None,
            }],
            data: HashMap::new(),
            blobs: HashMap::new(),
        };
        archive.data.insert(1, data.to_vec());
        let mut buf = Cursor::new(Vec::new());
        write_archive(&mut buf, &archive).unwrap();
        buf.into_inner()
    }

    fn make_blob_archive(header: Header) -> Vec<u8> {
        let mut archive = ArchiveData {
            header,
            timestamp: make_test_timestamp(),
            dbname: "testdb".to_string(),
            server_version: "17.0".to_string(),
            dump_version: "pg_dump (PostgreSQL) 17.0".to_string(),
            entries: vec![Entry {
                dump_id: 1,
                had_dumper: true,
                table_oid: "0".to_string(),
                oid: "0".to_string(),
                tag: None,
                desc: ObjectType::Blobs,
                section: Section::Data,
                defn: None,
                drop_stmt: None,
                copy_stmt: None,
                namespace: None,
                tablespace: None,
                tableam: None,
                relkind: None,
                owner: None,
                with_oids: false,
                dependencies: vec![],
                data_state: OffsetState::NotSet,
                offset: 0,
                filename: None,
            }],
            data: HashMap::new(),
            blobs: HashMap::new(),
        };
        archive.blobs.insert(
            1,
            vec![
                Blob {
                    oid: 100,
                    data: b"blob-content-A".to_vec(),
                },
                Blob {
                    oid: 200,
                    data: b"blob-content-B".to_vec(),
                },
            ],
        );
        let mut buf = Cursor::new(Vec::new());
        write_archive(&mut buf, &archive).unwrap();
        buf.into_inner()
    }

    #[test]
    fn test_custom_reader_read_entry_data_gzip() {
        let data_content = b"1\tAlice\t30\n2\tBob\t25\n";
        let bytes = make_data_archive(make_test_header_gzip(), data_content);

        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        let result = reader.read_entry_data(1).unwrap();
        match result {
            Some(EntryData::Data(decompressed)) => assert_eq!(decompressed, data_content),
            other => panic!("expected Some(EntryData::Data), got {other:?}"),
        }
    }

    #[test]
    fn test_custom_reader_read_entry_reader_compressed() {
        let data_content = b"1\tAlice\t30\n2\tBob\t25\n";
        let bytes = make_data_archive(make_test_header_gzip(), data_content);

        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        let mut entry_reader = reader.read_entry_reader(1).unwrap().unwrap();
        let mut streamed = Vec::new();
        entry_reader.read_to_end(&mut streamed).unwrap();
        assert_eq!(streamed, data_content);
    }

    #[test]
    fn test_custom_reader_read_entry_data_blobs() {
        let bytes = make_blob_archive(make_test_header());

        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        let result = reader.read_entry_data(1).unwrap();
        match result {
            Some(EntryData::Blobs(blobs)) => {
                assert_eq!(blobs.len(), 2);
                assert_eq!(blobs[0].oid, 100);
                assert_eq!(blobs[0].data, b"blob-content-A");
                assert_eq!(blobs[1].oid, 200);
                assert_eq!(blobs[1].data, b"blob-content-B");
            }
            other => panic!("expected Some(EntryData::Blobs), got {other:?}"),
        }
    }

    #[test]
    fn test_custom_reader_read_entry_reader_blobs_error() {
        let bytes = make_blob_archive(make_test_header());

        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        let err = reader.read_entry_reader(1).unwrap_err();
        assert!(
            matches!(err, Error::StreamingNotSupported(_)),
            "expected StreamingNotSupported, got {err:?}"
        );
    }

    #[test]
    fn test_custom_reader_read_entry_data_blobs_gzip_multiple_blobs() {
        let bytes = make_blob_archive(make_test_header_gzip());

        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        let result = reader.read_entry_data(1).unwrap();
        match result {
            Some(EntryData::Blobs(blobs)) => {
                assert_eq!(blobs.len(), 2);
                assert_eq!(blobs[0].oid, 100);
                assert_eq!(blobs[0].data, b"blob-content-A");
                assert_eq!(blobs[1].oid, 200);
                assert_eq!(blobs[1].data, b"blob-content-B");
            }
            other => panic!("expected Some(EntryData::Blobs), got {other:?}"),
        }
    }

    #[test]
    fn test_custom_reader_invalid_dump_id() {
        let bytes = make_data_archive(make_test_header(), b"data");

        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        let err = reader.read_entry_data(999).unwrap_err();
        assert!(
            matches!(err, Error::InvalidDumpId(999)),
            "expected InvalidDumpId(999), got {err:?}"
        );
        let err = reader.read_entry_reader(999).unwrap_err();
        assert!(
            matches!(err, Error::InvalidDumpId(999)),
            "expected InvalidDumpId(999), got {err:?}"
        );
    }

    #[test]
    fn test_full_archive_round_trip_with_data() {
        let data_content = b"1\tAlice\t30\n2\tBob\t25\n";
        let bytes = make_data_archive(make_test_header(), data_content);

        let mut cursor = Cursor::new(bytes);
        let parsed = read_archive(&mut cursor).unwrap();

        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(parsed.entries[0].data_state, OffsetState::Set);
        assert_eq!(parsed.data.get(&1).unwrap(), data_content);
    }

    /// Write `archive` as pg_dump does to a pipe: every TOC offset is
    /// `NotSet`, so a reader must find the data blocks by scanning.
    fn write_unpositioned(archive: &ArchiveData) -> Vec<u8> {
        let writer = ArchiveWriter::new(Vec::new(), Format::Custom, &toc_of(archive)).unwrap();
        write_data(writer, archive).unwrap()
    }

    /// A BLOBS entry (dump_id 1) followed by a TABLE DATA entry (dump_id 2),
    /// so that reading dump_id 2 must skip over the blobs block.
    fn make_unpositioned_archive() -> ArchiveData {
        let header = make_test_header_gzip();
        let mut archive =
            read_archive(&mut Cursor::new(make_blob_archive(header.clone()))).unwrap();
        let rows =
            read_archive(&mut Cursor::new(make_data_archive(header, b"1\tAlice\n"))).unwrap();
        let mut entry = rows.entries[0].clone();
        entry.dump_id = 2;
        archive.entries.push(entry);
        archive.data.insert(2, rows.data[&1].clone());
        for entry in &mut archive.entries {
            entry.data_state = OffsetState::NotSet;
            entry.offset = 0;
        }
        archive
    }

    #[test]
    fn test_read_archive_unpositioned_data_blocks() {
        let bytes = write_unpositioned(&make_unpositioned_archive());
        let parsed = read_archive(&mut Cursor::new(bytes)).unwrap();
        assert_eq!(parsed.blobs[&1].len(), 2);
        assert_eq!(parsed.data[&2], b"1\tAlice\n");
    }

    #[test]
    fn test_custom_reader_unpositioned_data_blocks() {
        let bytes = write_unpositioned(&make_unpositioned_archive());
        let mut reader = CustomReader::open(Cursor::new(bytes)).unwrap();
        match reader.read_entry_data(2).unwrap() {
            Some(EntryData::Data(d)) => assert_eq!(d, b"1\tAlice\n"),
            other => panic!("expected Data, got {other:?}"),
        }
        match reader.read_entry_data(1).unwrap() {
            Some(EntryData::Blobs(b)) => assert_eq!(b.len(), 2),
            other => panic!("expected Blobs, got {other:?}"),
        }
    }

    #[test]
    fn test_unpositioned_entry_without_block_is_error() {
        let mut archive = make_unpositioned_archive();
        let mut entry = archive.entries[1].clone();
        entry.dump_id = 3;
        archive.entries.push(entry);
        // The writer does not write a TOC entry with data and no block. The
        // last block is dump_id 3's, so cut it off an archive that has it.
        let without = write_unpositioned(&archive);
        archive.data.insert(3, b"2\tBob\n".to_vec());
        let mut bytes = write_unpositioned(&archive);
        bytes.truncate(without.len());
        assert!(matches!(
            read_archive(&mut Cursor::new(bytes)),
            Err(Error::DataIntegrity(_))
        ));
    }

    #[test]
    fn test_archive_reader_skips_the_rest_of_a_blobs_block() {
        use crate::reader::{ArchiveReader, DataKind};
        let bytes = write_unpositioned(&make_unpositioned_archive());
        let mut reader = ArchiveReader::from_reader(Cursor::new(bytes)).unwrap();
        {
            // Read one byte of the first large object, then stop.
            let item = reader.next_data().unwrap().unwrap();
            assert_eq!(item.entry.dump_id, 1);
            let DataKind::Blobs(mut blobs) = item.kind else {
                panic!("expected blobs");
            };
            let (oid, mut data) = blobs.next_blob().unwrap().unwrap();
            assert_eq!(oid, 100);
            let mut byte = [0u8; 1];
            data.read_exact(&mut byte).unwrap();
            assert_eq!(&byte, b"b");
        }
        {
            let item = reader.next_data().unwrap().unwrap();
            assert_eq!(item.entry.dump_id, 2);
            let DataKind::Table(mut data) = item.kind else {
                panic!("expected table data");
            };
            let mut rows = Vec::new();
            data.read_to_end(&mut rows).unwrap();
            assert_eq!(rows, b"1\tAlice\n");
        }
        assert!(reader.next_data().unwrap().is_none());
    }

    #[test]
    fn test_chunk_lengths_fit_in_a_one_byte_integer() {
        let mut out = Vec::new();
        let mut chunks = ChunkWriter::new(&mut out, 1);
        chunks.write_all(&[b'x'; 256]).unwrap();
        chunks.finish().unwrap();
        // Chunks of 255 and 1 bytes, then the terminator; each length is a
        // sign byte and one magnitude byte.
        assert_eq!(out.len(), 2 + 255 + 2 + 1 + 2);
        assert_eq!(&out[..2], [0, 255]);
    }
}
