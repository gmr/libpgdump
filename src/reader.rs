//! Streaming reads: an archive's data, one entry at a time.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, Chain, Cursor, Read};
use std::path::{Path, PathBuf};

use crate::dump::{detect_file_format, format_from_magic};
use crate::entry::Entry;
use crate::error::{Error, Result};
use crate::format::custom::{self, CustomStream};
use crate::format::tar::{self, TarStream};
use crate::format::{ArchiveMetadata, directory};
use crate::types::{ArchiveData, Blob, BlockType, CompressionAlgorithm, Format, ObjectType};

/// The input, buffered, with the bytes read to detect the format put back
/// in front.
type Input<R> = Chain<Cursor<Vec<u8>>, BufReader<R>>;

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
pub struct ArchiveReader<R: Read = File> {
    metadata: ArchiveMetadata,
    /// The index in `metadata.entries` of each dump_id.
    index: HashMap<i32, usize>,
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
    Stream {
        stream: &'a mut dyn BlockStream,
        compression: CompressionAlgorithm,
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
            Blobs::Stream {
                stream,
                compression,
            } => match stream.next_blob()? {
                Some(oid) => Ok(Some((oid, decompress(*compression, &mut **stream)?))),
                None => Ok(None),
            },
            Blobs::Directory { dir, files } => match files.next() {
                Some((oid, name)) => Ok(Some((oid, open_data_file(dir, &name)?))),
                None => Ok(None),
            },
        }
    }
}

/// The data blocks of a single-stream archive: custom or tar.
///
/// [`Read`] gives the current table's or blob's data, as stored.
trait BlockStream: Read {
    /// Skip the rest of the current block, then start the next one.
    /// Returns its kind and dump_id, or `None` at the end of the archive.
    fn next_block(&mut self) -> Result<Option<(BlockType, i32)>>;
    /// Skip the rest of the current blob, then start the next blob of the
    /// current blobs block. Returns its OID, or `None` after the last one.
    fn next_blob(&mut self) -> Result<Option<i32>>;
}

impl<R: Read> BlockStream for CustomStream<R> {
    fn next_block(&mut self) -> Result<Option<(BlockType, i32)>> {
        CustomStream::next_block(self)
    }
    fn next_blob(&mut self) -> Result<Option<i32>> {
        CustomStream::next_blob(self)
    }
}

impl<R: Read> BlockStream for TarStream<R> {
    fn next_block(&mut self) -> Result<Option<(BlockType, i32)>> {
        TarStream::next_block(self)
    }
    fn next_blob(&mut self) -> Result<Option<i32>> {
        TarStream::next_blob(self)
    }
}

enum Source<R: Read> {
    Custom(CustomStream<Input<R>>),
    Tar(TarStream<Input<R>>),
    Directory { dir: PathBuf, next: usize },
}

impl ArchiveReader<File> {
    /// Open an archive file or directory, and read its TOC.
    ///
    /// The format is detected as [`Dump::load`](crate::Dump::load) does.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref();
        if detect_file_format(path)? == Format::Directory {
            let source = Source::Directory {
                dir: path.to_path_buf(),
                next: 0,
            };
            return Ok(Self::new(directory::read_metadata(path)?, source));
        }
        Self::from_reader(File::open(path)?)
    }
}

impl<R: Read> ArchiveReader<R> {
    /// Read a custom or tar archive from `reader`, and read its TOC.
    ///
    /// `reader` does not need to support seeking, and is buffered here. A
    /// directory archive is not a single stream; use
    /// [`open`](ArchiveReader::open) for it.
    pub fn from_reader(reader: R) -> Result<Self> {
        let mut reader = BufReader::new(reader);
        // Enough bytes to see the custom magic or the tar header's "ustar".
        let mut head = Vec::with_capacity(tar::TAR_BLOCK_SIZE);
        (&mut reader)
            .take(tar::TAR_BLOCK_SIZE as u64)
            .read_to_end(&mut head)?;
        let format = format_from_magic(&head);
        let mut input = Cursor::new(head).chain(reader);

        if format == Format::Tar {
            let (metadata, stream) = tar::open_stream(input)?;
            return Ok(Self::new(metadata, Source::Tar(stream)));
        }
        let metadata = custom::read_metadata(&mut input)?;
        let stream = CustomStream::new(input, metadata.header.int_size);
        Ok(Self::new(metadata, Source::Custom(stream)))
    }

    fn new(metadata: ArchiveMetadata, source: Source<R>) -> Self {
        let index = (metadata.entries.iter().enumerate())
            .map(|(i, e)| (e.dump_id, i))
            .collect();
        Self {
            metadata,
            index,
            source,
        }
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
        let entries = &self.metadata.entries;
        let stream: &mut dyn BlockStream = match &mut self.source {
            Source::Custom(stream) => stream,
            Source::Tar(stream) => stream,
            Source::Directory { dir, next } => {
                let Some(offset) = entries[*next..].iter().position(Entry::has_data) else {
                    *next = entries.len();
                    return Ok(None);
                };
                let entry = &entries[*next + offset];
                *next += offset + 1;
                let filename = entry.filename.as_deref().unwrap_or_default();
                let kind = if entry.desc == ObjectType::Blobs {
                    let files = directory::read_blob_toc(dir, filename)?.into_iter();
                    DataKind::Blobs(BlobReader(Blobs::Directory { dir, files }))
                } else {
                    DataKind::Table(open_data_file(dir, filename)?)
                };
                return Ok(Some(DataItem { entry, kind }));
            }
        };
        let Some((block_type, dump_id)) = stream.next_block()? else {
            return Ok(None);
        };
        let entry = self
            .index
            .get(&dump_id)
            .map(|&i| &entries[i])
            .ok_or_else(|| {
                Error::DataIntegrity(format!(
                    "data for dump_id {dump_id}, which is not in the TOC"
                ))
            })?;
        // Table data for a BLOBS entry does not supply its large objects.
        if (block_type == BlockType::Blobs) != (entry.desc == ObjectType::Blobs) {
            return Err(Error::DataIntegrity(format!(
                "{block_type:?} block for dump_id {dump_id}, which is a {} entry",
                entry.desc.as_str()
            )));
        }
        let compression = self.metadata.header.compression;
        let kind = match block_type {
            BlockType::Data => DataKind::Table(decompress(compression, stream)?),
            BlockType::Blobs => DataKind::Blobs(BlobReader(Blobs::Stream {
                stream,
                compression,
            })),
        };
        Ok(Some(DataItem { entry, kind }))
    }

    /// Read all of the remaining data into memory, and check that every
    /// entry that should have data has it.
    pub(crate) fn read_all(mut self) -> Result<ArchiveData> {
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
            e.has_data() && !data.contains_key(&e.dump_id) && !blobs.contains_key(&e.dump_id)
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
