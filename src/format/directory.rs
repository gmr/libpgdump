use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Cursor, Read, Write};
use std::path::{Path, PathBuf};

use crate::compress;
use crate::constants::MAGIC;
use crate::entry::Entry;
use crate::error::{Error, Result};
use crate::format::{ArchiveMetadata, custom};
use crate::header::Header;
use crate::io::primitives::{read_byte, read_int, read_string, read_timestamp, write_string};
use crate::types::{CompressionAlgorithm, Format, ObjectType, OffsetState, Section};
use crate::version::{ArchiveVersion, MAX_VERSION, MIN_VERSION};
use crate::writer::{BlobSink, DataSink};
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;

/// Read only archive metadata (header and TOC) from a directory archive.
pub fn read_metadata(dir: &Path) -> Result<ArchiveMetadata> {
    let toc_path = dir.join("toc.dat");
    if !toc_path.exists() {
        return Err(Error::InvalidHeader(format!(
            "toc.dat not found in {}",
            dir.display()
        )));
    }

    let toc_data = fs::read(&toc_path)?;
    read_toc_data(&toc_data, Format::Directory)
}

pub(crate) fn read_toc_data(toc_data: &[u8], format: Format) -> Result<ArchiveMetadata> {
    let mut r = Cursor::new(toc_data);

    let header = read_header(&mut r)?;
    let int_size = header.int_size;

    let timestamp = read_timestamp(&mut r, int_size)?;
    let dbname = read_string(&mut r, int_size)?.unwrap_or_default();
    let server_version = read_string(&mut r, int_size)?.unwrap_or_default();
    let dump_version = read_string(&mut r, int_size)?.unwrap_or_default();

    let toc_count = read_int(&mut r, int_size)?;
    if toc_count < 0 {
        return Err(Error::DataIntegrity(format!(
            "invalid TOC entry count: {toc_count}"
        )));
    }

    // Not sized from toc_count: it is untrusted input.
    let mut entries = Vec::new();
    for _ in 0..toc_count {
        entries.push(read_entry(&mut r, &header)?);
    }

    Ok(ArchiveMetadata {
        // toc.dat stores archTar(3), override to caller format.
        header: Header { format, ..header },
        timestamp,
        dbname,
        server_version,
        dump_version,
        entries,
    })
}

// -- Header reading/writing --

fn read_header<R: Read>(r: &mut R) -> Result<Header> {
    let mut magic = [0u8; 5];
    r.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(Error::InvalidHeader(format!(
            "invalid magic bytes: expected PGDMP, got {:?}",
            String::from_utf8_lossy(&magic)
        )));
    }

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
    // Directory format toc.dat stores archTar(3); accept both tar and directory
    let format = match format_byte {
        3 => Format::Tar, // will be overridden to Directory by caller
        5 => Format::Directory,
        _ => Format::from_byte(format_byte).ok_or(Error::UnsupportedFormat(format_byte))?,
    };

    let compression = if version >= ArchiveVersion::new(1, 15, 0) {
        let comp_byte = read_byte(r)?;
        CompressionAlgorithm::from_byte(comp_byte)
            .ok_or(Error::UnsupportedCompression(comp_byte))?
    } else {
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

// -- Entry reading/writing --

fn read_entry<R: Read>(r: &mut R, header: &Header) -> Result<Entry> {
    let int_size = header.int_size;
    let version = header.version;

    let dump_id = read_int(r, int_size)?;
    let had_dumper = read_int(r, int_size)? != 0;
    let table_oid = read_string(r, int_size)?.unwrap_or_else(|| "0".to_string());
    let oid = read_string(r, int_size)?.unwrap_or_else(|| "0".to_string());
    let tag = read_string(r, int_size)?;
    let desc: ObjectType = read_string(r, int_size)?
        .ok_or_else(|| Error::DataIntegrity("entry has no descriptor".into()))?
        .into();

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

    // Directory format extra TOC data: filename string. pg_dump stores an
    // empty string for entries with no data file; treat that as no filename.
    let filename = read_string(r, int_size)?.filter(|name| !name.is_empty());

    let data_state = if filename.is_some() {
        OffsetState::NotSet
    } else {
        OffsetState::NoData
    };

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
        offset: 0,
        filename,
    })
}

// -- Data file reading/writing --

/// Try to find a data file with any compression extension.
pub(crate) fn find_data_file(
    dir: &Path,
    base_name: &str,
) -> Option<(PathBuf, CompressionAlgorithm)> {
    ALGORITHMS.into_iter().find_map(|alg| {
        let path = dir.join(format!("{base_name}{}", suffix(alg)));
        path.exists().then_some((path, alg))
    })
}

const ALGORITHMS: [CompressionAlgorithm; 4] = [
    CompressionAlgorithm::None,
    CompressionAlgorithm::Gzip,
    CompressionAlgorithm::Lz4,
    CompressionAlgorithm::Zstd,
];

/// The file extension of a data file compressed with `compression`.
fn suffix(compression: CompressionAlgorithm) -> &'static str {
    match compression {
        CompressionAlgorithm::None => "",
        CompressionAlgorithm::Gzip => ".gz",
        CompressionAlgorithm::Lz4 => ".lz4",
        CompressionAlgorithm::Zstd => ".zst",
    }
}

/// The blobs TOC filename that pg_dump 17 and later gives a BLOBS entry.
pub(crate) fn blobs_toc_name(dump_id: i32) -> String {
    format!("blobs_{dump_id}.toc")
}

/// Parse a blobs TOC file into the OID and data file name of each large
/// object. Each line is `<oid> <filename>`.
pub(crate) fn read_blob_toc(dir: &Path, toc_filename: &str) -> Result<Vec<(i32, String)>> {
    let toc_path = dir.join(toc_filename);
    if !toc_path.exists() {
        return Err(Error::DataIntegrity(format!(
            "blob TOC file not found: {toc_filename} in {}",
            dir.display()
        )));
    }

    parse_blob_toc(BufReader::new(fs::File::open(&toc_path)?))
}

/// Parse the lines of a blobs TOC.
pub(crate) fn parse_blob_toc<R: BufRead>(toc: R) -> Result<Vec<(i32, String)>> {
    let mut blobs = Vec::new();
    for line in toc.lines() {
        let line = line?;
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(2, ' ');
        let oid: i32 = parts
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| Error::DataIntegrity(format!("invalid blob TOC line: {line}")))?;
        let blob_filename = parts
            .next()
            .ok_or_else(|| Error::DataIntegrity(format!("missing blob filename: {line}")))?;
        blobs.push((oid, blob_filename.to_string()));
    }
    Ok(blobs)
}

/// Wrap `reader` to decompress a data file.
///
/// Directory format files use gzip framing (not raw zlib), so `.gz` files
/// use `GzDecoder`, and other files the standard compress module.
pub(crate) fn file_decompressor<'a, R: Read + 'a>(
    compression: CompressionAlgorithm,
    reader: R,
) -> Result<Box<dyn Read + 'a>> {
    match compression {
        CompressionAlgorithm::Gzip => Ok(Box::new(GzDecoder::new(reader))),
        _ => compress::decompressor(compression, reader),
    }
}

/// Wrap `writer` to compress a data file, with the gzip framing of
/// [`file_decompressor`].
fn file_compressor<'a, W: Write + 'a>(
    compression: CompressionAlgorithm,
    writer: W,
) -> Result<Box<dyn compress::Compressor<W> + 'a>> {
    match compression {
        CompressionAlgorithm::Gzip => Ok(Box::new(GzEncoder::new(
            writer,
            flate2::Compression::default(),
        ))),
        _ => compress::compressor(compression, writer),
    }
}

/// Writes a directory archive: a file for each entry's data, then
/// `toc.dat`.
///
/// It also writes the files of a tar archive, for the tar writer to put
/// together. The two differ only in the filename that the TOC stores for a
/// BLOBS entry.
pub(crate) struct DirectoryWriter {
    dir: PathBuf,
    compression: CompressionAlgorithm,
    /// The contents of `toc.dat`, which [`finish`](Self::finish) writes.
    toc: Vec<u8>,
    /// The blobs TOC filename of each BLOBS entry with data.
    blob_tocs: HashMap<i32, String>,
}

impl DirectoryWriter {
    /// Make `dir` when it does not exist, and prepare `toc.dat`.
    ///
    /// Data files get the names that pg_dump gives them, not the names the
    /// TOC entries hold: `<dump_id>.dat` for table data, and the blobs TOC
    /// name from [`blob_toc_filename`].
    pub(crate) fn create(dir: &Path, metadata: &ArchiveMetadata, format: Format) -> Result<Self> {
        // toc.dat stores archTar(3), for directory archives also.
        let header = Header {
            format: Format::Tar,
            ..metadata.header.clone()
        };
        let mut toc = Vec::new();
        custom::write_toc_start(&mut toc, &header, metadata)?;
        let mut blob_tocs = HashMap::new();
        for entry in &metadata.entries {
            let data_name = format!("{}.dat", entry.dump_id);
            let filename = if !entry.has_data() {
                // pg_restore's _ReadExtraToc calls strlen() on this value,
                // so an entry with no data file has an empty string.
                String::new()
            } else if entry.desc == ObjectType::Blobs {
                // pg_restore opens a directory archive's blobs TOC by the
                // stored name. A tar archive stores <dump_id>.dat, as for
                // every entry with data, and its blobs TOC member has
                // pg_dump's name.
                let toc_name = if format == Format::Directory {
                    blob_toc_filename(entry, header.version)?
                } else {
                    blobs_toc_name(entry.dump_id)
                };
                blob_tocs.insert(entry.dump_id, toc_name.clone());
                if format == Format::Directory {
                    toc_name
                } else {
                    data_name
                }
            } else {
                data_name
            };
            custom::write_entry(&mut toc, entry, &header)?;
            write_string(&mut toc, Some(&filename), header.int_size)?;
        }
        fs::create_dir_all(dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            compression: header.compression,
            toc,
            blob_tocs,
        })
    }

    /// Create the data file of `dump_id`.
    pub(crate) fn table_data(&mut self, dump_id: i32) -> Result<DataFile> {
        let name = format!("{dump_id}.dat{}", suffix(self.compression));
        DataFile::create(&self.dir.join(name), self.compression)
    }

    /// Create the blobs TOC file of `dump_id`.
    pub(crate) fn blobs(&mut self, dump_id: i32) -> Result<BlobFiles<'_>> {
        let toc = File::create(self.dir.join(&self.blob_tocs[&dump_id]))?;
        Ok(BlobFiles {
            dir: &self.dir,
            compression: self.compression,
            toc: BufWriter::new(toc),
        })
    }

    /// Write `toc.dat`.
    pub(crate) fn finish(self) -> Result<()> {
        fs::write(self.dir.join("toc.dat"), &self.toc)?;
        Ok(())
    }
}

/// One compressed data file.
pub(crate) struct DataFile(Box<dyn compress::Compressor<BufWriter<File>>>);

impl DataFile {
    fn create(path: &Path, compression: CompressionAlgorithm) -> Result<Self> {
        let file = BufWriter::new(File::create(path)?);
        Ok(Self(file_compressor(compression, file)?))
    }
}

impl Write for DataFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

impl DataSink for DataFile {
    fn finish(self: Box<Self>) -> Result<()> {
        self.0
            .finish()?
            .into_inner()
            .map_err(|e| Error::Io(e.into_error()))?;
        Ok(())
    }
}

/// The large objects of one BLOBS entry: a file for each, and the blobs TOC
/// file that lists them.
pub(crate) struct BlobFiles<'a> {
    dir: &'a Path,
    compression: CompressionAlgorithm,
    toc: BufWriter<File>,
}

impl BlobSink for BlobFiles<'_> {
    fn add(&mut self, oid: i32, data: &mut dyn Read) -> Result<()> {
        let base = format!("blob_{oid}.dat");
        let path = self.dir.join(format!("{base}{}", suffix(self.compression)));
        let mut file = Box::new(DataFile::create(&path, self.compression)?);
        std::io::copy(data, &mut file)?;
        file.finish()?;
        // Each TOC line is "<oid> <filename>", without the compression suffix.
        writeln!(self.toc, "{oid} {base}")?;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<()> {
        self.toc
            .into_inner()
            .map_err(|e| Error::Io(e.into_error()))?;
        Ok(())
    }
}

/// Name of the blob TOC file for a BLOBS entry.
///
/// pg_restore opens the name stored in the TOC entry, so keep it: PostgreSQL 16
/// and earlier write `blobs.toc`, 17 and later `blobs_<dumpid>.toc`. Entries
/// with no stored name get the form of the archive `version`: pg_restore before
/// 17 (archive versions before 1.16) always opens `blobs.toc`.
///
/// The name comes from the archive being read, so it is rejected unless it is a
/// single plain filename; otherwise it could write outside the output directory.
/// A name that could also be a data, blob, `toc.dat` or `restore.sql` file is
/// rejected too, because a reader could not tell the two files apart.
///
/// The tar format stores `<dumpid>.dat` for each entry with data, BLOBS
/// entries too. That name is not the blob TOC file, so it gets the default form.
pub(crate) fn blob_toc_filename(entry: &Entry, version: ArchiveVersion) -> Result<String> {
    let name = match entry.filename.as_deref() {
        Some(name) if !name.is_empty() && name != format!("{}.dat", entry.dump_id) => name,
        _ if version < ArchiveVersion::new(1, 16, 0) => return Ok("blobs.toc".to_string()),
        _ => return Ok(blobs_toc_name(entry.dump_id)),
    };

    let base = ALGORITHMS[1..]
        .iter()
        .find_map(|&alg| name.strip_suffix(suffix(alg)))
        .unwrap_or(name);
    if base.ends_with(".dat") || name == "restore.sql" {
        return Err(Error::DataIntegrity(format!(
            "blob TOC filename {name} can collide with another archive file"
        )));
    }

    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(std::path::Component::Normal(_)), None) => Ok(name.to_string()),
        _ => Err(Error::DataIntegrity(format!(
            "unsafe blob TOC filename: {name}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reader::ArchiveReader;
    use std::collections::HashMap;

    use crate::types::{ArchiveData, Blob};
    use crate::writer::{ArchiveWriter, toc_of, write_entries};

    /// Write a whole archive, as `Dump::save` does.
    fn write_archive(dir: &Path, archive: &ArchiveData) -> Result<()> {
        let toc = toc_of(archive);
        let writer = ArchiveWriter::create(dir, Format::Directory, &toc)?;
        write_entries(writer, &archive.entries, &archive.data, &archive.blobs)
    }

    /// Read a whole archive, as `Dump::load` does.
    fn read_archive(dir: &Path) -> Result<ArchiveData> {
        ArchiveReader::open(dir)?.read_all()
    }

    use crate::types::OffsetState;
    use crate::types::Timestamp;

    fn make_test_header() -> Header {
        Header {
            version: ArchiveVersion::new(1, 14, 0),
            int_size: 4,
            off_size: 8,
            format: Format::Directory,
            compression: CompressionAlgorithm::None,
        }
    }

    #[test]
    fn test_directory_round_trip_no_data() {
        let archive = ArchiveData {
            header: make_test_header(),
            timestamp: Timestamp {
                second: 0,
                minute: 0,
                hour: 0,
                day: 1,
                month: 0,
                year: 125,
                is_dst: 0,
            },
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

        let tmp = tempfile::TempDir::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();

        let parsed = read_archive(tmp.path()).unwrap();
        assert_eq!(parsed.dbname, "testdb");
        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(parsed.entries[0].desc, ObjectType::Encoding);
    }

    #[test]
    fn test_directory_round_trip_unknown_desc() {
        let archive = ArchiveData {
            header: make_test_header(),
            timestamp: Timestamp {
                second: 0,
                minute: 0,
                hour: 0,
                day: 1,
                month: 0,
                year: 125,
                is_dst: 0,
            },
            dbname: "testdb".to_string(),
            server_version: "17.0".to_string(),
            dump_version: "pg_dump (PostgreSQL) 17.0".to_string(),
            entries: vec![Entry {
                dump_id: 1,
                had_dumper: false,
                table_oid: "0".to_string(),
                oid: "0".to_string(),
                tag: Some("future_thing".to_string()),
                desc: ObjectType::Other("FUTURE TYPE".into()),
                section: Section::None,
                defn: Some("CREATE FUTURE TYPE future_thing;\n".to_string()),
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

        let tmp = tempfile::TempDir::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();

        let parsed = read_archive(tmp.path()).unwrap();
        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(
            parsed.entries[0].desc,
            ObjectType::Other("FUTURE TYPE".into())
        );
    }

    #[test]
    fn test_directory_round_trip_with_data() {
        let data_content = b"1\tAlice\t30\n2\tBob\t25\n";

        let mut archive = ArchiveData {
            header: make_test_header(),
            timestamp: Timestamp {
                second: 0,
                minute: 0,
                hour: 0,
                day: 1,
                month: 0,
                year: 125,
                is_dst: 0,
            },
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
                filename: Some("1.dat".to_string()),
            }],
            data: HashMap::new(),
            blobs: HashMap::new(),
        };
        archive.data.insert(1, data_content.to_vec());

        let tmp = tempfile::TempDir::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();

        // Verify files exist
        assert!(tmp.path().join("toc.dat").exists());
        assert!(tmp.path().join("1.dat").exists());

        let parsed = read_archive(tmp.path()).unwrap();
        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(parsed.data.get(&1).unwrap(), data_content);

        // A data file named in toc.dat but missing on disk is an error,
        // not an entry that silently has no data.
        fs::remove_file(tmp.path().join("1.dat")).unwrap();
        assert!(matches!(
            read_archive(tmp.path()),
            Err(Error::DataIntegrity(_))
        ));
    }

    #[test]
    fn test_directory_round_trip_with_blobs() {
        let mut archive = ArchiveData {
            header: make_test_header(),
            timestamp: Timestamp {
                second: 0,
                minute: 0,
                hour: 0,
                day: 1,
                month: 0,
                year: 125,
                is_dst: 0,
            },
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
                filename: Some("blobs_1.toc".to_string()),
            }],
            data: HashMap::new(),
            blobs: HashMap::new(),
        };
        archive.blobs.insert(
            1,
            vec![
                Blob {
                    oid: 16601,
                    data: b"blob content 1".to_vec(),
                },
                Blob {
                    oid: 16602,
                    data: b"blob content 2".to_vec(),
                },
            ],
        );

        let tmp = tempfile::TempDir::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();

        // Verify files exist
        assert!(tmp.path().join("blobs_1.toc").exists());
        assert!(tmp.path().join("blob_16601.dat").exists());
        assert!(tmp.path().join("blob_16602.dat").exists());

        let parsed = read_archive(tmp.path()).unwrap();
        let blobs = parsed.blobs.get(&1).unwrap();
        assert_eq!(blobs.len(), 2);
        assert_eq!(blobs[0].oid, 16601);
        assert_eq!(blobs[0].data, b"blob content 1");
        assert_eq!(blobs[1].oid, 16602);
        assert_eq!(blobs[1].data, b"blob content 2");
    }

    /// Regression test: PostgreSQL 16 and earlier name the blob TOC file
    /// `blobs.toc`. Writing `blobs_<dumpid>.toc` instead leaves pg_restore
    /// looking for a file that is not there.
    #[test]
    fn test_directory_blob_toc_keeps_entry_filename() {
        let mut archive = ArchiveData {
            header: make_test_header(),
            timestamp: Timestamp {
                second: 0,
                minute: 0,
                hour: 0,
                day: 1,
                month: 0,
                year: 125,
                is_dst: 0,
            },
            dbname: "testdb".to_string(),
            server_version: "16.0".to_string(),
            dump_version: "pg_dump (PostgreSQL) 16.0".to_string(),
            entries: vec![Entry {
                dump_id: 3413,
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
                filename: Some("blobs.toc".to_string()),
            }],
            data: HashMap::new(),
            blobs: HashMap::new(),
        };
        archive.blobs.insert(
            3413,
            vec![Blob {
                oid: 16391,
                data: b"blob content".to_vec(),
            }],
        );

        let tmp = tempfile::TempDir::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();

        assert!(tmp.path().join("blobs.toc").exists());
        assert!(!tmp.path().join("blobs_3413.toc").exists());

        let parsed = read_archive(tmp.path()).unwrap();
        let blobs = parsed.blobs.get(&3413).unwrap();
        assert_eq!(blobs.len(), 1);
        assert_eq!(blobs[0].data, b"blob content");
    }

    /// A blob TOC filename from the archive must not escape the output
    /// directory or collide with another archive file.
    #[test]
    fn test_blob_toc_filename_rejects_path_traversal() {
        let mut entry = Entry {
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
            filename: Some("blobs.toc".to_string()),
        };
        let v15 = ArchiveVersion::new(1, 15, 0);
        let v16 = ArchiveVersion::new(1, 16, 0);
        assert_eq!(blob_toc_filename(&entry, v16).unwrap(), "blobs.toc");

        entry.filename = None;
        assert_eq!(blob_toc_filename(&entry, v16).unwrap(), "blobs_1.toc");
        assert_eq!(blob_toc_filename(&entry, v15).unwrap(), "blobs.toc");

        // The tar format stores <dumpid>.dat for BLOBS entries.
        entry.filename = Some("1.dat".to_string());
        assert_eq!(blob_toc_filename(&entry, v16).unwrap(), "blobs_1.toc");
        assert_eq!(blob_toc_filename(&entry, v15).unwrap(), "blobs.toc");

        for name in [
            "../escape.toc",
            "/etc/passwd",
            "sub/blobs.toc",
            "blob_300.dat",
            "300.dat.gz",
            "toc.dat",
            "restore.sql",
        ] {
            entry.filename = Some(name.to_string());
            assert!(
                blob_toc_filename(&entry, v16).is_err(),
                "expected {name} to be rejected"
            );
        }
    }
}
