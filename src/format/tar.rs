use std::collections::VecDeque;
use std::io::{BufReader, Read, Write};
use std::path::Path;

use crate::error::{Error, Result};
use crate::format::ArchiveMetadata;
use crate::format::directory;
use crate::header::Header;
use crate::types::{ArchiveData, BlockType, CompressionAlgorithm, Format, ObjectType};
use crate::writer::{ArchiveWriter, write_entries};

pub(crate) const TAR_BLOCK_SIZE: usize = 512;

/// Read the archive header and TOC of a tar archive without loading data.
///
/// pg_dump writes `toc.dat` as the first member, so only that member is read.
pub fn read_metadata(path: &Path) -> Result<ArchiveMetadata> {
    Ok(open_stream(BufReader::new(std::fs::File::open(path)?))?.0)
}

/// The data members of a tar archive, read in one pass.
///
/// pg_dump writes `toc.dat`, then a member for each entry with data in TOC
/// order, then `restore.sql`. A table's data is `<dump_id>.dat`. A BLOBS
/// entry is a `blob_<oid>.dat` member per large object, then
/// `blobs_<dump_id>.toc` (`blobs.toc` before PostgreSQL 17). libpgdump 2.x
/// wrote the blobs TOC member before the blob members, so that order is
/// also accepted.
///
/// [`Read`] gives the data of the current member. Data that is not read is
/// skipped.
pub(crate) struct TarStream<R> {
    input: R,
    /// Unread bytes of the current member's data.
    remaining: u64,
    /// Padding after the current member's data.
    padding: u64,
    /// The dump_id and stored blobs TOC filename of each BLOBS entry whose
    /// members are not read yet.
    blob_ids: VecDeque<(i32, Option<String>)>,
    blobs: Option<OpenBlobs>,
}

/// The members of the BLOBS entry that is being read.
struct OpenBlobs {
    dump_id: i32,
    /// The blobs TOC filename that the entry stores.
    toc_name: Option<String>,
    /// The OID of a blob member whose header is read already.
    first: Option<i32>,
    /// The OIDs still to come, when the blobs TOC came first.
    expected: Option<VecDeque<i32>>,
    /// The OIDs read, when the blob members come first. The blobs TOC at
    /// the end must list these OIDs.
    seen: Vec<i32>,
}

/// Read the TOC from `toc.dat`, which must be the first member, and return
/// it with a stream at the first data member.
pub(crate) fn open_stream<R: Read>(input: R) -> Result<(ArchiveMetadata, TarStream<R>)> {
    let mut stream = TarStream {
        input,
        remaining: 0,
        padding: 0,
        blob_ids: VecDeque::new(),
        blobs: None,
    };
    match stream.next_header()? {
        Some(name) if name == "toc.dat" => {}
        Some(name) => {
            return Err(Error::DataIntegrity(format!(
                "tar archive starts with '{name}', not toc.dat"
            )));
        }
        None => return Err(Error::DataIntegrity("empty tar archive".into())),
    }
    // Not sized from the header: its size field is untrusted input.
    let mut toc = Vec::new();
    stream.read_to_end(&mut toc)?;
    let metadata = directory::read_toc_data(&toc, Format::Tar)?;
    stream.blob_ids = metadata
        .entries
        .iter()
        .filter(|e| e.has_data() && e.desc == ObjectType::Blobs)
        .map(|e| (e.dump_id, e.filename.clone().filter(|n| !n.is_empty())))
        .collect();
    Ok((metadata, stream))
}

impl<R: Read> TarStream<R> {
    /// Skip the rest of the current member and read the next header.
    /// Returns the member name, or `None` at the end of the archive.
    fn next_header(&mut self) -> Result<Option<String>> {
        let skip = self.remaining + self.padding;
        let skipped = std::io::copy(&mut (&mut self.input).take(skip), &mut std::io::sink())?;
        if skipped != skip {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
        }
        self.remaining = 0;
        self.padding = 0;

        let mut header = [0u8; TAR_BLOCK_SIZE];
        let mut filled = 0;
        while filled < header.len() {
            match self.input.read(&mut header[filled..]) {
                Ok(0) if filled == 0 => return Ok(None),
                Ok(0) => return Err(Error::DataIntegrity("truncated tar header".into())),
                Ok(n) => filled += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
        // A zero block marks the end of the archive.
        if header.iter().all(|&b| b == 0) {
            return Ok(None);
        }
        let size = parse_tar_size(&header)?;
        self.remaining = size as u64;
        self.padding = padding(size) as u64;
        Ok(Some(parse_tar_name(&header)))
    }

    /// Skip the rest of the current entry's members, then start the next
    /// entry. Returns its kind and dump_id, or `None` at the end.
    pub(crate) fn next_block(&mut self) -> Result<Option<(BlockType, i32)>> {
        while self.next_blob()?.is_some() {}
        loop {
            let Some(name) = self.next_header()? else {
                return Ok(None);
            };
            if name == "restore.sql" {
                continue;
            }
            // Accept only the name that pg_dump writes: `01.dat` is not entry 1.
            if let Some(dump_id) = name
                .strip_suffix(".dat")
                .and_then(|n| n.parse::<i32>().ok())
                .filter(|id| name == format!("{id}.dat"))
            {
                return Ok(Some((BlockType::Data, dump_id)));
            }
            let (dump_id, toc_name) = self.blob_ids.pop_front().ok_or_else(|| unexpected(&name))?;
            let first = blob_member_oid(&name);
            let expected = match first {
                Some(_) => None,
                // The blobs TOC first: it lists the blob members to come.
                None if is_blobs_toc_for(&name, dump_id, toc_name.as_deref())? => {
                    Some(read_blob_toc_oids(&mut *self)?.into())
                }
                None => return Err(unexpected(&name)),
            };
            self.blobs = Some(OpenBlobs {
                dump_id,
                toc_name,
                first,
                expected,
                seen: Vec::new(),
            });
            return Ok(Some((BlockType::Blobs, dump_id)));
        }
    }

    /// Skip the rest of the current blob, then start the next blob of the
    /// current BLOBS entry. Returns its OID, or `None` after the last one.
    pub(crate) fn next_blob(&mut self) -> Result<Option<i32>> {
        let Some(open) = &mut self.blobs else {
            return Ok(None);
        };
        if let Some(oid) = open.first.take() {
            open.seen.push(oid);
            return Ok(Some(oid));
        }
        let want = match &mut open.expected {
            Some(oids) => match oids.pop_front() {
                Some(oid) => Some(oid),
                None => {
                    self.blobs = None;
                    return Ok(None);
                }
            },
            None => None,
        };
        let name = self
            .next_header()?
            .ok_or_else(|| Error::DataIntegrity("tar archive ends inside large objects".into()))?;
        let open = self.blobs.as_mut().expect("blobs are open");
        match (blob_member_oid(&name), want) {
            (Some(oid), Some(want)) if oid != want => Err(Error::DataIntegrity(format!(
                "tar member '{name}' is not the large object its blobs TOC lists next"
            ))),
            (Some(oid), Some(_)) => Ok(Some(oid)),
            (Some(oid), None) => {
                open.seen.push(oid);
                Ok(Some(oid))
            }
            (None, None) if is_blobs_toc_for(&name, open.dump_id, open.toc_name.as_deref())? => {
                let seen = std::mem::take(&mut open.seen);
                self.blobs = None;
                // The blobs TOC at the end must list the blob members read.
                if read_blob_toc_oids(&mut *self)? != seen {
                    return Err(Error::DataIntegrity(format!(
                        "blobs TOC '{name}' does not list the large objects in the archive"
                    )));
                }
                Ok(None)
            }
            _ => Err(unexpected(&name)),
        }
    }
}

impl<R: Read> Read for TarStream<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let max = buf
            .len()
            .min(usize::try_from(self.remaining).unwrap_or(usize::MAX));
        if max == 0 {
            return Ok(0);
        }
        let n = self.input.read(&mut buf[..max])?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        self.remaining -= n as u64;
        Ok(n)
    }
}

fn unexpected(name: &str) -> Error {
    Error::DataIntegrity(format!("unexpected tar member '{name}'"))
}

/// The OID in a `blob_<oid>.dat` member name. Accept only the name that
/// pg_dump writes: `blob_0100.dat` is not large object 100.
fn blob_member_oid(name: &str) -> Option<i32> {
    let oid: i32 = name
        .strip_prefix("blob_")?
        .strip_suffix(".dat")?
        .parse()
        .ok()?;
    (name == format!("blob_{oid}.dat")).then_some(oid)
}

/// Read a blobs TOC member and return its OIDs in order. Each line must name
/// the member `blob_<oid>.dat`, because tar members are not compressed.
fn read_blob_toc_oids<R: Read>(member: R) -> Result<Vec<i32>> {
    directory::parse_blob_toc(BufReader::new(member))?
        .into_iter()
        .map(|(oid, file)| {
            if file == format!("blob_{oid}.dat") {
                Ok(oid)
            } else {
                Err(Error::DataIntegrity(format!(
                    "blobs TOC names '{file}' for large object {oid}"
                )))
            }
        })
        .collect()
}

/// Whether `name` is the blobs TOC member of the BLOBS entry `dump_id`:
/// the filename that the entry stores, `blobs_<dump_id>.toc`, or
/// `blobs.toc`, which names no entry. The blobs TOC of another entry is an
/// error.
fn is_blobs_toc_for(name: &str, dump_id: i32, stored: Option<&str>) -> Result<bool> {
    if name == "blobs.toc" || stored == Some(name) {
        return Ok(true);
    }
    let id = name
        .strip_prefix("blobs_")
        .and_then(|n| n.strip_suffix(".toc"))
        .and_then(|n| n.parse::<i32>().ok());
    match id {
        None => Ok(false),
        Some(id) if id == dump_id => Ok(true),
        Some(id) => Err(Error::DataIntegrity(format!(
            "blobs TOC for dump_id {id} where dump_id {dump_id} was expected"
        ))),
    }
}

/// The padding after `size` bytes of member data, to the next block.
fn padding(size: usize) -> usize {
    (TAR_BLOCK_SIZE - size % TAR_BLOCK_SIZE) % TAR_BLOCK_SIZE
}

/// Write a tar format archive to the given path.
pub fn write_archive(path: &Path, archive: &ArchiveData) -> Result<()> {
    // Tar format does not support compression
    if archive.header.compression != CompressionAlgorithm::None {
        return Err(Error::UnsupportedCompression(
            archive.header.compression as u8,
        ));
    }

    // Write to a temp directory first, then bundle into tar
    let tmp = tempfile::TempDir::new().map_err(Error::Io)?;

    // Write the members as files, then put them together in order.
    let metadata = ArchiveMetadata {
        header: Header {
            format: Format::Tar,
            ..archive.header.clone()
        },
        timestamp: archive.timestamp.clone(),
        dbname: archive.dbname.clone(),
        server_version: archive.server_version.clone(),
        dump_version: archive.dump_version.clone(),
        entries: archive.entries.clone(),
    };
    let files = ArchiveWriter::tar_files(tmp.path(), &metadata)?;
    write_entries(files, &archive.entries, &archive.data, &archive.blobs)?;

    // Bundle directory contents into tar
    let file = std::fs::File::create(path)?;
    let mut writer = std::io::BufWriter::new(file);

    // Add toc.dat first
    let toc_data = std::fs::read(tmp.path().join("toc.dat"))?;
    write_tar_member(&mut writer, "toc.dat", &toc_data)?;

    // Add data files and blob files in TOC entry order. pg_restore reads tar
    // archives sequentially and fails if a data member comes before the member
    // of an earlier TOC entry. Tar archives are never compressed, so the
    // filenames have no compression suffix.
    for entry in &archive.entries {
        if archive.data.contains_key(&entry.dump_id) {
            let name = format!("{}.dat", entry.dump_id);
            let data = std::fs::read(tmp.path().join(&name))?;
            write_tar_member(&mut writer, &name, &data)?;
        }

        if let Some(blobs) = archive.blobs.get(&entry.dump_id) {
            // As pg_dump does: the blob members, then the blobs TOC.
            for blob in blobs {
                let name = format!("blob_{}.dat", blob.oid);
                let data = std::fs::read(tmp.path().join(&name))?;
                write_tar_member(&mut writer, &name, &data)?;
            }

            // pg_dump's name: the TOC stores <dump_id>.dat for this entry.
            let toc_name = directory::blobs_toc_name(entry.dump_id);
            let toc_data = std::fs::read(tmp.path().join(&toc_name))?;
            write_tar_member(&mut writer, &toc_name, &toc_data)?;
        }
    }

    // Write restore.sql placeholder
    let restore_sql = b"-- This file is included for convenience.\n-- Edit $$PATH$$ references to point to extracted files.\n";
    write_tar_member(&mut writer, "restore.sql", restore_sql)?;

    // EOF marker: two blocks of NULLs
    writer.write_all(&[0u8; TAR_BLOCK_SIZE * 2])?;
    writer.flush()?;

    Ok(())
}

// -- Tar parsing --

/// Extract the filename from a tar header.
fn parse_tar_name(header: &[u8]) -> String {
    let raw = &header[..100];
    let end = raw.iter().position(|&b| b == 0).unwrap_or(100);
    String::from_utf8_lossy(&raw[..end]).to_string()
}

/// Extract the file size from a tar header (octal ASCII at offset 124, 12 bytes).
fn parse_tar_size(header: &[u8]) -> Result<usize> {
    let raw = &header[124..136];
    let s = std::str::from_utf8(raw)
        .map_err(|_| Error::DataIntegrity("invalid tar size field".to_string()))?;
    let s = s.trim_matches(|c: char| c == '\0' || c == ' ');
    if s.is_empty() {
        return Ok(0);
    }
    usize::from_str_radix(s, 8)
        .map_err(|_| Error::DataIntegrity(format!("invalid tar size: '{s}'")))
}

// -- Tar writing --

/// Write a single tar member (header + data + padding).
fn write_tar_member<W: Write>(w: &mut W, name: &str, data: &[u8]) -> Result<()> {
    let header = build_tar_header(name, data.len())?;
    w.write_all(&header)?;
    w.write_all(data)?;

    // Pad to 512-byte boundary
    let padding = padding(data.len());
    if padding > 0 {
        w.write_all(&vec![0u8; padding])?;
    }

    Ok(())
}

/// Build a 512-byte POSIX ustar tar header.
fn build_tar_header(name: &str, size: usize) -> Result<[u8; TAR_BLOCK_SIZE]> {
    let mut header = [0u8; TAR_BLOCK_SIZE];

    // Filename (offset 0, 100 bytes)
    let name_bytes = name.as_bytes();
    let len = name_bytes.len().min(99);
    header[..len].copy_from_slice(&name_bytes[..len]);

    // File mode (offset 100, 8 bytes) — 0600
    write_octal(&mut header[100..108], 0o600, 7)?;

    // UID (offset 108, 8 bytes)
    write_octal(&mut header[108..116], 0, 7)?;

    // GID (offset 116, 8 bytes)
    write_octal(&mut header[116..124], 0, 7)?;

    // File size (offset 124, 12 bytes)
    write_octal(&mut header[124..136], size, 11)?;

    // Modify time (offset 136, 12 bytes) — use 0
    write_octal(&mut header[136..148], 0, 11)?;

    // Type flag (offset 156, 1 byte) — '0' = regular file
    header[156] = b'0';

    // Magic (offset 257, 6 bytes) — "ustar\0"
    header[257..263].copy_from_slice(b"ustar\0");

    // Version (offset 263, 2 bytes) — "00"
    header[263..265].copy_from_slice(b"00");

    // Compute checksum (offset 148, 8 bytes)
    // Per POSIX: checksum is computed with the checksum field treated as spaces
    header[148..156].copy_from_slice(b"        ");
    let checksum: u32 = header.iter().map(|&b| b as u32).sum();
    write_octal(&mut header[148..156], checksum as usize, 6)?;
    header[154] = 0;
    header[155] = b' ';

    Ok(header)
}

/// Write a value as zero-padded octal ASCII into a tar header field.
fn write_octal(buf: &mut [u8], value: usize, width: usize) -> Result<()> {
    let s = format!("{value:0>width$o}", width = width);
    let bytes = s.as_bytes();
    if bytes.len() > buf.len() - 1 {
        return Err(Error::DataIntegrity(format!(
            "tar header field overflow: {value} does not fit in {} octal bytes",
            buf.len() - 1
        )));
    }
    buf[..bytes.len()].copy_from_slice(bytes);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::reader::ArchiveReader;

    /// Read a whole archive, as `Dump::load` does.
    fn read_archive(path: &Path) -> Result<ArchiveData> {
        ArchiveReader::open(path)?.read_all()
    }

    use crate::entry::Entry;
    use crate::types::{Blob, ObjectType, OffsetState, Section, Timestamp};
    use crate::version::ArchiveVersion;

    fn make_test_header() -> Header {
        Header {
            version: ArchiveVersion::new(1, 14, 0),
            int_size: 4,
            off_size: 8,
            format: Format::Tar,
            compression: CompressionAlgorithm::None,
        }
    }

    #[test]
    fn test_tar_round_trip_with_data() {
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

        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();

        let parsed = read_archive(tmp.path()).unwrap();
        assert_eq!(parsed.dbname, "testdb");
        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(parsed.data.get(&1).unwrap(), data_content);

        // The TOC is also readable without loading the data members
        let metadata = read_metadata(tmp.path()).unwrap();
        assert_eq!(metadata.dbname, "testdb");
        assert_eq!(metadata.header.format, Format::Tar);
        assert_eq!(metadata.entries.len(), 1);
        assert_eq!(metadata.entries[0].tag.as_deref(), Some("users"));
    }

    #[test]
    fn test_tar_round_trip_with_blobs() {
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
                    oid: 100,
                    data: b"blob one".to_vec(),
                },
                Blob {
                    oid: 200,
                    data: b"blob two".to_vec(),
                },
            ],
        );

        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();

        let parsed = read_archive(tmp.path()).unwrap();
        let blobs = parsed.blobs.get(&1).unwrap();
        assert_eq!(blobs.len(), 2);
        assert_eq!(blobs[0].oid, 100);
        assert_eq!(blobs[0].data, b"blob one");
        assert_eq!(blobs[1].oid, 200);
        assert_eq!(blobs[1].data, b"blob two");

        // The members are in pg_dump's order.
        let members = tar_members(&std::fs::read(tmp.path()).unwrap());
        let names: Vec<&str> = members.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names,
            [
                "toc.dat",
                "blob_100.dat",
                "blob_200.dat",
                "blobs_1.toc",
                "restore.sql"
            ]
        );

        // libpgdump 2.x wrote the blobs TOC before the blob members.
        let mut old = Vec::new();
        for i in [0, 3, 1, 2, 4] {
            write_tar_member(&mut old, &members[i].0, &members[i].1).unwrap();
        }
        old.extend_from_slice(&[0u8; TAR_BLOCK_SIZE * 2]);
        let parsed = ArchiveReader::from_reader(old.as_slice())
            .unwrap()
            .read_all()
            .unwrap();
        let blobs: Vec<_> = parsed.blobs[&1]
            .iter()
            .map(|b| (b.oid, &b.data[..]))
            .collect();
        assert_eq!(blobs, [(100, &b"blob one"[..]), (200, &b"blob two"[..])]);
    }

    /// Write `members` as a tar file with the end-of-archive blocks.
    fn build_tar(members: &[(String, Vec<u8>)]) -> Vec<u8> {
        let mut out = Vec::new();
        for (name, data) in members {
            write_tar_member(&mut out, name, data).unwrap();
        }
        out.extend_from_slice(&[0u8; TAR_BLOCK_SIZE * 2]);
        out
    }

    #[test]
    fn test_tar_rejects_trailing_blobs_toc_with_missing_blob() {
        let archive = blobs_archive("blobs_1.toc");
        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();
        let mut members = tar_members(&std::fs::read(tmp.path()).unwrap());
        // Remove blob_200.dat; the trailing blobs TOC still lists it.
        members.retain(|(name, _)| name != "blob_200.dat");
        let result = ArchiveReader::from_reader(build_tar(&members).as_slice())
            .unwrap()
            .read_all();
        assert!(matches!(result, Err(Error::DataIntegrity(_))));
    }

    #[test]
    fn test_tar_rejects_blobs_toc_with_wrong_filename() {
        let archive = blobs_archive("blobs_1.toc");
        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();
        let mut members = tar_members(&std::fs::read(tmp.path()).unwrap());
        // The OIDs agree with the members, but the filename does not.
        for (name, data) in &mut members {
            if name == "blobs_1.toc" {
                *data = b"100 missing.dat\n200 blob_200.dat\n".to_vec();
            }
        }
        let result = ArchiveReader::from_reader(build_tar(&members).as_slice())
            .unwrap()
            .read_all();
        assert!(matches!(result, Err(Error::DataIntegrity(_))));
    }

    #[test]
    fn test_tar_round_trip_with_stored_blobs_toc_name() {
        // A tar archive uses pg_dump's member name, whatever the TOC held.
        let archive = blobs_archive("large_objects.toc");
        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();
        let parsed = read_archive(tmp.path()).unwrap();
        assert_eq!(parsed.blobs[&1].len(), 2);
        assert_eq!(parsed.entries[0].filename.as_deref(), Some("1.dat"));
    }

    #[test]
    fn test_tar_rejects_noncanonical_data_member_name() {
        let mut archive = blobs_archive("1.dat");
        archive.entries[0].desc = ObjectType::TableData;
        archive.blobs.clear();
        archive.data.insert(1, b"row\n".to_vec());
        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();
        let mut members = tar_members(&std::fs::read(tmp.path()).unwrap());
        for (name, _) in &mut members {
            if name == "1.dat" {
                *name = "01.dat".to_string();
            }
        }
        let result = ArchiveReader::from_reader(build_tar(&members).as_slice())
            .unwrap()
            .read_all();
        assert!(matches!(result, Err(Error::DataIntegrity(_))));
    }

    #[test]
    fn test_tar_rejects_noncanonical_blob_member_name() {
        let archive = blobs_archive("blobs_1.toc");
        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();
        let mut members = tar_members(&std::fs::read(tmp.path()).unwrap());
        for (name, _) in &mut members {
            if name == "blob_100.dat" {
                *name = "blob_0100.dat".to_string();
            }
        }
        let result = ArchiveReader::from_reader(build_tar(&members).as_slice())
            .unwrap()
            .read_all();
        assert!(matches!(result, Err(Error::DataIntegrity(_))));
    }

    #[test]
    fn test_tar_rejects_table_data_member_for_blobs_entry() {
        let archive = blobs_archive("blobs_1.toc");
        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();
        let mut members = tar_members(&std::fs::read(tmp.path()).unwrap());
        // Replace the blob members and the blobs TOC with a `1.dat` member.
        members.retain(|(name, _)| !name.starts_with("blob"));
        members.insert(1, ("1.dat".to_string(), b"row\n".to_vec()));
        let result = ArchiveReader::from_reader(build_tar(&members).as_slice())
            .unwrap()
            .read_all();
        assert!(matches!(result, Err(Error::DataIntegrity(_))));
    }

    #[test]
    fn test_tar_rejects_truncated_member() {
        let archive = blobs_archive("blobs_1.toc");
        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_archive(tmp.path(), &archive).unwrap();
        let bytes = std::fs::read(tmp.path()).unwrap();
        let members = tar_members(&bytes);
        // Cut restore.sql, which the reader skips, after its first byte.
        let before: usize = members[..members.len() - 1]
            .iter()
            .map(|(_, data)| TAR_BLOCK_SIZE + data.len() + padding(data.len()))
            .sum();
        let truncated = &bytes[..before + TAR_BLOCK_SIZE + 1];
        let result = ArchiveReader::from_reader(truncated).unwrap().read_all();
        assert!(result.is_err());
    }

    /// A BLOBS archive with two large objects and the given blobs TOC name.
    fn blobs_archive(toc_name: &str) -> ArchiveData {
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
                filename: Some(toc_name.to_string()),
            }],
            data: HashMap::new(),
            blobs: HashMap::new(),
        };
        archive.blobs.insert(
            1,
            vec![
                Blob {
                    oid: 100,
                    data: b"blob one".to_vec(),
                },
                Blob {
                    oid: 200,
                    data: b"blob two".to_vec(),
                },
            ],
        );
        archive
    }

    /// The name and data of each member of a tar file, in order.
    fn tar_members(bytes: &[u8]) -> Vec<(String, Vec<u8>)> {
        let mut members = Vec::new();
        let mut pos = 0;
        while let Some(header) = bytes.get(pos..pos + TAR_BLOCK_SIZE) {
            let name = parse_tar_name(header);
            if name.is_empty() {
                break;
            }
            let size = parse_tar_size(header).unwrap();
            pos += TAR_BLOCK_SIZE;
            members.push((name, bytes[pos..pos + size].to_vec()));
            pos += size + padding(size);
        }
        members
    }

    #[test]
    fn test_tar_header_checksum() {
        let header = build_tar_header("test.dat", 1024).unwrap();
        // Verify magic
        assert_eq!(&header[257..263], b"ustar\0");
        // Verify type flag
        assert_eq!(header[156], b'0');
    }

    #[test]
    fn test_parse_tar_size() {
        let mut header = [0u8; TAR_BLOCK_SIZE];
        // Write "00001750\0" at offset 124 (1000 in octal)
        header[124..133].copy_from_slice(b"00001750\0");
        assert_eq!(parse_tar_size(&header).unwrap(), 1000);
    }
}
