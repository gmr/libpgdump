# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

libpgdump is a Rust library for reading and writing PostgreSQL dump files. Supports all three pg_dump formats: custom (`-Fc`), directory (`-Fd`), and tar (`-Ft`). All four compression algorithms are supported: none, gzip, lz4, zstd (tar format does not support compression).

## Build Commands

```
cargo build
cargo test
cargo test <test_name>    # run a single test
cargo clippy              # lint
cargo fmt                 # format
cargo doc --no-deps       # build docs
just check                # fmt-check + lint + test
just bootstrap            # generate test fixtures (requires Docker)
```

## Architecture

The public API is `Dump::load(path)` / `Dump::save(path)` in `src/dump.rs`. `load()` auto-detects format from file type (directory) or magic bytes (`PGDMP` = custom, `ustar` = tar).

`ArchiveReader` in `src/reader.rs` reads any format's data in a single pass, one entry at a time, from a path or (custom and tar) from any `Read`. `Dump::load()` is built on it: it reads every entry into memory and checks that each entry the TOC says has data got it. `CustomReader` is the random-access reader for seekable custom archives. The per-format stream state lives in the format modules (`CustomStream` in `custom.rs`, `TarStream` in `tar.rs`); `reader.rs` only dispatches to them.

`ArchiveWriter` in `src/writer.rs` writes an archive one entry at a time, through a per-format `Sink`: `CustomWriter` in `custom.rs` (TOC first, then data blocks; on a seekable output it goes back to set the data offsets, on a pipe they stay `NotSet`) `DirectoryWriter` in `directory.rs` (a file per entry, then `toc.dat`), or `TarWriter` in `tar.rs` (`toc.dat` first, then each member through one temporary file, because a tar header holds the member size; a small member stays in memory). For `new` (pipe) and tar output, `ArchiveWriter` rejects data out of TOC order. `ArchiveWriter` checks that the data matches the TOC (`Entry::has_data`); the format writers only lay out the bytes. `Dump::save()` uses it for every format. Compressors end their stream only on `Compressor::finish`, not on `flush`.

### Format readers/writers

Each format has its own TOC reader (`read_metadata`) in `src/format/`. Directory and tar build `toc.dat` with `directory::toc_dat`:
- `custom.rs` — Custom format (Fc), binary stream with TOC + data blocks
- `directory.rs` — Directory format (Fd), `toc.dat` file + per-entry `.dat` files
- `tar.rs` — Tar format (Ft), standard tar archive with `toc.dat` + data files

`ArchiveReader::read_all` returns the `ArchiveData` struct (defined in `types.rs`) that `Dump::load` is built from. `Dump::save` writes from its own maps through `ArchiveWriter`, with no copy.

### Core modules

- `src/io/primitives.rs` — Low-level read/write for pg_dump's custom integer, string, and offset encodings
- `src/compress/` — Compression layer (none, gzip, lz4, zstd) with `decompressor`/`compressor` factory functions
- `src/entry.rs` — TOC entry model
- `src/header.rs` — Archive header model
- `src/types.rs` — Core enums: `ObjectType` (50+ pg_dump object types with `section()`, `priority()`, `as_str()`), `Section`, `Format`, `CompressionAlgorithm`, etc.
- `src/sort.rs` — Weighted topological sort of TOC entries, matching pg_dump's `pg_dump_sort.c`
- `src/constants.rs` — Archive magic bytes (`PGDMP`)
- `src/version.rs` — Archive version handling and PG version mapping
- `src/error.rs` — Error types using `thiserror`

## Testing

- Unit tests are inline in each module
- Integration tests in `tests/read_dump.rs` and `tests/round_trip.rs`; shared helpers in `tests/common/mod.rs`
- Fixture-based tests require dump files in `build/data/` (generated via `just bootstrap`)
- Tests gracefully skip when fixtures are not present

## Key Design Decisions

- Integer encoding: 1 sign byte + N magnitude bytes (LSB first). NOT standard little-endian.
- Strings: length-prefixed (pg_dump int) + UTF-8 bytes. Length -1 = NULL.
- Version-aware parsing: fields present/absent based on archive version (1.12.0–1.16.0).
- Object types are the `ObjectType` enum (not strings). `Entry.desc` is `ObjectType`, with `section()` and `priority()` methods. Unknown types round-trip via `ObjectType::Other(String)`.
- TOC entries are sorted on save using weighted topological sort matching pg_dump's algorithm, but only when the entry order is not already authoritative. `load()` clears the `sort_on_save` flag so a load/save round trip preserves pg_dump's TOC order; `new()`, `add_entry()` and `get_entry_mut()` set it. `set_sort_on_save()` overrides it.
- Phase-1 sort keys mirror pg_dump's placement rather than object type alone: COMMENT, SECURITY LABEL and ACL trail the entry they describe, constraint-like entries sort on the object name rather than the `"<table> <name>"` tag, and STATISTICS DATA orders by the kind of object it describes.
- Custom format writes use atomic rename (write to `.tmp`, rename on success) to avoid partial files.
