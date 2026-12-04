use std::io::{Read, Write};

pub struct ZstdDecompressor<'a, R: Read> {
    inner: zstd::Decoder<'a, std::io::BufReader<R>>,
}

impl<'a, R: Read> ZstdDecompressor<'a, R> {
    pub fn new(reader: R) -> std::io::Result<Self> {
        Ok(Self {
            inner: zstd::Decoder::new(reader)?,
        })
    }
}

impl<R: Read> Read for ZstdDecompressor<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buf)
    }
}

/// A zstd compressing writer. Call
/// [`Compressor::finish`](super::Compressor::finish) before you use the
/// output: when the compressor is dropped, the zstd frame is not complete.
pub struct ZstdCompressor<'a, W: Write> {
    inner: zstd::Encoder<'a, W>,
}

impl<W: Write> ZstdCompressor<'_, W> {
    pub fn new(writer: W) -> std::io::Result<Self> {
        Ok(Self {
            inner: zstd::Encoder::new(writer, zstd::DEFAULT_COMPRESSION_LEVEL)?,
        })
    }
}

impl<W: Write> Write for ZstdCompressor<'_, W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl<W: Write> super::Compressor<W> for ZstdCompressor<'_, W> {
    fn finish(self: Box<Self>) -> std::io::Result<W> {
        self.inner.finish()
    }
}
