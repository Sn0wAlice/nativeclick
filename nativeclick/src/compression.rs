use std::ffi::c_char;
use std::future::Future;
use std::io::ErrorKind;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::FutureExt;
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

use crate::block::Block;
use crate::internal_client_in::MAX_COMPRESSION_SIZE;
use crate::io::ClickhouseRead;
use crate::protocol::Compression;
use crate::{NativeclickError, Result};

/// Largest uncompressed payload of one compressed frame: the default `max_compress_block_size`,
/// which `clickhouse-client` also uses. The server caps a frame at 1 GiB.
pub const MAX_COMPRESS_BLOCK_SIZE: usize = 1 << 20;

/// Method byte of an uncompressed frame.
const NONE_METHOD: u8 = 0x02;
/// Method byte of an LZ4 frame.
const LZ4_METHOD: u8 = 0x82;
/// Level of the ZSTD frames sent: the server's default `network_zstd_compression_level`.
const ZSTD_LEVEL: i32 = 1;

/// Serializes `block` and encodes it as consecutive frames of at most
/// [`MAX_COMPRESS_BLOCK_SIZE`] uncompressed bytes each (checksum, header, payload), which the
/// server reads back as one stream.
pub async fn compress_block(
    block: Block,
    revision: u64,
    compression: Compression,
) -> Result<Vec<u8>> {
    let mut raw = vec![];
    block.write(&mut raw, revision).await?;
    compress_frames(&raw, MAX_COMPRESS_BLOCK_SIZE, compression)
}

fn compress_frames(raw: &[u8], max_frame: usize, compression: Compression) -> Result<Vec<u8>> {
    let failed =
        |e| NativeclickError::Compression(format!("{compression:?} compression failed: {e}"));
    let mut out = Vec::with_capacity(raw.len() / 2);
    for chunk in raw.chunks(max_frame) {
        let (method, compressed) = match compression {
            Compression::None => (NONE_METHOD, chunk.to_vec()),
            Compression::Lz4 => (
                LZ4_METHOD,
                lz4::block::compress(chunk, None, false).map_err(failed)?,
            ),
            Compression::Zstd => (
                ZSTD_METHOD,
                zstd::bulk::compress(chunk, ZSTD_LEVEL).map_err(failed)?,
            ),
        };
        let mut frame = Vec::with_capacity(compressed.len() + 9);
        frame.push(method);
        frame.extend_from_slice(&(compressed.len() as u32 + 9).to_le_bytes());
        frame.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        frame.extend_from_slice(&compressed);
        let hash = cityhash_rs::cityhash_102_128(&frame);
        out.extend_from_slice(&((hash >> 64) as u64).to_le_bytes());
        out.extend_from_slice(&(hash as u64).to_le_bytes());
        out.extend_from_slice(&frame);
    }
    Ok(out)
}

/// Method byte of a ZSTD frame. The server picks the codec (`network_compression_method`,
/// `ZSTD` by default since ClickHouse 26.9), so every frame is decoded by its own method byte.
const ZSTD_METHOD: u8 = 0x90;

pub fn decompress_block(method: u8, data: &[u8], decompressed_size: u32) -> Result<Vec<u8>> {
    let output = match method {
        NONE_METHOD => data.to_vec(),
        LZ4_METHOD => decompress_lz4(data, decompressed_size)?,
        ZSTD_METHOD => zstd::bulk::decompress(data, decompressed_size as usize).map_err(|e| {
            NativeclickError::Compression(format!("malformed ZSTD compressed block: {e}"))
        })?,
        _ => {
            return Err(NativeclickError::Compression(format!(
                "unsupported compression method: '{method:02X}'"
            )));
        }
    };
    if output.len() != decompressed_size as usize {
        return Err(NativeclickError::Compression(format!(
            "decompressed size mismatch: {} != {decompressed_size}",
            output.len()
        )));
    }
    Ok(output)
}

fn decompress_lz4(data: &[u8], decompressed_size: u32) -> Result<Vec<u8>> {
    let mut output = Vec::with_capacity(decompressed_size as usize + 1);

    let out_len = unsafe {
        lz4::liblz4::LZ4_decompress_safe(
            data.as_ptr() as *const c_char,
            output.as_mut_ptr() as *mut c_char,
            data.len() as i32,
            output.capacity() as i32,
        )
    };
    if out_len < 0 {
        return Err(NativeclickError::Compression(
            "malformed compressed block".to_string(),
        ));
    }
    if out_len as usize > output.capacity() {
        panic!("buffer overflow in decompress_block?");
    }
    unsafe { output.set_len(out_len as usize) };

    Ok(output)
}

async fn read_compressed_blob(reader: &mut impl ClickhouseRead) -> Result<Vec<u8>> {
    let checksum =
        ((reader.read_u64_le().await? as u128) << 64u128) | (reader.read_u64_le().await? as u128);
    let type_byte = reader.read_u8().await?;
    let compressed_size = reader.read_u32_le().await?;
    if compressed_size > MAX_COMPRESSION_SIZE {
        // 1 GB
        return Err(NativeclickError::Compression(format!(
            "compressed payload too large! {compressed_size} > {MAX_COMPRESSION_SIZE}"
        )));
    } else if compressed_size < 9 {
        return Err(NativeclickError::Compression(format!(
            "compressed payload too small! {compressed_size} < 9"
        )));
    }
    let decompressed_size = reader.read_u32_le().await?;
    if decompressed_size > MAX_COMPRESSION_SIZE {
        return Err(NativeclickError::Compression(format!(
            "decompressed payload too large! {decompressed_size} > {MAX_COMPRESSION_SIZE}"
        )));
    }
    let mut compressed = vec![0u8; compressed_size as usize];
    reader.read_exact(&mut compressed[9..]).await?;
    compressed[0] = type_byte;
    compressed[1..5].copy_from_slice(&compressed_size.to_le_bytes()[..]);
    compressed[5..9].copy_from_slice(&decompressed_size.to_le_bytes()[..]);
    let calc_checksum = cityhash_rs::cityhash_102_128(&compressed[..]);
    if calc_checksum != checksum {
        return Err(NativeclickError::Compression(format!(
            "corrupt checksum from clickhouse '{calc_checksum:032X}' vs '{checksum:032X}'"
        )));
    }
    let raw_block = decompress_block(type_byte, &compressed[9..], decompressed_size)?;
    Ok(raw_block)
}

type BlockReadingFuture<R> =
    Pin<Box<dyn Future<Output = Result<(Vec<u8>, &'static mut R)>> + Send + Sync>>;

pub struct DecompressionReader<'a, R: ClickhouseRead + 'static> {
    inner: Option<&'a mut R>,
    decompressed: Vec<u8>,
    position: usize,
    block_reading_future: Option<BlockReadingFuture<R>>,
}

impl<'a, R: ClickhouseRead + 'static> DecompressionReader<'a, R> {
    pub fn new(inner: &'a mut R) -> Self {
        Self {
            inner: Some(inner),
            decompressed: vec![],
            position: 0,
            block_reading_future: None,
        }
    }

    fn run_decompression(
        self: &mut Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        if let Some(block_reading_future) = self.block_reading_future.as_mut() {
            match block_reading_future.poll_unpin(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Ok((value, inner))) => {
                    self.block_reading_future.take();
                    self.decompressed = value;
                    assert!(self.inner.is_none());
                    self.inner = Some(inner);
                    self.position = 0;
                    Poll::Ready(Ok(()))
                }
                Poll::Ready(Err(e)) => {
                    self.block_reading_future.take();
                    Poll::Ready(Err(std::io::Error::new(ErrorKind::UnexpectedEof, e)))
                }
            }
        } else {
            Poll::Ready(Ok(()))
        }
    }
}

impl<R: ClickhouseRead + 'static> AsyncRead for DecompressionReader<'_, R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if buf.capacity() == 0 {
            return Poll::Ready(Ok(()));
        }
        match self.run_decompression(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            _ => (),
        }
        if self.inner.is_none() {
            return Poll::Ready(Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "read after EOF",
            )));
        }

        while self.position >= self.decompressed.len() {
            let static_inner: &'static mut R =
                unsafe { std::mem::transmute(self.inner.take().unwrap()) };
            self.block_reading_future = Some(Box::pin(async move {
                let value = read_compressed_blob(static_inner).await?;
                Ok((value, static_inner))
            }));
            match self.run_decompression(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                _ => (),
            }
        }
        let length = (self.decompressed.len() - self.position).min(buf.remaining());
        buf.put_slice(&self.decompressed[self.position..self.position + length]);
        self.position += length;
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Wraps `payload` in a native-protocol compressed frame, as the server sends it.
    fn frame(method: u8, payload: &[u8], decompressed_size: u32) -> Vec<u8> {
        let mut header = vec![method];
        header.extend_from_slice(&(payload.len() as u32 + 9).to_le_bytes());
        header.extend_from_slice(&decompressed_size.to_le_bytes());
        header.extend_from_slice(payload);
        let checksum = cityhash_rs::cityhash_102_128(&header);
        let mut out = ((checksum >> 64) as u64).to_le_bytes().to_vec();
        out.extend_from_slice(&(checksum as u64).to_le_bytes());
        out.extend_from_slice(&header);
        out
    }

    #[tokio::test]
    async fn reads_every_server_codec() {
        let raw = b"nativeclick ".repeat(100);
        let size = raw.len() as u32;
        let zstd = zstd::bulk::compress(&raw, 3).unwrap();
        let lz4 = lz4::block::compress(&raw, None, false).unwrap();

        for (method, payload) in [(0x02, &raw[..]), (0x82, &lz4[..]), (0x90, &zstd[..])] {
            let data = frame(method, payload, size);
            let got = read_compressed_blob(&mut &data[..]).await.unwrap();
            assert_eq!(got, raw, "method {method:02X}");
        }

        let data = frame(0x99, &raw, size);
        assert!(read_compressed_blob(&mut &data[..]).await.is_err());
    }

    #[tokio::test]
    async fn splits_large_payloads_into_frames() {
        // Poorly compressible, and not a multiple of the frame size.
        let raw: Vec<u8> = (0..2500u32)
            .flat_map(|i| i.wrapping_mul(2654435761).to_le_bytes())
            .collect();
        // 'static: DecompressionReader needs it.
        for compression in [Compression::Lz4, Compression::Zstd] {
            split_round_trip(&raw, compression).await;
        }
    }

    async fn split_round_trip(raw: &[u8], compression: Compression) {
        let data: &'static [u8] = compress_frames(raw, 4096, compression).unwrap().leak();

        let mut input = data;
        let mut frames = 0;
        let mut got = vec![];
        while !input.is_empty() {
            let frame = read_compressed_blob(&mut input).await.unwrap();
            assert!(frame.len() <= 4096);
            got.extend(frame);
            frames += 1;
        }
        assert_eq!(frames, raw.len().div_ceil(4096));
        assert_eq!(got, raw);

        // What the server does: read the frames back as one stream.
        let mut input = data;
        let mut got = vec![0u8; raw.len()];
        DecompressionReader::new(&mut input)
            .read_exact(&mut got)
            .await
            .unwrap();
        assert_eq!(got, raw);
    }
}
