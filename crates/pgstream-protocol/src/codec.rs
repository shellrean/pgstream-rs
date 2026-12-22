use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{
    FRAME_HEADER_LEN, FrameHeader, OpCode, PROTOCOL_VERSION, ProtocolError, Request, RequestFrame,
    Response, ResponseFrame,
};

/// Upper bound for initial frame-body buffer pre-allocation before bytes arrive from the wire.
/// Prevents a spoofed 12-byte header from causing immediate multi-megabyte allocation.
const INITIAL_READ_CAP: usize = 64 * 1024;

/// Encodes a [`RequestFrame`] into wire bytes (12-byte header + body).
pub fn encode_request_frame(
    frame: &RequestFrame,
    max_frame_size: usize,
) -> Result<Bytes, ProtocolError> {
    encode_frame_with(
        frame.request.opcode(),
        frame.correlation_id,
        max_frame_size,
        |out| frame.request.encode_body(out),
    )
}

/// Encodes a [`ResponseFrame`] into wire bytes (12-byte header + body).
pub fn encode_response_frame(
    frame: &ResponseFrame,
    max_frame_size: usize,
) -> Result<Bytes, ProtocolError> {
    encode_frame_with(
        frame.response.opcode(),
        frame.correlation_id,
        max_frame_size,
        |out| frame.response.encode_body(out),
    )
}

fn encode_frame_with(
    opcode: OpCode,
    correlation_id: u32,
    max_frame_size: usize,
    encode_body: impl FnOnce(&mut BytesMut) -> Result<(), ProtocolError>,
) -> Result<Bytes, ProtocolError> {
    let mut out = BytesMut::with_capacity(FRAME_HEADER_LEN + 64);
    out.resize(FRAME_HEADER_LEN, 0);
    encode_body(&mut out)?;

    let body_len = out.len() - FRAME_HEADER_LEN;
    let effective_max = max_frame_size.min(u32::MAX as usize);
    if body_len > effective_max {
        return Err(ProtocolError::FrameTooLarge {
            len: body_len,
            max: effective_max,
        });
    }
    let body_len_u32 = u32::try_from(body_len).map_err(|_| ProtocolError::FrameTooLarge {
        len: body_len,
        max: effective_max,
    })?;

    let header = FrameHeader {
        version: PROTOCOL_VERSION,
        opcode,
        correlation_id,
        body_len: body_len_u32,
    };
    let mut header_buf = BytesMut::with_capacity(FRAME_HEADER_LEN);
    header.encode(&mut header_buf);
    out[..FRAME_HEADER_LEN].copy_from_slice(&header_buf);
    Ok(out.freeze())
}

/// Writes a framed request to an async stream and flushes it.
pub async fn write_request_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &RequestFrame,
    max_frame_size: usize,
) -> Result<(), ProtocolError> {
    let raw = encode_request_frame(frame, max_frame_size)?;
    writer.write_all(&raw).await?;
    writer.flush().await?;
    Ok(())
}

/// Writes a framed response to an async stream and flushes it.
pub async fn write_response_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &ResponseFrame,
    max_frame_size: usize,
) -> Result<(), ProtocolError> {
    let raw = encode_response_frame(frame, max_frame_size)?;
    writer.write_all(&raw).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads a single framed request from an async stream.
///
/// Returns `Err(ProtocolError::ConnectionClosed)` if EOF is reached cleanly on a frame boundary.
pub async fn read_request_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_size: usize,
) -> Result<RequestFrame, ProtocolError> {
    let (header, body) = read_raw_frame(reader, max_frame_size, true).await?;
    let request = Request::decode_body(header.opcode, body)?;
    Ok(RequestFrame {
        correlation_id: header.correlation_id,
        request,
    })
}

/// Reads a single framed response from an async stream.
///
/// Returns `Err(ProtocolError::ConnectionClosed)` if EOF is reached cleanly on a frame boundary.
pub async fn read_response_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_size: usize,
) -> Result<ResponseFrame, ProtocolError> {
    let (header, body) = read_raw_frame(reader, max_frame_size, false).await?;
    let response = Response::decode_body(header.opcode, body)?;
    Ok(ResponseFrame {
        correlation_id: header.correlation_id,
        response,
    })
}

async fn read_raw_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_size: usize,
    expect_request: bool,
) -> Result<(FrameHeader, Bytes), ProtocolError> {
    let mut header_buf = [0u8; FRAME_HEADER_LEN];
    let first = reader.read(&mut header_buf[..1]).await?;
    if first == 0 {
        return Err(ProtocolError::ConnectionClosed);
    }
    reader.read_exact(&mut header_buf[1..]).await?;

    let header = FrameHeader::decode(&header_buf)?;
    if expect_request && !header.opcode.is_request() {
        return Err(ProtocolError::UnknownOpCode(header.opcode as u8));
    }
    if !expect_request && !header.opcode.is_response() {
        return Err(ProtocolError::UnknownOpCode(header.opcode as u8));
    }

    let body_len = usize::try_from(header.body_len).map_err(|_| ProtocolError::FrameTooLarge {
        len: usize::MAX,
        max: max_frame_size,
    })?;
    if body_len > max_frame_size {
        return Err(ProtocolError::FrameTooLarge {
            len: body_len,
            max: max_frame_size,
        });
    }

    if body_len == 0 {
        return Ok((header, Bytes::new()));
    }

    let mut body = Vec::with_capacity(body_len.min(INITIAL_READ_CAP));
    (&mut *reader)
        .take(body_len as u64)
        .read_to_end(&mut body)
        .await?;
    if body.len() != body_len {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!(
                "unexpected EOF while reading frame body: expected {body_len} bytes, got {}",
                body.len()
            ),
        )
        .into());
    }

    Ok((header, Bytes::from(body)))
}
