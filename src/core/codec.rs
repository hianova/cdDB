//! Pure-Rust `#![no_std]` IEEE 802.3 CRC32 and length/checksum-framed binary record codec.

use alloc::vec::Vec;

/// Four-byte frame magic (`"CDDB"`).
pub const FRAME_MAGIC: [u8; 4] = *b"CDDB";
/// Size of each frame header in bytes (`4 magic + 4 len + 4 crc32`).
pub const FRAME_HEADER_LEN: usize = 12;

/// Computes the reflected IEEE 802.3 CRC32 checksum (polynomial `0xEDB88320`).
#[inline]
pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// Appends `[magic:4][len:4 LE][crc32:4 LE][payload]` onto `out`.
pub fn encode_frame(payload: &[u8], out: &mut Vec<u8>) {
    let len = payload.len() as u32;
    let crc = crc32_ieee(payload);
    out.extend_from_slice(&FRAME_MAGIC);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
}

/// Decodes all contiguous valid frames starting at `bytes[0]`, stopping gracefully at any
/// torn or checksum-mismatched trailing record.
///
/// Returns `(valid_payload_slices, valid_end_offset)`.
pub fn decode_frames(bytes: &[u8]) -> (Vec<&[u8]>, usize) {
    let mut frames = Vec::new();
    let mut pos = 0usize;
    while pos + FRAME_HEADER_LEN <= bytes.len() {
        if bytes[pos..pos + 4] != FRAME_MAGIC {
            break;
        }
        let len = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]) as usize;
        let expected_crc = u32::from_le_bytes([
            bytes[pos + 8],
            bytes[pos + 9],
            bytes[pos + 10],
            bytes[pos + 11],
        ]);
        let payload_start = pos + FRAME_HEADER_LEN;
        let Some(payload_end) = payload_start.checked_add(len) else {
            break;
        };
        if payload_end > bytes.len() {
            break;
        }
        let payload = &bytes[payload_start..payload_end];
        if crc32_ieee(payload) != expected_crc {
            break;
        }
        frames.push(payload);
        pos = payload_end;
    }
    (frames, pos)
}

/// Reads a single length-checked `u32` LE at `*pos` and advances `*pos`.
#[inline]
pub(crate) fn read_u32(buf: &[u8], pos: &mut usize) -> Option<u32> {
    let end = pos.checked_add(4)?;
    let slice = buf.get(*pos..end)?;
    *pos = end;
    Some(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

/// Reads a single `u64` LE at `*pos` and advances `*pos`.
#[inline]
pub(crate) fn read_u64(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let end = pos.checked_add(8)?;
    let slice = buf.get(*pos..end)?;
    *pos = end;
    Some(u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

/// Reads a length-prefixed byte slice `[len: u32 LE][bytes]` and advances `*pos`.
#[inline]
pub(crate) fn read_bytes<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let len = read_u32(buf, pos)? as usize;
    let end = pos.checked_add(len)?;
    let slice = buf.get(*pos..end)?;
    *pos = end;
    Some(slice)
}
