//! Pure-Rust `#![no_std]` IEEE 802.3 CRC32 and length/checksum-framed binary record codec.

use alloc::vec::Vec;

/// Four-byte frame magic (`"CDDB"`).
pub const FRAME_MAGIC: [u8; 4] = *b"CDDB";
/// Size of each frame header in bytes (`4 magic + 4 len + 4 crc32`).
pub const FRAME_HEADER_LEN: usize = 12;

const fn build_slice8_tables() -> [[u32; 256]; 8] {
    let mut t = [[0u32; 256]; 8];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut b = 0;
        while b < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
            b += 1;
        }
        t[0][i] = crc;
        i += 1;
    }
    let mut k = 1usize;
    while k < 8 {
        let mut j = 0usize;
        while j < 256 {
            let prev = t[k - 1][j];
            t[k][j] = (prev >> 8) ^ t[0][(prev & 0xFF) as usize];
            j += 1;
        }
        k += 1;
    }
    t
}

static CRC32_SLICE8_TABLES: [[u32; 256]; 8] = build_slice8_tables();

/// Computes the reflected IEEE 802.3 CRC32 checksum (polynomial `0xEDB88320`)
/// using a pure-safe `const` Slice-by-8 table.
#[inline]
pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    let (chunks, rem) = bytes.as_chunks::<8>();
    for c in chunks {
        let lo = u32::from_le_bytes([c[0], c[1], c[2], c[3]]) ^ crc;
        let hi = u32::from_le_bytes([c[4], c[5], c[6], c[7]]);
        crc = CRC32_SLICE8_TABLES[7][(lo & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[6][((lo >> 8) & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[5][((lo >> 16) & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[4][((lo >> 24) & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[3][(hi & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[2][((hi >> 8) & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[1][((hi >> 16) & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[0][((hi >> 24) & 0xFF) as usize];
    }
    for &b in rem {
        crc = CRC32_SLICE8_TABLES[0][((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

/// Appends `[magic:4][len:4 LE][crc32:4 LE][payload]` onto `out`.
pub fn encode_frame(payload: &[u8], out: &mut Vec<u8>) {
    let len = payload.len() as u32;
    let crc = crc32_ieee(payload);
    out.reserve(FRAME_HEADER_LEN + payload.len());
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

#[cfg(test)]
mod tests {
    use super::*;

    fn crc32_bit_by_bit_ref(bytes: &[u8]) -> u32 {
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

    #[test]
    fn slice8_crc32_bit_exact_parity_across_lengths() {
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
        let lengths = if cfg!(miri) {
            &[0usize, 1, 2, 3, 7, 8, 9, 15, 64, 137, 513][..]
        } else {
            &[0usize, 1, 2, 3, 7, 8, 9, 13, 15, 31, 64, 137, 4096, 65_541][..]
        };
        for &len in lengths {
            let buf: Vec<u8> = (0..len).map(|i| ((i * 131) ^ (i >> 3)) as u8).collect();
            assert_eq!(
                crc32_ieee(&buf),
                crc32_bit_by_bit_ref(&buf),
                "CRC32 parity mismatch at len={len}"
            );
        }
    }
}
