#!/usr/bin/env python3
"""Independent external stdlib oracle for cdDB v5.

Verifies against the compiled `cddb_cli` binary:
1. CLI `--help` / `-h` hygiene (`rc=0`, stdout non-empty, `0B stderr`) & `selftest`.
2. Independent IEEE 802.3 CRC32 (`zlib.crc32`) & `CDDB` WAL framing parity +
   adversarial corruption recovery (truncated header, truncated payload, bit-flipped
   payload, corrupted magic, corrupted CRC32) with 0 FP / 0 FN.
3. Independent `CDCS` columnar snapshot binary parser (`header`, `dir_crc`, section
   CRCs, paged `IntU32` bitmap+data decode) vs `cddb_cli snapshot-verify`, plus
   7 adversarial `CDCS` corruption cases that MUST all fail (`rc != 0`).
4. Multi-page (`rows > 4096`) DOD validity bitmap, `Count/Sum/Min/Max`, `count_gt`,
   `sum_gt`, `DictColumn` equality, `parse_query` DSL, and `CompressedWarmStore`
   roundtrip parity (`0 FP / 0 FN`).
"""

from __future__ import annotations

import os
import re
import struct
import subprocess
import sys
import tempfile
import zlib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
FRAME_MAGIC = b"CDDB"
FRAME_HEADER_LEN = 12
CDCS_MAGIC = b"CDCS"
CDCS_HEADER_LEN = 20


def _target_roots() -> list[Path]:
    roots: list[Path] = []
    if env_dir := os.environ.get("CARGO_TARGET_DIR"):
        roots.append(Path(env_dir))
    roots.append(REPO_ROOT.parent / ".cargo-target")
    roots.append(REPO_ROOT / "target")
    return roots


def find_cli_bin() -> Path:
    env_bin = os.environ.get("CDDB_CLI_BIN")
    if env_bin:
        p = Path(env_bin)
        if p.is_file():
            return p
    for profile in ("release", "debug"):
        for root in _target_roots():
            cand = root / profile / "cddb_cli"
            if cand.is_file():
                return cand
    subprocess.run(
        ["cargo", "build", "--release", "--bin", "cddb_cli"],
        cwd=REPO_ROOT,
        check=True,
    )
    for root in _target_roots():
        cand = root / "release" / "cddb_cli"
        if cand.is_file():
            return cand
    raise RuntimeError("cddb_cli binary not found in .cargo-target or target/release")


def run_cli(cli: Path, args: list[str], expect_ok: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        [str(cli), *args],
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    if expect_ok and proc.returncode != 0:
        raise AssertionError(
            f"cddb_cli {' '.join(args)} failed (rc={proc.returncode}): stderr={proc.stderr!r}"
        )
    if not expect_ok and proc.returncode == 0:
        raise AssertionError(
            f"cddb_cli {' '.join(args)} unexpectedly succeeded on adversarial input: stdout={proc.stdout!r}"
        )
    return proc


def verify_cli_hygiene(cli: Path) -> None:
    for flag in ("--help", "-h"):
        proc = run_cli(cli, [flag], expect_ok=True)
        assert proc.stderr == "", f"{flag} emitted stderr: {proc.stderr!r}"
        assert "cddb_cli" in proc.stdout and "Usage:" in proc.stdout, (
            f"{flag} missing help text in stdout"
        )
    st = run_cli(cli, ["selftest"], expect_ok=True)
    assert st.stderr == "", f"selftest emitted stderr: {st.stderr!r}"
    assert "selftest ok" in st.stdout


def verify_crc32_vectors(cli: Path) -> None:
    vectors = [
        b"",
        b"123456789",
        b"\x00\xff\x13\x37cdDB-v5-slice8",
        bytes((i * 131) & 0xFF for i in range(517)),
    ]
    for vec in vectors:
        expected = zlib.crc32(vec) & 0xFFFF_FFFF
        proc = run_cli(cli, ["crc32", vec.hex()], expect_ok=True)
        m = re.search(r"crc32=0x([0-9a-fA-F]{8}) len=(\d+)", proc.stdout)
        assert m, f"unexpected crc32 output: {proc.stdout!r}"
        got = int(m.group(1), 16)
        got_len = int(m.group(2))
        assert got == expected, f"CRC32 mismatch: got 0x{got:08x}, expected 0x{expected:08x}"
        assert got_len == len(vec)


def ref_decode_wal_frames(raw: bytes) -> tuple[list[bytes], int]:
    frames: list[bytes] = []
    pos = 0
    while pos + FRAME_HEADER_LEN <= len(raw):
        if raw[pos : pos + 4] != FRAME_MAGIC:
            break
        length, expected_crc = struct.unpack_from("<II", raw, pos + 4)
        p_start = pos + FRAME_HEADER_LEN
        p_end = p_start + length
        if p_end > len(raw):
            break
        payload = raw[p_start:p_end]
        if (zlib.crc32(payload) & 0xFFFF_FFFF) != expected_crc:
            break
        frames.append(payload)
        pos = p_end
    return frames, pos


def parse_wal_decode_out(stdout: str) -> tuple[int, int, int, int]:
    m = re.search(
        r"frames=(\d+) valid_cmds=(\d+) valid_end=(\d+) total=(\d+)",
        stdout,
    )
    assert m, f"unexpected wal-decode output: {stdout!r}"
    return int(m.group(1)), int(m.group(2)), int(m.group(3)), int(m.group(4))


def verify_wal_and_adversarial_corruption(cli: Path, tmpdir: Path) -> None:
    wal_path = tmpdir / "test.wal"
    count = 35
    run_cli(cli, ["wal-encode", str(wal_path), str(count), "1234567"], expect_ok=True)
    raw = wal_path.read_bytes()

    ref_frames, ref_end = ref_decode_wal_frames(raw)
    assert len(ref_frames) == count
    assert ref_end == len(raw)

    proc = run_cli(cli, ["wal-decode", str(wal_path)], expect_ok=True)
    frames, valid_cmds, valid_end, total = parse_wal_decode_out(proc.stdout)
    assert (frames, valid_cmds, valid_end, total) == (count, count, len(raw), len(raw))

    # Compute exact byte offset of the final frame so adversarial cuts are exact.
    last_len = struct.unpack_from("<I", raw, len(raw) - len(ref_frames[-1]) - 8)[0]
    assert last_len == len(ref_frames[-1])
    prefix_end = len(raw) - (FRAME_HEADER_LEN + last_len)

    # 1. Truncated trailing payload (1 byte missing from last frame)
    p1 = tmpdir / "trunc_payload.wal"
    p1.write_bytes(raw[:-1])
    f1, c1, e1, t1 = parse_wal_decode_out(run_cli(cli, ["wal-decode", str(p1)]).stdout)
    assert (f1, c1, e1, t1) == (count - 1, count - 1, prefix_end, len(raw) - 1)

    # 2. Truncated trailing header (only 5 header bytes left on last frame)
    p2 = tmpdir / "trunc_hdr.wal"
    p2.write_bytes(raw[: prefix_end + 5])
    f2, c2, e2, t2 = parse_wal_decode_out(run_cli(cli, ["wal-decode", str(p2)]).stdout)
    assert (f2, c2, e2, t2) == (count - 1, count - 1, prefix_end, prefix_end + 5)

    # 3. Single-bit flip in last frame payload -> rejected by CRC32
    corrupt_payload = bytearray(raw)
    corrupt_payload[-1] ^= 0x01
    p3 = tmpdir / "bitflip_payload.wal"
    p3.write_bytes(bytes(corrupt_payload))
    f3, c3, e3, t3 = parse_wal_decode_out(run_cli(cli, ["wal-decode", str(p3)]).stdout)
    assert (f3, c3, e3, t3) == (count - 1, count - 1, prefix_end, len(raw))

    # 4. Single-bit flip in last frame CRC32 field -> rejected
    corrupt_crc = bytearray(raw)
    corrupt_crc[prefix_end + 8] ^= 0x80
    p4 = tmpdir / "bitflip_crc.wal"
    p4.write_bytes(bytes(corrupt_crc))
    f4, c4, e4, t4 = parse_wal_decode_out(run_cli(cli, ["wal-decode", str(p4)]).stdout)
    assert (f4, c4, e4, t4) == (count - 1, count - 1, prefix_end, len(raw))

    # 5. Magic corruption at frame 0 -> 0 frames decoded
    corrupt_magic = bytearray(raw)
    corrupt_magic[3] ^= 0x01
    p5 = tmpdir / "bad_magic.wal"
    p5.write_bytes(bytes(corrupt_magic))
    f5, c5, e5, t5 = parse_wal_decode_out(run_cli(cli, ["wal-decode", str(p5)]).stdout)
    assert (f5, c5, e5, t5) == (0, 0, 0, len(raw))


def ref_parse_cdcs_u32_col(blob: bytes, target_name: str) -> tuple[int, int, int, int, int, float]:
    assert len(blob) >= CDCS_HEADER_LEN
    assert blob[0:4] == CDCS_MAGIC
    version, dir_offset, dir_len = struct.unpack_from("<IQI", blob, 4)
    assert version == 1
    assert dir_len >= 4
    dir_bytes = blob[dir_offset : dir_offset + dir_len]
    assert len(dir_bytes) == dir_len
    dir_crc = struct.unpack_from("<I", dir_bytes, 0)[0]
    dir_payload = dir_bytes[4:]
    assert (zlib.crc32(dir_payload) & 0xFFFF_FFFF) == dir_crc

    pos = 0
    count = struct.unpack_from("<I", dir_payload, pos)[0]
    pos += 4
    sections: dict[str, tuple[int, int, int, int]] = {}
    for _ in range(count):
        nlen = struct.unpack_from("<I", dir_payload, pos)[0]
        pos += 4
        name = dir_payload[pos : pos + nlen].decode("utf-8")
        pos += nlen
        kind = dir_payload[pos]
        pos += 1
        offset, byte_len, sec_crc = struct.unpack_from("<QII", dir_payload, pos)
        pos += 16
        sections[name] = (kind, offset, byte_len, sec_crc)
    assert pos == len(dir_payload)

    # Verify every section's CRC32
    for name, (_, off, blen, scrc) in sections.items():
        sec = blob[off : off + blen]
        assert len(sec) == blen
        assert (zlib.crc32(sec) & 0xFFFF_FFFF) == scrc, f"CRC mismatch in section {name}"

    kind, off, blen, _ = sections[target_name]
    assert kind == 1  # ColumnKind::IntU32
    sec = blob[off : off + blen]
    p = 0
    _col_len, num_pages = struct.unpack_from("<QI", sec, p)
    p += 12
    vals: list[int] = []
    for _ in range(num_pages):
        data_len = struct.unpack_from("<I", sec, p)[0]
        p += 4
        page_vals = struct.unpack_from(f"<{data_len}I", sec, p)
        p += data_len * 4
        valid_len = struct.unpack_from("<I", sec, p)[0]
        p += 4
        valid_words = struct.unpack_from(f"<{valid_len}Q", sec, p)
        p += valid_len * 8
        for idx, v in enumerate(page_vals):
            blk = idx >> 6
            bit = idx & 63
            if blk < valid_len and ((valid_words[blk] >> bit) & 1) != 0:
                vals.append(v)
    assert p == len(sec)
    assert vals, "expected non-empty score column"
    c = len(vals)
    s = sum(vals)
    mn = min(vals)
    mx = max(vals)
    return len(sections), c, s, mn, mx, s / c


def verify_cdcs_snapshot_and_corruption(cli: Path, tmpdir: Path) -> None:
    snap_path = tmpdir / "table.cdcs"
    rows = 5000  # crosses 4096-row page boundary
    run_cli(cli, ["snapshot-write", str(snap_path), str(rows), "777"], expect_ok=True)
    blob = snap_path.read_bytes()

    ref_ncols, ref_cnt, ref_sum, ref_min, ref_max, ref_avg = ref_parse_cdcs_u32_col(blob, "score")
    expected_live = rows - ((rows + 6) // 7)
    assert ref_cnt == expected_live

    proc = run_cli(cli, ["snapshot-verify", str(snap_path), "score"], expect_ok=True)
    m = re.search(
        r"ok live=(\d+) cols=(\d+) count=(\d+) sum=(\d+) min=(\d+) max=(\d+) avg=([0-9.]+)",
        proc.stdout,
    )
    assert m, f"unexpected snapshot-verify output: {proc.stdout!r}"
    assert int(m.group(1)) == expected_live
    assert int(m.group(2)) == ref_ncols
    assert int(m.group(3)) == ref_cnt
    assert int(m.group(4)) == ref_sum
    assert int(m.group(5)) == ref_min
    assert int(m.group(6)) == ref_max
    assert abs(float(m.group(7)) - ref_avg) <= 1e-5

    # Adversarial corruption suite: 7 distinct corruption modes must ALL fail (0 FN)
    _, dir_offset, _ = struct.unpack_from("<IQI", blob, 4)
    corrupt_cases: list[tuple[str, bytes]] = []

    b1 = bytearray(blob)
    b1[0:4] = b"CDCX"
    corrupt_cases.append(("bad_magic.cdcs", bytes(b1)))

    b2 = bytearray(blob)
    b2[4] = 99
    corrupt_cases.append(("bad_version.cdcs", bytes(b2)))

    b3 = bytearray(blob)
    struct.pack_into("<I", b3, 16, 2)  # dir_len < 4
    corrupt_cases.append(("bad_dir_len.cdcs", bytes(b3)))

    b4 = bytearray(blob)
    b4[dir_offset] ^= 0x01  # flip directory CRC32
    corrupt_cases.append(("bad_dir_crc.cdcs", bytes(b4)))

    b5 = bytearray(blob)
    b5[CDCS_HEADER_LEN + 4] ^= 0x40  # flip bit inside first data section
    corrupt_cases.append(("bad_section_bit.cdcs", bytes(b5)))

    b6 = bytearray(blob)
    struct.pack_into("<Q", b6, 8, len(blob) + 64)  # out-of-bounds dir_offset
    corrupt_cases.append(("oob_dir_offset.cdcs", bytes(b6)))

    corrupt_cases.append(("truncated.cdcs", blob[:-12]))

    for fname, payload in corrupt_cases:
        cpath = tmpdir / fname
        cpath.write_bytes(payload)
        run_cli(cli, ["snapshot-verify", str(cpath), "score"], expect_ok=False)


def ref_column_query(rows: int, thresh: int, seed: int) -> tuple[int, int, int, int, int, int, int]:
    rng = 0x9E37_79B9_7F4A_7C15 if seed == 0 else seed
    mask64 = 0xFFFF_FFFF_FFFF_FFFF
    tags = ("alpha", "beta", "gamma", "delta")
    valid_vals: list[int] = []
    alpha_count = 0
    for i in range(rows):
        rng ^= (rng << 13) & mask64
        rng ^= (rng >> 7) & mask64
        rng ^= (rng << 17) & mask64
        v = rng % 10_000
        tag = tags[rng & 3]
        if i % 8 != 0:
            valid_vals.append(v)
            if tag == "alpha":
                alpha_count += 1
    if not valid_vals:
        return (0, 0, 0, 0, 0, 0, alpha_count)
    cnt = len(valid_vals)
    tot = sum(valid_vals)
    mn = min(valid_vals)
    mx = max(valid_vals)
    gt_vals = [v for v in valid_vals if v > thresh]
    assert cnt * mn <= tot <= cnt * mx
    return (cnt, tot, mn, mx, len(gt_vals), sum(gt_vals), alpha_count)


def verify_multipage_queries(cli: Path) -> None:
    cases = [
        (1, 500, 11),       # edge: 1 row cleared -> 0 valid
        (64, 5000, 42),     # single-word bitmap boundary
        (4096, 3333, 99),   # exact single page boundary
        (4097, 3333, 99),   # 1 row spillover into second page
        (10000, 4500, 777), # multi-page NEON/scalar + WarmStore roundtrip
    ]
    for rows, thresh, seed in cases:
        ref = ref_column_query(rows, thresh, seed)
        proc = run_cli(cli, ["column-query", str(rows), str(thresh), str(seed)], expect_ok=True)
        m = re.search(
            r"valid=(\d+) sum=(\d+) min=(\d+) max=(\d+) count_gt=(\d+) sum_gt=(\d+) alpha=(\d+) dsl_nodes=(\d+) warm_ok=(true|false)",
            proc.stdout,
        )
        assert m, f"unexpected column-query output: {proc.stdout!r}"
        got = (
            int(m.group(1)),
            int(m.group(2)),
            int(m.group(3)),
            int(m.group(4)),
            int(m.group(5)),
            int(m.group(6)),
            int(m.group(7)),
        )
        assert got == ref, f"query parity mismatch for rows={rows}: got={got}, ref={ref}"
        assert int(m.group(8)) == 2
        assert m.group(9) == "true"


def main() -> int:
    cli = find_cli_bin()
    verify_cli_hygiene(cli)
    verify_crc32_vectors(cli)
    with tempfile.TemporaryDirectory(prefix="cddb_oracle_") as td:
        tmpdir = Path(td)
        verify_wal_and_adversarial_corruption(cli, tmpdir)
        verify_cdcs_snapshot_and_corruption(cli, tmpdir)
    verify_multipage_queries(cli)
    print(
        "[PASS] verify_cddb_oracle: CLI hygiene + CRC32 + WAL(5 adversarial) + CDCS(7 adversarial) + multipage SIMD/WarmStore (0 FP / 0 FN)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
