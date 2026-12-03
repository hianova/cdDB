#!/usr/bin/env python3
"""Differential Migration Oracle: cdDB Rust -> Pure C17.

Phase 0 (--snapshot):
  Runs against existing Rust `cddb_cli`, `oracles/verify_cddb_oracle.py`,
  `cargo test --all-features` (if workspace Cargo deps still exist), and captures
  deterministic CLI/WAL/CDCS/SIMD outputs plus all 21 Rust test names into
  `build/rust_oracle_snapshot.json`.

Phase 2 (--verify):
  Verifies `build/cddb_cli`, `build/cddb_tests` (C17 test suite), and
  `oracles/verify_cddb_oracle.py` against `build/rust_oracle_snapshot.json`,
  asserting 100% deterministic parity.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import struct
import subprocess
import sys
import tempfile
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SNAPSHOT = ROOT / "build" / "rust_oracle_snapshot.json"
DEFAULT_C_CLI = ROOT / "build" / "cddb_cli"
DEFAULT_C_TESTS = ROOT / "build" / "cddb_tests"


def find_rust_cli() -> Path:
    env_bin = os.environ.get("CDDB_RUST_CLI")
    if env_bin and Path(env_bin).is_file():
        return Path(env_bin)
    candidates = [
        ROOT.parent / ".cargo-target" / "release" / "cddb_cli",
        ROOT / "target" / "release" / "cddb_cli",
        ROOT.parent / ".cargo-target" / "debug" / "cddb_cli",
        ROOT / "target" / "debug" / "cddb_cli",
    ]
    for cand in candidates:
        if cand.is_file():
            return cand
    subprocess.run(
        ["cargo", "build", "--release", "--bin", "cddb_cli"],
        cwd=ROOT,
        check=True,
    )
    for cand in candidates:
        if cand.is_file():
            return cand
    raise RuntimeError("Rust cddb_cli binary not found")


def run_cmd(
    cmd: list[str], cwd: Path = ROOT, env: dict[str, str] | None = None
) -> tuple[int, str, str]:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    proc = subprocess.run(
        cmd, cwd=str(cwd), capture_output=True, text=True, env=merged_env, timeout=120
    )
    return proc.returncode, proc.stdout, proc.stderr


def discover_rust_tests() -> list[str]:
    names: list[str] = []
    targets = sorted((ROOT / "src").rglob("*.rs")) + sorted((ROOT / "tests").rglob("*.rs"))
    for p in targets:
        lines = p.read_text(encoding="utf-8").splitlines()
        in_test = False
        for line in lines:
            s = line.strip()
            if s == "#[test]":
                in_test = True
                continue
            if in_test:
                if s.startswith("#["):
                    continue
                m = re.match(r"^(?:pub\s+)?fn\s+([A-Za-z0-9_]+)\s*\(", s)
                if m:
                    names.append(m.group(1))
                    in_test = False
                elif s:
                    in_test = False
    return names


def parse_test_results(stdout: str) -> dict[str, str]:
    results: dict[str, str] = {}
    for line in stdout.splitlines():
        m = re.match(r"^test\s+(\S+)\s+\.\.\.\s+(ok|FAILED|ignored)\s*$", line.strip())
        if m:
            results[m.group(1)] = m.group(2)
    return results


def decode_cdcs_summary(blob: bytes) -> dict:
    assert blob[:4] == b"CDCS"
    version, dir_offset, dir_len = struct.unpack_from("<IQI", blob, 4)
    assert version == 1 and dir_len >= 4
    dir_bytes = blob[dir_offset : dir_offset + dir_len]
    dir_crc = struct.unpack_from("<I", dir_bytes, 0)[0]
    dir_payload = dir_bytes[4:]
    assert (zlib.crc32(dir_payload) & 0xFFFF_FFFF) == dir_crc
    pos = 0
    count = struct.unpack_from("<I", dir_payload, pos)[0]
    pos += 4
    cols: dict[str, dict] = {}
    for _ in range(count):
        nlen = struct.unpack_from("<I", dir_payload, pos)[0]
        pos += 4
        name = dir_payload[pos : pos + nlen].decode("utf-8")
        pos += nlen
        kind = dir_payload[pos]
        pos += 1
        offset, byte_len, sec_crc = struct.unpack_from("<QII", dir_payload, pos)
        pos += 16
        sec = blob[offset : offset + byte_len]
        assert (zlib.crc32(sec) & 0xFFFF_FFFF) == sec_crc
        cols[name] = {"kind": kind, "byte_len": byte_len}
    return {"version": version, "num_cols": count, "columns": cols}


def capture_cli_suite(cli_bin: Path) -> dict:
    suite: dict = {"simple": {}, "wal": {}, "cdcs": {}, "column_query": []}

    for key, args in [
        ("help_long", ["--help"]),
        ("help_short", ["-h"]),
        ("selftest", ["selftest"]),
        ("crc32_empty", ["crc32", ""]),
        ("crc32_123456789", ["crc32", "313233343536373839"]),
        ("crc32_mixed", ["crc32", "00ff1337636444422d7635"]),
        ("crc32_517", ["crc32", bytes((i * 131) & 0xFF for i in range(517)).hex()]),
    ]:
        rc, out, err = run_cmd([str(cli_bin), *args])
        suite["simple"][key] = {"rc": rc, "stdout": out, "stderr": err}

    for rows, thresh, seed in [
        (0, 100, 1),
        (1, 500, 11),
        (64, 5000, 42),
        (4096, 3333, 99),
        (4097, 3333, 99),
        (10000, 4500, 777),
    ]:
        rc, out, err = run_cmd([str(cli_bin), "column-query", str(rows), str(thresh), str(seed)])
        suite["column_query"].append(
            {"rows": rows, "thresh": thresh, "seed": seed, "rc": rc, "stdout": out, "stderr": err}
        )

    with tempfile.TemporaryDirectory(prefix="cddb_mig_") as td:
        tmpdir = Path(td)
        wal_path = tmpdir / "sample.wal"
        rc_we, out_we, err_we = run_cmd([str(cli_bin), "wal-encode", str(wal_path), "35", "1234567"])
        wal_bytes = wal_path.read_bytes()
        rc_wd, out_wd, err_wd = run_cmd([str(cli_bin), "wal-decode", str(wal_path)])
        suite["wal"] = {
            "encode": {"rc": rc_we, "stdout": out_we, "stderr": err_we},
            "decode": {"rc": rc_wd, "stdout": out_wd, "stderr": err_wd},
            "wal_len": len(wal_bytes),
            "wal_sha256": hashlib.sha256(wal_bytes).hexdigest(),
        }

        snap_path = tmpdir / "sample.cdcs"
        rc_sw, out_sw, err_sw = run_cmd([str(cli_bin), "snapshot-write", str(snap_path), "5000", "777"])
        snap_bytes = snap_path.read_bytes()
        rc_sv, out_sv, err_sv = run_cmd([str(cli_bin), "snapshot-verify", str(snap_path), "score"])
        suite["cdcs"] = {
            "write": {
                "rc": rc_sw,
                "stdout": out_sw.replace(str(snap_path), "<SNAP_PATH>"),
                "stderr": err_sw,
            },
            "verify": {"rc": rc_sv, "stdout": out_sv, "stderr": err_sv},
            "cdcs_summary": decode_cdcs_summary(snap_bytes),
        }

    return suite


def do_snapshot(snapshot_path: Path) -> int:
    rust_cli = find_rust_cli()
    env = {"CDDB_CLI_BIN": str(rust_cli)}
    orc_rc, orc_out, orc_err = run_cmd([sys.executable, "oracles/verify_cddb_oracle.py"], env=env)
    if orc_rc != 0:
        print(f"ERROR: oracles/verify_cddb_oracle.py failed:\n{orc_err}", file=sys.stderr)
        return 1

    cargo_rc, cargo_out, cargo_err = run_cmd(["cargo", "test", "--all-features"])
    rust_test_names = discover_rust_tests()
    if cargo_rc == 0:
        parsed = parse_test_results(cargo_out)
        cargo_status = {
            "ran": True,
            "returncode": 0,
            "passed": sum(1 for v in parsed.values() if v == "ok"),
            "total": len(parsed),
        }
    else:
        cargo_status = {
            "ran": False,
            "returncode": cargo_rc,
            "note": (cargo_err or cargo_out).strip().splitlines()[0] if (cargo_err or cargo_out).strip() else "cargo failed",
            "discovered_tests": len(rust_test_names),
        }

    info_bin = ROOT.parent / "INFO" / "build" / "info"
    info_baseline = None
    if info_bin.is_file():
        rs_files = sorted((ROOT / "src").rglob("*.rs"))
        with tempfile.TemporaryDirectory(prefix="cddb_info_") as td:
            concat_p = Path(td) / "rs_concat.txt"
            alpha_p = Path(td) / "rs_alpha.txt"
            concat_p.write_bytes(b"".join(p.read_bytes() for p in rs_files))
            rc1, _, _ = run_cmd([str(info_bin), "alpha-canon", str(concat_p), str(alpha_p), "--lang", "c"])
            rc2, iout, _ = run_cmd([str(info_bin), "eval-bpb", str(alpha_p)])
            if rc1 == 0 and rc2 == 0:
                info_baseline = iout.strip()

    snapshot = {
        "version": 1,
        "rust_cli_path": str(rust_cli),
        "rust_cli_bytes": rust_cli.stat().st_size,
        "rust_test_names": rust_test_names,
        "cargo_test_status": cargo_status,
        "oracle_python": {"returncode": orc_rc, "stdout": orc_out.strip()},
        "info_baseline": info_baseline,
        "cli_suite": capture_cli_suite(rust_cli),
    }

    snapshot_path.parent.mkdir(parents=True, exist_ok=True)
    snapshot_path.write_text(json.dumps(snapshot, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(
        f"SNAPSHOT_OK: path={snapshot_path} rust_cli={rust_cli} ({rust_cli.stat().st_size} B) "
        f"tests={len(rust_test_names)} oracle='{orc_out.strip()}'"
    )
    return 0


def do_verify(snapshot_path: Path, c_cli: Path, c_tests: Path) -> int:
    if not snapshot_path.is_file():
        print(f"ERROR: snapshot not found: {snapshot_path}", file=sys.stderr)
        return 1
    if not c_cli.is_file():
        print(f"ERROR: C17 CLI binary not found: {c_cli}", file=sys.stderr)
        return 1
    if not c_tests.is_file():
        print(f"ERROR: C17 test runner binary not found: {c_tests}", file=sys.stderr)
        return 1

    snap = json.loads(snapshot_path.read_text(encoding="utf-8"))

    # 1. Python oracle parity
    orc_rc, orc_out, orc_err = run_cmd(
        [sys.executable, "oracles/verify_cddb_oracle.py"],
        env={"CDDB_CLI_BIN": str(c_cli)},
    )
    if orc_rc != 0:
        print(f"FAIL: oracles/verify_cddb_oracle.py exited {orc_rc}:\n{orc_err}", file=sys.stderr)
        return 1
    if orc_out.strip() != snap["oracle_python"]["stdout"]:
        print(
            f"FAIL: oracle stdout mismatch:\n  got:  {orc_out.strip()}\n  want: {snap['oracle_python']['stdout']}",
            file=sys.stderr,
        )
        return 1

    # 2. C17 unit & integration tests matching all 21 Rust test cases
    trc, tout, terr = run_cmd([str(c_tests)])
    if trc != 0:
        print(f"FAIL: {c_tests} exited {trc}\nSTDOUT:\n{tout}\nSTDERR:\n{terr}", file=sys.stderr)
        return 1
    c_results = parse_test_results(tout)
    expected_names = set(snap["rust_test_names"])
    missing = sorted(expected_names - set(c_results.keys()))
    failed = sorted(k for k, v in c_results.items() if v != "ok")
    if missing:
        print(f"FAIL: C17 test runner missing Rust test equivalents: {missing}", file=sys.stderr)
        return 1
    if failed:
        print(f"FAIL: C17 test runner failures: {failed}", file=sys.stderr)
        return 1

    # 3. Differential CLI suite parity
    got_suite = capture_cli_suite(c_cli)
    want_suite = snap["cli_suite"]

    if got_suite["simple"] != want_suite["simple"]:
        print(f"FAIL: simple CLI mismatch:\n  got={got_suite['simple']}\n  want={want_suite['simple']}", file=sys.stderr)
        return 1
    if got_suite["column_query"] != want_suite["column_query"]:
        print(f"FAIL: column-query parity mismatch", file=sys.stderr)
        for g, w in zip(got_suite["column_query"], want_suite["column_query"]):
            if g != w:
                print(f"  got={g}\n  want={w}", file=sys.stderr)
        return 1
    if got_suite["wal"] != want_suite["wal"]:
        print(f"FAIL: WAL parity mismatch:\n  got={got_suite['wal']}\n  want={want_suite['wal']}", file=sys.stderr)
        return 1
    if got_suite["cdcs"] != want_suite["cdcs"]:
        print(f"FAIL: CDCS parity mismatch:\n  got={got_suite['cdcs']}\n  want={want_suite['cdcs']}", file=sys.stderr)
        return 1

    print(
        f"ORACLE_VERIFY_PASS: 100% parity verified | "
        f"c_tests={len(c_results)}/{len(expected_names)} ok | "
        f"rust={snap['rust_cli_bytes']} B -> c17={c_cli.stat().st_size} B | "
        f"wal_sha256=exact | cdcs=exact | column_query=6/6 exact"
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="cdDB Rust->C17 differential migration oracle")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--snapshot", action="store_true", help="Snapshot Rust CLI/oracle baseline")
    g.add_argument("--verify", action="store_true", help="Verify C17 build against Rust snapshot")
    ap.add_argument("--snapshot-file", type=Path, default=DEFAULT_SNAPSHOT)
    ap.add_argument("--c-cli", type=Path, default=DEFAULT_C_CLI)
    ap.add_argument("--c-tests", type=Path, default=DEFAULT_C_TESTS)
    args = ap.parse_args()

    if args.snapshot:
        return do_snapshot(args.snapshot_file)
    return do_verify(args.snapshot_file, args.c_cli, args.c_tests)


if __name__ == "__main__":
    sys.exit(main())
