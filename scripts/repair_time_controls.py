#!/usr/bin/env python3
"""
Repair time controls in stored tournament details from the saved raw HTML.

Early scraper versions stored "S" for every tournament. This rewrites
time_control and adds the original text and clock settings
(time_control_raw, tc_*). It makes no requests to FIDE.

  --mode extract   read the time control of every saved page into --map
  --mode dry-run   report what would change (default)
  --mode backup    copy every details parquet to BACKUP_PREFIX and verify it
  --mode apply     rewrite the files; refuses files without a matching backup

coverage.py picks rows from the newest file, by S3 modification time, so each
month's files are rewritten in their original order, over a second apart.
Run on 2026-12-22 in the order extract, dry-run, backup, apply.
"""

import argparse
import gzip
import html
import io
import json
import multiprocessing
import re
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "scraper"))
from coverage import DETAILS_FILE_RE  # noqa: E402
from get_tournament_details import clock_columns, parse_time_control  # noqa: E402

BUCKET = "fide-glicko"
BACKUP_PREFIX = "backups/2026-12-22-time-control/"
ORDER_KEY = BACKUP_PREFIX + "original_order.json"
NEW_COLUMNS = {
    "time_control_raw": pa.string(),
    "tc_periods": pa.string(),
    "tc_base_minutes": pa.float64(),
    "tc_increment_seconds": pa.float64(),
    "tc_is_delay": pa.bool_(),
}
s3 = boto3.client(
    "s3", config=Config(max_pool_connections=32, retries={"max_attempts": 8})
)


def list_objects(prefix: str) -> list[dict]:
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
    return [o for page in pages for o in page.get("Contents", [])]


def details_files() -> list[dict]:
    out = []
    for o in list_objects("prod/"):
        name = o["Key"].rsplit("/", 1)[-1]
        if o["Key"].endswith("/data/tournament_details.parquet") or (
            "/data/tournament_details_" in o["Key"] and DETAILS_FILE_RE.search(name)
        ):
            out.append(o)
    return out


def read(key: str) -> bytes:
    return s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()


PAGE = re.compile(rb"!!FIDE!!id=(\d+)!!")
TIME_CONTROL = re.compile(rb"Time Control</td>\s*<td[^>]*>(.*?)</td>", re.S)


def page_texts(key: str) -> list[tuple[str, str | None]]:
    """(tournament_id, time control text) for each page in one raw file."""
    parts = PAGE.split(gzip.decompress(read(key)))
    out = []
    for tid, page in zip(parts[1::2], parts[2::2]):
        cell = TIME_CONTROL.search(page)
        text = None
        if cell:
            text = re.sub(r"<[^>]+>", "", cell[1].decode("utf-8", "replace"))
            text = re.sub(r"\s+", " ", html.unescape(text)).strip()
        out.append((tid.decode(), text))
    return out


def extract(map_path: str) -> None:
    keys = [
        o["Key"]
        for o in list_objects("prod/")
        if "/raw/details/" in o["Key"] and o["Key"].endswith(".html.gz")
    ]
    # spawn: S3 clients must not be shared across forked processes
    with multiprocessing.get_context("spawn").Pool(8) as pool:
        rows = [
            r
            for part in pool.imap_unordered(page_texts, keys, chunksize=4)
            for r in part
        ]
    df = pd.DataFrame(rows, columns=["tournament_id", "tc"]).drop_duplicates()
    clash = int(df["tournament_id"].duplicated().sum())
    print(f"{len(keys)} raw files, {len(df)} tournaments, {clash} conflicting texts")
    if clash:
        sys.exit("saved pages disagree about a time control")
    Path(map_path).parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(map_path, index=False)


def repaired(table: pa.Table, texts: dict[str, str]) -> tuple[pa.Table, Counter]:
    """The table with corrected time controls; all other columns unchanged."""
    if table.num_rows == 0 or "time_control" not in table.column_names:
        return table, Counter(untouched_files=1)
    stats: Counter = Counter(rows=table.num_rows)
    codes, clocks = [], []
    for tid, ok, old in zip(
        table.column("tournament_id").to_pylist(),
        table.column("success").to_pylist(),
        table.column("time_control").to_pylist(),
    ):
        text = texts.get(str(tid)) if ok else None
        if ok and text is None:
            stats["no_raw_page"] += 1
        # Without the page the stored value cannot be trusted
        code = parse_time_control(text)[0] if text else None
        stats[f"{old}->{code}"] += 1
        codes.append(code)
        clocks.append(clock_columns(text))
        stats["clock_parsed"] += clocks[-1]["tc_periods"] is not None
    i = table.column_names.index("time_control")
    out = table.set_column(i, "time_control", pa.array(codes, pa.string()))
    for name, kind in NEW_COLUMNS.items():
        if name in out.column_names:
            out = out.drop_columns([name])
        out = out.append_column(name, pa.array([c[name] for c in clocks], kind))
    kept = [c for c in table.column_names if c not in {"time_control", *NEW_COLUMNS}]
    if not out.select(kept).equals(table.select(kept)):
        raise RuntimeError("other columns changed")
    # pandas metadata describes the old columns
    return out.replace_schema_metadata(None), stats


def to_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def backup(files: list[dict]) -> None:
    done = {o["Key"]: o["ETag"] for o in list_objects(BACKUP_PREFIX)}

    def copy(o: dict) -> None:
        target = BACKUP_PREFIX + o["Key"]
        if target not in done:  # never overwrite an existing backup
            s3.copy_object(
                Bucket=BUCKET,
                Key=target,
                CopySource={"Bucket": BUCKET, "Key": o["Key"]},
            )

    with ThreadPoolExecutor(16) as pool:
        list(pool.map(copy, files))
    saved = {o["Key"]: o["ETag"] for o in list_objects(BACKUP_PREFIX)}
    bad = [o["Key"] for o in files if saved.get(BACKUP_PREFIX + o["Key"]) != o["ETag"]]
    print(f"backup: {len(files)} files, {len(bad)} without an identical copy")
    if bad:
        sys.exit(f"backup incomplete, e.g. {bad[:3]}")
    if ORDER_KEY not in saved:
        ordered = sorted(files, key=lambda o: o["LastModified"])
        body = json.dumps([[o["Key"], o["LastModified"].isoformat()] for o in ordered])
        s3.put_object(Bucket=BUCKET, Key=ORDER_KEY, Body=body.encode())


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--map",
        default="data/time_control_map.parquet",
        help="parquet with tournament_id, tc (written by --mode extract)",
    )
    p.add_argument(
        "--mode", choices=["extract", "dry-run", "backup", "apply"], default="dry-run"
    )
    args = p.parse_args()
    if args.mode == "extract":
        return extract(args.map)
    texts = dict(
        pd.read_parquet(args.map, columns=["tournament_id", "tc"]).itertuples(
            index=False
        )
    )
    files = details_files()
    print(f"{len(files)} details files, {len(texts)} tournaments with saved pages")
    if args.mode == "backup":
        return backup(files)

    backups = {}
    if args.mode == "apply":
        backups = {o["Key"]: o["ETag"] for o in list_objects(BACKUP_PREFIX)}

    # An interrupted apply changes modification times, so use the saved order
    order = {o["Key"]: o["LastModified"].isoformat() for o in files}
    if args.mode == "apply":
        order = dict(json.loads(read(ORDER_KEY)))
        if set(order) != {o["Key"] for o in files}:
            sys.exit("details files changed since the backup")
    months: dict[str, list[dict]] = {}
    for o in sorted(files, key=lambda o: order[o["Key"]]):
        months.setdefault(o["Key"].split("/")[1], []).append(o)

    def do_month(month: str) -> tuple[Counter, Counter]:
        merged, chunks = Counter(), Counter()
        for o in months[month]:
            key = o["Key"]
            started = time.monotonic()
            data = read(key)
            table, stats = repaired(pq.read_table(io.BytesIO(data)), texts)
            (merged if key.endswith("tournament_details.parquet") else chunks).update(
                stats
            )
            if args.mode != "apply":
                continue
            if backups.get(BACKUP_PREFIX + key) != o["ETag"]:
                # Rewritten by an earlier, interrupted apply: write it again so
                # the month's files keep their order. Anything else is an error.
                if BACKUP_PREFIX + key not in backups or not set(NEW_COLUMNS) <= set(
                    pq.read_schema(io.BytesIO(data)).names
                ):
                    raise RuntimeError(f"no matching backup for {key}")
            body = to_bytes(table)
            s3.put_object(Bucket=BUCKET, Key=key, Body=body)
            if not pq.read_table(io.BytesIO(read(key))).equals(table):
                raise RuntimeError(f"read-back differs for {key}")
            time.sleep(max(0.0, 1.2 - (time.monotonic() - started)))
        return merged, chunks

    merged, chunks = Counter(), Counter()
    with ThreadPoolExecutor(16) as pool:
        for m, c in pool.map(do_month, months):
            merged.update(m)
            chunks.update(c)
    print(f"{args.mode}: merged files  {dict(merged)}")
    print(f"{args.mode}: chunks/parts  {dict(chunks)}")


if __name__ == "__main__":
    main()
