#!/usr/bin/env python3
"""
Run the pipeline for one or more months from this machine (no Step Functions).

Same code and the same rules as the deployed state machine, driven locally:
  Tournaments (resumable list fetch; skipped if the list exists, unless
  --refresh-list) -> SplitIds -> per chunk: DetailsChunk, ReportsChunk (each
  called again while remaining > 0 and progress > 0) -> MergeChunks -> Validate.

Use it when FIDE blocks AWS addresses: requests go out from this machine's IP,
at the same polite rate (SSM-free defaults: 0.3 req/s), one request at a time.
All output goes to S3 exactly as a Lambda run would write it, and every step
resumes from what is already stored, so stopping and restarting is safe.

On FideBlocked it waits like the state machine (30m, 1h, 2h, 4h, 4h) and then
stops everything. A chunk with no progress (every remaining tournament failed)
is retried after STUCK_WAIT_S, up to GIVE_UP_AFTER_RUNS calls, after which those
tournaments count as given up (recorded in the failures files). Any other error
in a month is logged and the run moves on to the next month; the summary at the
end lists failed months.

A month whose S3 data is already complete skips the chunk loops and goes
straight to merge + validate, which writes coverage_complete.json.

With --max-requests N it runs one small batch instead: at most about N FIDE
requests, no waiting or retrying on a block (the first block signal ends the
batch), then exit 0. scripts/fide_batch.sh runs this from a systemd timer, so
FIDE's per-IP quota refills between batches and a reboot costs one batch.

Examples:
  uv run scripts/run_month_local.py --month 2024-04
  uv run scripts/run_month_local.py --month 2024-01 --month 2024-02 --refresh-list
  uv run scripts/run_month_local.py --all-prod   # every prod month without
                                                 # coverage_complete.json, newest first
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(REPO), str(REPO / "src" / "scraper")]

from fide_http import FideBlocked  # noqa: E402
from pipeline_common import GIVE_UP_AFTER_RUNS  # noqa: E402

logger = logging.getLogger("run_month_local")

BLOCK_WAITS_S = [1800, 3600, 7200, 14400, 14400]
CALL_BUDGET_S = 1800  # per worker call; parts are flushed every 50 / 5 min anyway
STUCK_WAIT_S = 600


class StillBlocked(SystemExit):
    """FIDE kept blocking after every wait: stop the whole run."""


class BatchOver(Exception):
    """--max-requests batch is finished: requests used up, or FIDE blocked us."""


class Batch:
    """Request budget and counters for one --max-requests batch."""

    def __init__(self, max_requests: int):
        self.left = max_requests
        self.used = {"details": 0, "reports": 0}
        self.saved = {"details": 0, "reports": 0}
        self.failed = 0

    def call(self, name: str, kind: str, fn, event: dict) -> None:
        """One worker call. Failures wait for a later batch: retrying them now
        would count as separate runs toward giving a tournament up."""
        if self.left <= 0:
            raise BatchOver("requests used up")
        ev = {**event, "max_requests": self.left, "retry_block": False}
        try:
            r = fn(ev, Budget(CALL_BUDGET_S))
        except FideBlocked as e:
            self.saved[kind] += (getattr(e, "chunk_result", None) or {}).get(
                "progress", 0
            )
            raise BatchOver(f"blocked: {e}") from e
        used = r["fetch_stats"]["requests"]
        self.left -= used
        self.used[kind] += used
        self.saved[kind] += r["progress"]
        self.failed += r["failed"]
        logger.info(
            "%s: %d requests, saved %d, remaining %d, %d requests left in batch",
            name,
            used,
            r["progress"],
            r["remaining"],
            self.left,
        )
        if r["stopped"] != "complete":
            raise BatchOver(r["stopped"])


class Budget:
    """Stands in for the Lambda context: how long one worker call may run."""

    def __init__(self, seconds: float):
        self.end = time.monotonic() + seconds

    def get_remaining_time_in_millis(self) -> int:
        return int(max(0, self.end - time.monotonic()) * 1000)


def call_with_block_waits(name: str, fn, event: dict) -> dict:
    for attempt, wait in enumerate([0] + BLOCK_WAITS_S):
        if wait:
            logger.warning(
                "%s blocked; waiting %d min (attempt %d of %d)",
                name,
                wait // 60,
                attempt + 1,
                len(BLOCK_WAITS_S) + 1,
            )
            time.sleep(wait)
        try:
            return fn(dict(event), Budget(CALL_BUDGET_S))
        except FideBlocked as e:
            last = e
    raise StillBlocked(f"{name}: still blocked after all waits: {last}")


def loop_until_done(name: str, fn, event: dict) -> dict:
    """Call fn again while remaining > 0 (the ASL Choice). Calls with no
    progress are retried after STUCK_WAIT_S; each writes a failures file, so
    after GIVE_UP_AFTER_RUNS of them the failing tournaments count as given up."""
    stuck = 0
    while True:
        r = call_with_block_waits(name, fn, event)
        rem, prog = r.get("remaining", 0), r.get("progress", 0)
        logger.info(
            "%s: progress=%s remaining=%s failed=%s stopped=%s",
            name,
            prog,
            rem,
            r.get("failed"),
            r.get("stopped"),
        )
        if rem <= 0:
            return r
        if prog > 0:
            stuck = 0
            continue
        stuck += 1
        if stuck >= GIVE_UP_AFTER_RUNS + 1:
            raise RuntimeError(
                f"{name} stuck: {rem} remaining, no progress. "
                f"Failures: {r.get('failed_sample')}"
            )
        logger.warning(
            "%s: no progress (%s remaining); retrying in %d min",
            name,
            rem,
            STUCK_WAIT_S // 60,
        )
        time.sleep(STUCK_WAIT_S)


def run_month(year: int, month: int, args, batch: Batch | None = None) -> dict:
    from handlers import details_chunk, ensure_run_name, reports_chunk, split_ids
    from handlers import tournaments

    run_type = args.run_type
    run_name = f"{year}-{month:02d}" if run_type == "prod" else args.run_name
    base_event = ensure_run_name.lambda_handler(
        {
            "input": {
                "year": year,
                "month": month,
                "run_type": run_type,
                "run_name": run_name,
                "federations_s3_uri": args.federations_s3_uri,
                "bucket": args.bucket,
                "override": args.refresh_list,
                "details_rate_limit": args.rate,
                "reports_rate_limit": args.rate,
                "tournaments_rate_limit": args.rate,
            }
        },
        None,
    )
    t0 = time.time()
    logger.info("=== %s: tournament list", run_name)
    # Already stored for --max-requests months, so this sends nothing then.
    loop_until_done(f"{run_name} tournaments", tournaments.lambda_handler, base_event)

    from coverage import load_month

    base = f"{run_type}/{run_name}"
    cov = load_month(args.bucket, base).coverage()
    if not cov.missing_details and not cov.missing_reports:
        logger.info("=== %s: already complete in S3; merge + validate only", run_name)
        return finish(run_name, run_type, args, t0)
    logger.info(
        "=== %s: %d details and %d reports missing",
        run_name,
        len(cov.missing_details),
        len(cov.missing_reports),
    )

    logger.info("=== %s: split", run_name)
    split = split_ids.lambda_handler(dict(base_event), None)
    if not split.get("success", True) or not split.get("chunks"):
        raise SystemExit(f"split_ids failed: {split}")
    chunks = split["chunks"]

    if batch is not None:
        from get_tournament_details import _read_ids_from_path

        missing = {
            "details": set(cov.missing_details),
            "reports": set(cov.missing_reports),
        }
        handlers = {
            "details": details_chunk.lambda_handler,
            "reports": reports_chunk.lambda_handler,
        }
        for c in chunks:
            i, n = c["chunk_index"], c["chunk_count"]
            ids = {str(t) for t in _read_ids_from_path(c["input_path"])}
            for kind, fn in handlers.items():
                if ids & missing[kind]:
                    ev = {**base_event, "chunk_index": i, "chunk_count": n}
                    batch.call(f"{run_name} chunk {i}/{n} {kind}", kind, fn, ev)
        return finish(run_name, run_type, args, t0)

    for c in chunks:
        ev = {
            **base_event,
            "chunk_index": c["chunk_index"],
            "chunk_count": c["chunk_count"],
        }
        label = f"{run_name} chunk {c['chunk_index']}/{c['chunk_count']}"
        loop_until_done(f"{label} details", details_chunk.lambda_handler, ev)
        loop_until_done(f"{label} reports", reports_chunk.lambda_handler, ev)

    return finish(run_name, run_type, args, t0)


def finish(run_name: str, run_type: str, args, t0: float) -> dict:
    import merge_chunks
    import validate_pipeline

    logger.info("=== %s: merge + validate", run_name)
    m = merge_chunks.run(args.bucket, run_type, run_name)
    v = validate_pipeline.run(args.bucket, run_type, run_name)
    out = {
        "month": run_name,
        "minutes": round((time.time() - t0) / 60, 1),
        "rows": m["rows"],
        "coverage": {
            k: v
            for k, v in m["coverage"].items()
            if not k.endswith("_sample") and not k.endswith("_ids")
        },
        "report": v["report_uri"],
    }
    logger.info("=== %s done: %s", run_name, json.dumps(out))
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--month", action="append", help="YYYY-MM (repeatable)")
    ap.add_argument(
        "--all-prod",
        action="store_true",
        help="every prod month with an ID list but no coverage_complete.json, "
        "newest first",
    )
    ap.add_argument("--bucket", default="fide-glicko")
    ap.add_argument("--rate", type=float, default=0.3, help="requests/s per step")
    ap.add_argument(
        "--refresh-list",
        action="store_true",
        help="Refetch the month's tournament list even if one exists",
    )
    ap.add_argument("--run-type", default="prod", choices=["prod", "custom"])
    ap.add_argument("--run-name", help="required for --run-type custom")
    ap.add_argument(
        "--federations-s3-uri", help="federations CSV to use (e.g. a test subset)"
    )
    ap.add_argument(
        "--max-requests",
        type=int,
        help="run one small batch of about this many FIDE requests, then exit",
    )
    args = ap.parse_args()
    if args.max_requests is not None and args.max_requests < 1:
        raise SystemExit("--max-requests must be at least 1")
    if args.max_requests is not None and args.refresh_list:
        raise SystemExit("--max-requests cannot limit --refresh-list requests")
    if args.run_type == "custom" and not args.run_name:
        raise SystemExit("--run-name is required with --run-type custom")
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    if args.rate > 0.5:
        raise SystemExit("--rate above 0.5 req/s is not allowed (FIDE blocks per IP)")

    months = list(args.month or [])
    if args.all_prod:
        months += [m for m in pending_prod_months(args.bucket) if m not in months]
    if not months:
        raise SystemExit("give --month or --all-prod")
    logger.info("%d months to run: %s", len(months), " ".join(months))

    from coverage import IncompleteRunError

    batch = Batch(args.max_requests) if args.max_requests else None
    stopped = "nothing left"
    results, failed, pending = [], [], []
    for i, m in enumerate(months, 1):
        logger.info("##### month %d of %d: %s", i, len(months), m)
        y, mo = (int(x) for x in m.split("-"))
        try:
            results.append(run_month(y, mo, args, batch))
        except BatchOver as e:
            stopped = str(e)
            break
        except StillBlocked:
            raise
        except IncompleteRunError as e:
            # Usually provisional "no data" skips waiting for a confirming
            # sighting a day later; the next --all-prod run finishes them.
            logger.warning("%s not complete yet; moving on: %s", m, e)
            pending.append({"month": m, "reason": str(e)[:300]})
        except Exception as e:  # one bad month must not stop the backfill
            logger.exception("%s failed; moving on", m)
            failed.append({"month": m, "error": f"{type(e).__name__}: {e}"[:500]})
    summary = {"done": results, "pending": pending, "failed": failed}
    print(json.dumps(summary, indent=2))
    if batch is not None:
        logger.info(
            "BATCH month=%s stopped=%r used=%s saved=%s fetch_failures=%d",
            m,
            stopped,
            batch.used,
            batch.saved,
            batch.failed,
        )
    return 1 if failed else 0


def pending_prod_months(bucket: str) -> list[str]:
    """prod months with data/tournament_ids.txt and no completion marker."""
    import boto3

    s3 = boto3.client("s3")
    have_ids, complete = set(), set()
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix="prod/"
    ):
        for o in page.get("Contents", []):
            parts = o["Key"].split("/")
            if len(parts) < 4:
                continue
            month, rest = parts[1], "/".join(parts[2:])
            if rest == "data/tournament_ids.txt" and o["Size"] > 1:
                have_ids.add(month)
            elif rest == "reports/coverage_complete.json":
                complete.add(month)
    return sorted(have_ids - complete, reverse=True)


if __name__ == "__main__":
    sys.exit(main())
