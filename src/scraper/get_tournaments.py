#!/usr/bin/env python3
"""
Fast FIDE tournament scraper using direct AJAX calls.

This script fetches tournament lists for all federations using direct HTTP
requests to the JSON endpoints, which is much faster than using a headless browser.
"""

import argparse
import asyncio
import csv
import io
import json
import logging
import re
import signal
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, List, Optional, Tuple, Union

import aiohttp

from fide_http import USER_AGENT

from raw_utils import build_concatenated_gzip
from s3_io import (
    build_local_path_for_run,
    build_s3_uri,
    download_to_file,
    is_s3_path,
    output_exists,
    resolve_latest_federations_local,
    write_output,
)

# Base URLs for FIDE tournament endpoints
TOURNAMENTS_URL = "https://ratings.fide.com/a_tournaments.php"
PERIODS_URL = "https://ratings.fide.com/a_tournaments_panel.php"

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Lambda hard timeout (ms) — standard functions max at 15 minutes
_LAMBDA_MAX_MS = 900_000


def _lambda_remaining_ms(lambda_context: Optional[Any]) -> Optional[int]:
    """Best-effort remaining time when running inside AWS Lambda."""
    if lambda_context is None:
        return None
    fn = getattr(lambda_context, "get_remaining_time_in_millis", None)
    if fn is None or not callable(fn):
        return None
    try:
        return int(fn())
    except Exception:
        return None


# Global state for graceful shutdown
_shutdown_requested = False
_shutdown_state = {}


@dataclass
class Tournament:
    """Represents a tournament with its metadata."""

    tournament_id: str
    name: str
    location: str
    # Pairing system, same codes as "system" in the details data: 's' = Swiss,
    # 'r' = round robin, 't' = team, ... NOT the time control, which the list
    # does not contain (only details pages do).
    system: str
    start_date: str
    end_date: str
    federation: str


def format_time(seconds: float) -> str:
    """
    Format time in seconds to a human-readable string.

    Args:
        seconds: Time in seconds.

    Returns:
        Formatted time string (e.g., "1h 23m 45s" or "45.2s").
    """
    if seconds < 60:
        return f"{seconds:.1f}s"
    elif seconds < 3600:
        minutes = int(seconds // 60)
        secs = seconds % 60
        return f"{minutes}m {secs:.1f}s"
    else:
        hours = int(seconds // 3600)
        minutes = int((seconds % 3600) // 60)
        secs = seconds % 60
        return f"{hours}h {minutes}m {secs:.1f}s"


def is_valid_tournament_id(tournament_id: str) -> bool:
    """Check if tournament ID is numeric (digits only). IDs are conceptually strings."""
    if not tournament_id or not str(tournament_id).strip():
        return False
    return str(tournament_id).strip().isdigit()


def read_federations(federations_path: Path) -> List[Tuple[str, str]]:
    """
    Read federation codes and names from a CSV file.

    Args:
        federations_path: Path to the CSV file with 'code' and 'name' columns.

    Returns:
        List of tuples (code, name) for each federation.

    Raises:
        FileNotFoundError: If the federations file doesn't exist.
        ValueError: If the CSV file is malformed or empty.
    """
    if not federations_path.exists():
        raise FileNotFoundError(f"Federations file not found: {federations_path}")

    federations = []
    with open(federations_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if (
            reader.fieldnames is None
            or "code" not in reader.fieldnames
            or "name" not in reader.fieldnames
        ):
            raise ValueError("CSV file must contain 'code' and 'name' columns")
        for row in reader:
            code = (row.get("code") or "").strip()
            name = (row.get("name") or "").strip()
            if code:  # Skip empty rows
                federations.append((code, name))

    if not federations:
        raise ValueError(
            "Federations file is empty or has no valid rows (code column required)"
        )
    return federations


def parse_tournament_row(row: List, federation: str) -> Optional[Tournament]:
    """
    Parse a tournament row from the JSON response.

    Row format: [id, name_link, location, system, start, end_link, period_text, period, ?]

    Args:
        row: List representing a tournament row from the JSON response.
        federation: Federation code.

    Returns:
        Tournament object if parsing succeeds, None otherwise.
    """
    try:
        tournament_id = str(row[0]).strip() if len(row) > 0 else None
        if not tournament_id:
            return None
        if not is_valid_tournament_id(tournament_id):
            logger.warning(f"Non-numeric tournament ID skipped: {tournament_id!r}")
            return None

        # Extract name from HTML link: "<a href=\/report.phtml?event=399495>4th Annual Forester Open<\/a>"
        name_html = row[1] if len(row) > 1 else ""
        name_start = name_html.find(">") + 1
        name_end = name_html.find("</a>")
        if name_start > 0 and name_end > 0:
            name = name_html[name_start:name_end]
        else:
            # Fallback: try to extract from any HTML
            name = re.sub(r"<[^>]+>", "", name_html).strip() or name_html

        location = row[2] if len(row) > 2 else ""
        system = row[3] if len(row) > 3 else ""
        start_date = row[4] if len(row) > 4 else ""

        # End date is in a link too
        end_html = row[5] if len(row) > 5 else ""
        end_start = end_html.find(">") + 1
        end_end = end_html.find("</a>")
        if end_start > 0 and end_end > 0:
            end_date = end_html[end_start:end_end]
        else:
            end_date = re.sub(r"<[^>]+>", "", end_html).strip() or end_html

        return Tournament(
            tournament_id=tournament_id,
            name=name,
            location=location,
            system=system,
            start_date=start_date,
            end_date=end_date,
            federation=federation,
        )
    except Exception as e:
        logger.debug(f"Failed to parse tournament row: {e}")
        return None


async def fetch_federation_tournaments(
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    code: str,
    name: str,
    year: int,
    month: int,
    max_retries: int = 3,
    retry_delay: float = 1.0,
) -> Tuple[str, str, List[Tournament], Optional[str], Optional[str]]:
    """
    Fetch tournaments for one federation.

    Args:
        session: aiohttp client session.
        semaphore: Semaphore to limit concurrency.
        code: Federation code.
        name: Federation name.
        year: Year to scrape.
        month: Month to scrape.
        max_retries: Maximum number of retry attempts.
        retry_delay: Delay in seconds between retries.

    Returns:
        Tuple of (code, name, tournaments, error_message, raw_text).
        error_message is None on success. raw_text is response text on success, None on error.
    """
    period = f"{year}-{month:02d}-01"
    url = f"{TOURNAMENTS_URL}?country={code}&period={period}"

    # Simple headers that work with curl - no need for Referer or Origin
    headers = {
        "User-Agent": USER_AGENT,
        "X-Requested-With": "XMLHttpRequest",
        "Accept": "application/json, text/javascript, */*; q=0.01",
    }

    for attempt in range(max_retries):
        if _shutdown_requested:
            return (code, name, [], "Shutdown requested", None)

        async with semaphore:
            try:
                async with session.get(
                    url, headers=headers, timeout=aiohttp.ClientTimeout(total=15)
                ) as resp:
                    if resp.status != 200:
                        error_msg = f"HTTP {resp.status}"
                        if attempt < max_retries - 1:
                            await asyncio.sleep(retry_delay * (2**attempt))
                            continue
                        return (code, name, [], error_msg, None)

                    # Read response as text first, then parse as JSON
                    # This gives us more control and matches curl's behavior
                    text = await resp.text()

                    # Check if it looks like HTML (starts with <)
                    if text.strip().startswith("<"):
                        error_msg = f"Server returned HTML instead of JSON (got {len(text)} chars)"
                        if attempt < max_retries - 1:
                            await asyncio.sleep(retry_delay * (2**attempt))
                            continue
                        return (code, name, [], error_msg, None)

                    # Try to parse as JSON
                    try:
                        data = json.loads(text)
                    except json.JSONDecodeError as e:
                        error_msg = f"Failed to parse JSON response: {e}"
                        if attempt < max_retries - 1:
                            await asyncio.sleep(retry_delay * (2**attempt))
                            continue
                        return (code, name, [], error_msg, None)

                    if "data" not in data:
                        # No tournaments - not an error, might be legitimate
                        return (code, name, [], None, text)

                    tournaments = []
                    for row in data["data"]:
                        tournament = parse_tournament_row(row, code)
                        if tournament:
                            tournaments.append(tournament)

                    return (code, name, tournaments, None, text)

            except asyncio.TimeoutError:
                error_msg = "Timeout"
                if attempt < max_retries - 1:
                    await asyncio.sleep(retry_delay * (2**attempt))
                    continue
                return (code, name, [], error_msg, None)
            except json.JSONDecodeError as e:
                error_msg = f"JSON decode error: {e}"
                if attempt < max_retries - 1:
                    await asyncio.sleep(retry_delay * (2**attempt))
                    continue
                return (code, name, [], error_msg, None)
            except Exception as e:
                error_msg = str(e)
                if attempt < max_retries - 1:
                    await asyncio.sleep(retry_delay * (2**attempt))
                    continue
                return (code, name, [], error_msg, None)

    return (code, name, [], "Max retries exceeded", None)


async def fetch_available_periods(
    session: aiohttp.ClientSession,
    code: str,
) -> List[dict]:
    """
    Fetch available periods for a federation.

    Args:
        session: aiohttp client session.
        code: Federation code.

    Returns:
        List of period dictionaries with 'num1', 'frl_publish', 'txt2' keys.
    """
    url = f"{PERIODS_URL}?country={code}&periods_tab=1"
    headers = {
        "X-Requested-With": "XMLHttpRequest",
        "User-Agent": USER_AGENT,
    }

    try:
        async with session.get(
            url, headers=headers, timeout=aiohttp.ClientTimeout(total=10)
        ) as resp:
            if resp.status != 200:
                return []
            return await resp.json()
    except Exception:
        return []


def graceful_shutdown(signum: int, frame) -> None:
    """
    Handle graceful shutdown on SIGINT (Ctrl+C) or SIGTERM.

    Args:
        signum: Signal number.
        frame: Current stack frame.
    """
    global _shutdown_requested, _shutdown_state

    _shutdown_requested = True

    signal_name = signal.Signals(signum).name
    logger.warning(f"\nReceived {signal_name}, initiating graceful shutdown...")

    # Get state from module-level dict
    all_tournaments = _shutdown_state.get("all_tournaments", [])
    output_path = _shutdown_state.get("output_path")
    log_path = _shutdown_state.get("log_path")
    log_entries = _shutdown_state.get("log_entries", [])
    processed_count = _shutdown_state.get("processed_count", 0)
    total_federations = _shutdown_state.get("total_federations", 0)
    processing_start_time = _shutdown_state.get("processing_start_time", time.time())
    output_format = _shutdown_state.get("output_format", "ids")

    # Remove duplicates
    seen_ids = set()
    unique_tournaments = []
    for t in all_tournaments:
        if t.tournament_id not in seen_ids:
            seen_ids.add(t.tournament_id)
            unique_tournaments.append(t)

    # Sort by ID as string (IDs are kept as strings; numeric IDs sort correctly)
    unique_tournaments.sort(key=lambda t: t.tournament_id)

    # Save partial results (local only; S3/Lambda = all-or-nothing, no partial writes)
    if output_path and unique_tournaments and not is_s3_path(str(output_path)):
        try:
            output_data = [
                {
                    "tournament_id": t.tournament_id,
                    "name": t.name,
                    "location": t.location,
                    "system": t.system,
                    "start_date": t.start_date,
                    "end_date": t.end_date,
                    "federation": t.federation,
                }
                for t in unique_tournaments
            ]
            ids_content = "\n".join(t.tournament_id for t in unique_tournaments) + "\n"
            json_content = json.dumps(output_data, indent=2, ensure_ascii=False)

            ids_path = Path(output_path)
            ids_path.parent.mkdir(parents=True, exist_ok=True)
            ids_path.write_text(ids_content, encoding="utf-8")
            json_uri_shutdown = _shutdown_state.get("json_uri")
            if json_uri_shutdown:
                json_path = Path(json_uri_shutdown)
            else:
                json_path = (
                    ids_path.parent.parent / "tournament_ids_json" / ids_path.name
                )
                if json_path.suffix != ".json":
                    json_path = json_path.with_suffix(".json")
            json_path.parent.mkdir(parents=True, exist_ok=True)
            json_path.write_text(json_content, encoding="utf-8")

            logger.info(
                f"Saved {len(unique_tournaments)} unique tournament IDs to {ids_path} and {json_path}"
            )
        except Exception as e:
            logger.error(f"Error saving partial results: {e}")

    # Save log file
    if log_entries and log_path:
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            with open(log_path, "w", encoding="utf-8") as f:
                for entry in log_entries:
                    f.write(f"{entry}\n")
            logger.info(f"Saved {len(log_entries)} log entries to {log_path}")
        except Exception as e:
            logger.warning(f"Error saving log file: {e}")

    # Print summary
    elapsed_time = time.time() - processing_start_time
    print("\n" + "=" * 80)
    print("Graceful Shutdown Summary:")
    print(f"  Federations processed: {processed_count}/{total_federations}")
    print(f"  Tournament IDs collected: {len(all_tournaments)}")
    print(f"  Unique tournament IDs: {len(unique_tournaments)}")
    print(f"  Time elapsed: {format_time(elapsed_time)}")
    if output_path:
        json_uri_shutdown = _shutdown_state.get("json_uri")
        if is_s3_path(str(output_path)):
            json_uri_disp = json_uri_shutdown or _json_uri_from_ids_uri(
                str(output_path)
            )
            print(f"  IDs file: {output_path}")
            print(f"  JSON file: {json_uri_disp}")
        else:
            ids_path = Path(output_path)
            if json_uri_shutdown:
                json_path = Path(json_uri_shutdown)
            else:
                json_path = (
                    ids_path.parent.parent / "tournament_ids_json" / ids_path.name
                )
                if json_path.suffix != ".json":
                    json_path = json_path.with_suffix(".json")
            print(f"  IDs file: {ids_path}")
            print(f"  JSON file: {json_path}")
    if log_entries and log_path:
        print(f"  Log saved to: {log_path}")
    print("=" * 80)

    sys.exit(0)


def _raw_tournaments_uri_from_ids_uri(ids_uri: str) -> Optional[str]:
    """Derive raw/tournaments.json.gz URI from ids_uri. Returns None if not derivable."""
    suffix = "/data/tournament_ids.txt"
    if ids_uri.endswith(suffix):
        base = ids_uri[: -len(suffix)]
        return f"{base}/raw/tournaments.json.gz"
    return None


def _json_uri_from_ids_uri(ids_uri: str) -> str:
    """Derive JSON sample URI from IDs URI."""
    if ids_uri.endswith(".json"):
        return ids_uri
    # New structure: .../data/tournament_ids.txt -> .../sample/tournament_ids_sample.json
    if "/data/tournament_ids.txt" in ids_uri:
        return ids_uri.replace(
            "/data/tournament_ids.txt", "/sample/tournament_ids_sample.json"
        )
    # Legacy: .../tournament_ids/2025_03 -> .../tournament_ids_json/2025_03.json
    json_uri = ids_uri.replace("/tournament_ids/", "/tournament_ids_json/")
    if not json_uri.endswith(".json"):
        json_uri = json_uri + ".json"
    return json_uri


async def scrape_month(
    year: int,
    month: int,
    federations_path: Path,
    output_path: Union[Path, str],
    output_format: str = "ids",
    max_concurrency: int = 1,
    json_uri: Optional[str] = None,
    max_retries: int = 3,
    retry_delay: float = 1.0,
    limit: int = 0,
    save_raw: bool = True,
    lambda_context: Optional[Any] = None,
    federation_filter: Optional[frozenset] = None,
) -> List[Tournament]:
    """
    Scrape all federations for a given month.

    Args:
        year: Year to scrape.
        month: Month to scrape (1-12).
        federations_path: Path to federations CSV file.
        output_path: Path to output file.
        output_format: Output format - "ids" for just IDs, "json" for full data.
        max_concurrency: Maximum number of concurrent requests.
        max_retries: Maximum number of retries per federation.
        retry_delay: Base delay in seconds between retries.
        save_raw: If True and output uses data/tournament_ids.txt structure, save raw
            JSON from all federations concatenated to raw/tournaments.json.gz (gzip-9).
        lambda_context: Optional AWS Lambda context (for CloudWatch: remaining time, ETA).

    Returns:
        List of unique Tournament objects.
    """
    global _shutdown_state

    # Read federations
    try:
        federations = read_federations(federations_path)
        logger.info("Read %d federations from %s", len(federations), federations_path)
    except Exception as e:
        logger.error(f"Error reading federations: {e}")
        return [], 0, 0

    if federation_filter is not None:
        n_before = len(federations)
        federations = [(c, n) for c, n in federations if c in federation_filter]
        logger.info(
            "Country-month filter: %d -> %d federations for %d-%02d",
            n_before,
            len(federations),
            year,
            month,
        )

    logger.info(
        f"Processing {len(federations)} federations for {year}-{month:02d} "
        f"with max concurrency {max_concurrency}"
    )
    start_time = time.time()
    rem0 = _lambda_remaining_ms(lambda_context)
    if rem0 is not None:
        logger.info(
            "Tournaments timing: lambda_remaining_ms=%s (~%.1f min left at start), "
            "lambda_max_ms=%s, federations=%d, concurrency=%d",
            rem0,
            rem0 / 60_000,
            _LAMBDA_MAX_MS,
            len(federations),
            max_concurrency,
        )

    # Set up signal handlers for graceful shutdown
    _shutdown_state = {
        "all_tournaments": [],
        "output_path": output_path,
        "json_uri": json_uri,
        "log_path": None,  # Will be set if log_entries exist
        "log_entries": [],
        "processed_count": 0,
        "total_federations": len(federations),
        "processing_start_time": start_time,
        "output_format": output_format,
    }

    signal.signal(signal.SIGINT, graceful_shutdown)
    signal.signal(signal.SIGTERM, graceful_shutdown)

    semaphore = asyncio.Semaphore(max_concurrency)

    raw_tournaments_uri: Optional[str] = (
        _raw_tournaments_uri_from_ids_uri(str(output_path)) if save_raw else None
    )

    # Collect results
    all_tournaments: List[Tournament] = []
    raw_items: List[Tuple[str, bytes]] = []
    errors = []
    federation_counts = {}
    processed_count = 0

    # Simple session - no cookie jar needed, curl works without it
    async with aiohttp.ClientSession() as session:
        coros = [
            fetch_federation_tournaments(
                session, semaphore, code, name, year, month, max_retries, retry_delay
            )
            for code, name in federations
        ]
        task_objs = [asyncio.create_task(c) for c in coros]

        # Process results as they complete; fail fast on first federation error
        for fut in asyncio.as_completed(task_objs):
            if _shutdown_requested:
                logger.warning("Shutdown requested, cancelling remaining tasks...")
                for t in task_objs:
                    if not t.done():
                        t.cancel()
                await asyncio.gather(*task_objs, return_exceptions=True)
                break

            code, name, tournaments, error, raw_text = await fut
            processed_count += 1

            if raw_tournaments_uri and not error and raw_text:
                raw_items.append((code, raw_text.encode("utf-8")))

            # Update shutdown state
            _shutdown_state["all_tournaments"] = all_tournaments
            _shutdown_state["processed_count"] = processed_count
            _shutdown_state["log_entries"] = errors

            if error:
                errors.append(f"{code} ({name}): {error}")
                logger.error(
                    "Fail fast: %s (%s): %s - cancelling remaining federation requests",
                    code,
                    name,
                    error,
                )
                for t in task_objs:
                    if not t.done():
                        t.cancel()
                await asyncio.gather(*task_objs, return_exceptions=True)
                break
            else:
                federation_counts[code] = len(tournaments)
                if tournaments:
                    logger.info(f"{code} ({name}): {len(tournaments)} tournaments")
                all_tournaments.extend(tournaments)

            # Progress update (print+flush for CloudWatch when Lambda times out)
            if processed_count % 10 == 0 or processed_count == len(federations):
                elapsed = time.time() - start_time
                progress_pct = (processed_count / len(federations)) * 100
                if processed_count > 0:
                    avg_time = elapsed / processed_count
                    remaining = avg_time * (len(federations) - processed_count)
                    rem_ms = _lambda_remaining_ms(lambda_context)
                    proj_total_s = (elapsed / processed_count) * len(federations)
                    logger.info(
                        "[%d/%d (%.1f%%)] Elapsed: %s, Est. remaining: %s, "
                        "avg_s_per_federation=%.2f, projected_total_s=%.0f%s%s",
                        processed_count,
                        len(federations),
                        progress_pct,
                        format_time(elapsed),
                        format_time(remaining),
                        avg_time,
                        proj_total_s,
                        f", lambda_remaining_ms={rem_ms}" if rem_ms is not None else "",
                        (
                            f", risk_timeout_vs_lambda_900s={'yes' if proj_total_s > 780 else 'no'}"
                        ),
                    )
                    if proj_total_s > 780:
                        logger.warning(
                            "Tournaments: projected_total_s=%.0f may exceed Lambda 900s; "
                            "raise execution input tournaments_max_concurrency (trade-off: FIDE load)",
                            proj_total_s,
                        )
                    if rem_ms is not None and rem_ms < 120_000:
                        logger.warning(
                            "Tournaments: lambda_remaining_ms=%d (~%d min) — may hit Sandbox.Timedout soon",
                            rem_ms,
                            max(1, rem_ms // 60_000),
                        )

    # Never write a partial list: a month must not start from missing IDs.
    if errors or _shutdown_requested:
        logger.error(
            "Not writing tournament IDs for %d-%02d: %d federation error(s)%s",
            year,
            month,
            len(errors),
            ", shutdown requested" if _shutdown_requested else "",
        )
        return [], max(1, len(errors)), len(federations)

    # Write concatenated raw JSON from all federations (single file to reduce PUT costs)
    if raw_tournaments_uri and raw_items:
        compressed = build_concatenated_gzip(raw_items)
        write_output(compressed, raw_tournaments_uri)

    # Deduplicate by tournament_id
    seen_ids = set()
    unique_tournaments = []
    for t in all_tournaments:
        if t.tournament_id not in seen_ids:
            seen_ids.add(t.tournament_id)
            unique_tournaments.append(t)

    # Sort by ID as string (IDs are kept as strings)
    unique_tournaments.sort(key=lambda t: t.tournament_id)

    # Apply limit if set (for testing)
    if limit > 0:
        unique_tournaments = unique_tournaments[:limit]
        logger.info(f"Limited to first {limit} unique tournaments")

    # Prepare JSON sample (first 50 for sanity check that IDs/metadata look correct)
    SAMPLE_SIZE = 50
    sample_tournaments = unique_tournaments[:SAMPLE_SIZE]
    output_data = [
        {
            "tournament_id": t.tournament_id,
            "name": t.name,
            "location": t.location,
            "system": t.system,
            "start_date": t.start_date,
            "end_date": t.end_date,
            "federation": t.federation,
        }
        for t in sample_tournaments
    ]

    # Write full IDs to data, sample JSON to sample/
    ids_content = "\n".join(t.tournament_id for t in unique_tournaments) + "\n"
    json_content = json.dumps(output_data, indent=2, ensure_ascii=False)

    ids_uri = str(output_path)
    if json_uri is None and is_s3_path(ids_uri):
        json_uri_val = _json_uri_from_ids_uri(ids_uri)
    elif json_uri is None:
        ids_path_tmp = Path(output_path)
        json_uri_val = str(
            ids_path_tmp.parent.parent / "sample" / "tournament_ids_sample.json"
        )
    else:
        json_uri_val = json_uri

    if is_s3_path(ids_uri):
        write_output(ids_content, ids_uri)
        write_output(json_content, json_uri_val)
        ids_path = ids_uri
        json_path = json_uri_val
    else:
        ids_path = Path(output_path)
        json_path = Path(json_uri_val)
        ids_path.parent.mkdir(parents=True, exist_ok=True)
        ids_path.write_text(ids_content, encoding="utf-8")
        json_path.parent.mkdir(parents=True, exist_ok=True)
        json_path.write_text(json_content, encoding="utf-8")

    elapsed = time.time() - start_time

    # Pairing system breakdown
    system_counts = {}
    for t in unique_tournaments:
        system_counts[t.system] = system_counts.get(t.system, 0) + 1

    # Summary
    print("\n" + "=" * 80)
    print("Summary:")
    print(
        f"  Federations processed: {len(federations) - len(errors)}/{len(federations)}"
    )
    print(f"  Errors: {len(errors)}")
    print(f"  Total tournaments: {len(all_tournaments)}")
    print(f"  Unique tournaments: {len(unique_tournaments)}")
    print(f"  Time taken: {format_time(elapsed)}")
    print(f"  IDs file: {ids_path}")
    print(f"  JSON file: {json_path}")
    if system_counts:
        print(f"  By system: {system_counts}")
    print("=" * 80)

    rem_end = _lambda_remaining_ms(lambda_context)
    logger.info(
        "Tournaments scrape finished: elapsed_s=%.1f unique_tournaments=%d federation_errors=%d%s",
        elapsed,
        len(unique_tournaments),
        len(errors),
        f" lambda_remaining_ms={rem_end}" if rem_end is not None else "",
    )

    return unique_tournaments, len(errors), len(federations)


def _scrape_exit_code(n_errors: int, n_total: int) -> int:
    """
    Return exit code for scrape outcome.

    - 0: All federations succeeded.
    - 1: Any federation failed, or no federations were queried (filter produced empty
         set or federations list is empty — indicates a configuration problem, not a
         legitimate empty month).
    """
    if n_total == 0:
        return 1
    if n_errors > 0:
        return 1
    return 0


def run(
    year: int,
    month: int,
    bucket: str = "fide-glicko",
    output_prefix: str = "data",
    federations_s3_uri: Optional[str] = None,
    override: bool = False,
    quiet: bool = False,
    max_concurrency: int = 1,
    ids_uri: Optional[str] = None,
    json_uri: Optional[str] = None,
    lambda_context: Optional[Any] = None,
    federation_filter: Optional[frozenset] = None,
) -> int:
    """
    Scrape tournament IDs for a month and write to S3 or local.

    Args:
        year: Year to scrape.
        month: Month to scrape (1-12).
        bucket: S3 bucket name (used when ids_uri/json_uri not provided).
        output_prefix: S3 prefix (used when ids_uri/json_uri not provided).
        federations_s3_uri: S3 URI for federations.csv.
        override: If True, overwrite existing output.
        quiet: If True, reduce log output.
        max_concurrency: Max concurrent requests.
        ids_uri: Output path for IDs file (overrides bucket/output_prefix when set).
        json_uri: Output path for JSON sample (overrides derivation when set).
        lambda_context: AWS Lambda context for CloudWatch timing logs (optional).

    Returns:
        0 on success, 1 on failure.
    """
    if month < 1 or month > 12:
        logger.error("Month must be between 1 and 12")
        return 1

    if quiet:
        logging.getLogger().setLevel(logging.WARNING)

    if ids_uri is None:
        ids_uri = build_s3_uri(
            bucket, f"{output_prefix}/tournament_ids", f"{year}_{month:02d}"
        )
    if json_uri is None and is_s3_path(ids_uri):
        json_uri = _json_uri_from_ids_uri(ids_uri)
    elif json_uri is None:
        # Local: sample/tournament_ids_sample.json (sanity check sample)
        ids_path = Path(ids_uri)
        json_uri = str(ids_path.parent.parent / "sample" / "tournament_ids_sample.json")

    if output_exists(ids_uri) and not override:
        logger.info("Output %s already exists. Use override=True to replace.", ids_uri)
        return 0

    if federations_s3_uri is None:
        federations_s3_uri = build_s3_uri(bucket, "data", "federations.csv")

    federations_path = Path(tempfile.gettempdir()) / "federations.csv"
    try:
        download_to_file(federations_s3_uri, federations_path)
        logger.info("Loaded federations from %s", federations_s3_uri)
    except Exception as e:
        logger.error("Failed to load federations from S3: %s", e)
        return 1

    try:
        tournaments, n_errors, n_total = asyncio.run(
            scrape_month(
                year,
                month,
                federations_path,
                ids_uri,
                output_format="ids",
                max_concurrency=max_concurrency,
                json_uri=json_uri,
                lambda_context=lambda_context,
                federation_filter=federation_filter,
            )
        )
        if n_total > 0 and len(tournaments) == 0 and n_errors == 0:
            logger.error(
                "Scraped %d federations with 0 errors but found 0 tournaments — "
                "FIDE may be blocking or returning empty; failing to avoid writing empty output",
                n_total,
            )
            return 1
        return _scrape_exit_code(n_errors, n_total)
    except Exception as e:
        logger.error("Fatal error: %s", e)
        return 1


def main() -> int:
    """
    Main function to orchestrate the tournament ID scraping process.

    Returns:
        Exit code (0 for success, 1 for error).
    """
    parser = argparse.ArgumentParser(
        description="Fast FIDE tournament scraper using direct AJAX calls"
    )
    parser.add_argument(
        "--year", type=int, required=True, help="Year to scrape (e.g., 2025)"
    )
    parser.add_argument(
        "--month", type=int, required=True, help="Month to scrape (1-12)"
    )
    parser.add_argument(
        "--local-root",
        type=str,
        default="data",
        help="Local bucket root for run structure",
    )
    parser.add_argument(
        "--run-type",
        type=str,
        choices=("prod", "custom", "test"),
        default=None,
        help="Run type; with --run-name builds paths under local-root",
    )
    parser.add_argument(
        "--run-name",
        type=str,
        default=None,
        help="Run name (e.g. 2024-01). Derived from year/month when --run-type set.",
    )
    parser.add_argument(
        "--federations",
        "-f",
        type=str,
        default=None,
        help="Path to federations CSV. Default: {local-root}/{run-type}/{run-name}/data/federations.csv",
    )
    parser.add_argument(
        "--output",
        "-o",
        type=str,
        default=None,
        help="(Legacy) Explicit output path. Overrides run structure.",
    )
    parser.add_argument(
        "--format",
        choices=["ids", "json"],
        default="ids",
        help="Output format: 'ids' for just IDs, 'json' for full tournament data",
    )
    parser.add_argument(
        "--concurrency",
        "-c",
        type=int,
        default=1,
        help="Maximum number of concurrent requests (default: 1; use higher for local only if FIDE allows)",
    )
    parser.add_argument(
        "--max-retries",
        "-r",
        type=int,
        default=3,
        help="Maximum number of retries per federation (default: 3)",
    )
    parser.add_argument(
        "--retry-delay",
        type=float,
        default=1.0,
        help="Base delay in seconds between retries (default: 1.0)",
    )
    parser.add_argument(
        "--quiet", "-q", action="store_true", help="Disable verbose output"
    )
    parser.add_argument(
        "--override",
        action="store_true",
        help="Overwrite existing output if it exists",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Process only first N unique tournaments (for testing; 0 = no limit)",
    )
    parser.add_argument(
        "--no-save-raw",
        action="store_true",
        help="Skip saving raw JSON responses to raw/tournaments/",
    )

    args = parser.parse_args()

    # Validate month
    if args.month < 1 or args.month > 12:
        logger.error("Month must be between 1 and 12")
        return 1

    # Set logging level
    if args.quiet:
        logging.getLogger().setLevel(logging.WARNING)

    repo_root = Path(__file__).parent.parent.parent

    # Path resolution
    if args.run_type:
        run_name = args.run_name or f"{args.year}-{args.month:02d}"
        if args.run_type in ("prod", "custom") and not run_name:
            logger.error("--run-name required when --run-type is prod or custom")
            return 1
        latest = resolve_latest_federations_local(repo_root / args.local_root)
        federations_path = latest or repo_root / build_local_path_for_run(
            args.local_root, args.run_type, run_name, "data", "federations.csv"
        )
        output_path = repo_root / build_local_path_for_run(
            args.local_root, args.run_type, run_name, "data", "tournament_ids.txt"
        )
    elif args.output:
        output_path = Path(args.output)
        if not output_path.is_absolute():
            output_path = repo_root / output_path
        if not str(output_path).endswith(".txt"):
            output_path = Path(str(output_path) + ".txt")
        federations_path = repo_root / (args.federations or "data/federations.csv")
    else:
        output_path = (
            repo_root / "data" / "tournament_ids" / f"{args.year}_{args.month:02d}"
        )
        federations_path = repo_root / (args.federations or "data/federations.csv")

    if not args.override and output_path.exists():
        logger.info("Output %s already exists. Use --override to replace.", output_path)
        return 0

    if not federations_path.exists():
        logger.error(
            "Federations file not found: %s. Run get_federations first.",
            federations_path,
        )
        return 1

    # Run the scraper
    try:
        _, n_errors, n_total = asyncio.run(
            scrape_month(
                args.year,
                args.month,
                federations_path,
                output_path,
                output_format=args.format,
                max_concurrency=args.concurrency,
                json_uri=None,
                max_retries=args.max_retries,
                retry_delay=args.retry_delay,
                limit=args.limit,
                save_raw=not args.no_save_raw,
            )
        )
        return _scrape_exit_code(n_errors, n_total)
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
        return 130  # Standard exit code for SIGINT
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
