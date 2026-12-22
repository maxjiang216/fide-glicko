"""Tests for the request-capped batch mode of scripts/run_month_local.py."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "scripts"))

from fide_http import FideBlocked  # noqa: E402
from run_month_local import Batch, BatchOver  # noqa: E402


def _reply(requests, progress, stopped="complete", failed=0, remaining=0):
    return {
        "fetch_stats": {"requests": requests},
        "progress": progress,
        "stopped": stopped,
        "failed": failed,
        "remaining": remaining,
    }


def test_budget_is_shared_across_calls():
    batch, events = Batch(50), []

    def fn(event, ctx):
        events.append(event)
        return _reply(30, 30) if len(events) == 1 else _reply(20, 20, "request_budget")

    batch.call("a", "details", fn, {"chunk_index": 0})
    with pytest.raises(BatchOver):
        batch.call("b", "reports", fn, {"chunk_index": 0})
    assert [e["max_requests"] for e in events] == [50, 20]
    assert all(e["retry_block"] is False for e in events)
    assert batch.saved == {"details": 30, "reports": 20}
    with pytest.raises(BatchOver):
        batch.call("c", "reports", fn, {})
    assert len(events) == 2


def test_block_ends_batch_and_counts_saved_work():
    batch = Batch(50)

    def fn(event, ctx):
        e = FideBlocked("HTTP 429")
        e.chunk_result = {"progress": 7}
        raise e

    with pytest.raises(BatchOver, match="blocked"):
        batch.call("a", "reports", fn, {})
    assert batch.saved["reports"] == 7


def test_failures_do_not_end_batch():
    batch = Batch(50)
    batch.call("a", "reports", lambda e, c: _reply(4, 0, failed=1, remaining=1), {})
    assert batch.left == 46 and batch.failed == 1
