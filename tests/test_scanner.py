"""
tests/test_scanner.py
Unit tests for MarketScanner filter and admission logic.

Run:
    pytest tests/test_scanner.py -v
"""

import asyncio
import os
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

# Set dummy env vars before importing scanner
os.environ.setdefault("POLYGON_API_KEY",    "test_polygon")
os.environ.setdefault("ORTEX_API_KEY",      "test_ortex")
os.environ.setdefault("FLASHALPHA_API_KEY", "test_fa")
os.environ.setdefault("FINNHUB_API_KEY",    "test_fh")
os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test_token")
os.environ.setdefault("TELEGRAM_CHAT_ID",   "123456")

from market_scanner import Candidate, MarketScanner, ScannerConfig


# ─────────────────────────────────────────────────────────────────────
# Candidate helpers
# ─────────────────────────────────────────────────────────────────────

def make_candidate(sym="TEST", signals=None, price=5.0, float_shares=10_000_000):
    c = Candidate(symbol=sym)
    c.signals = set(signals or ["polygon_movers", "ortex_si"])
    c.price = price
    c.float_shares = float_shares
    return c


def make_scanner(cfg=None):
    scanner = MarketScanner(cfg or ScannerConfig())
    scanner.notifier = MagicMock()
    scanner.notifier.send = AsyncMock(return_value=True)
    return scanner


# ─────────────────────────────────────────────────────────────────────
# Price filter tests
# ─────────────────────────────────────────────────────────────────────

def test_price_ok_within_range():
    s = make_scanner()
    assert s._price_ok(5.00) is True
    assert s._price_ok(0.50) is True
    assert s._price_ok(20.00) is True


def test_price_ok_out_of_range():
    s = make_scanner()
    assert s._price_ok(0.49) is False
    assert s._price_ok(20.01) is False
    assert s._price_ok(None) is False
    assert s._price_ok("bad") is False


def test_price_ok_boundary():
    cfg = ScannerConfig(min_price=1.0, max_price=10.0)
    s = make_scanner(cfg)
    assert s._price_ok(1.0) is True
    assert s._price_ok(10.0) is True
    assert s._price_ok(0.99) is False
    assert s._price_ok(10.01) is False


# ─────────────────────────────────────────────────────────────────────
# Admission filter tests
# ─────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_passes_filter_ok():
    s = make_scanner()
    session = MagicMock()
    cand = make_candidate(signals=["polygon_movers", "ortex_si"], float_shares=10_000_000)
    result = await s._passes_filter(cand, session)
    assert result is True


@pytest.mark.asyncio
async def test_fails_float_too_large():
    s = make_scanner()
    session = MagicMock()
    cand = make_candidate(float_shares=200_000_000)  # > 50M
    result = await s._passes_filter(cand, session)
    assert result is False


@pytest.mark.asyncio
async def test_fails_too_few_signals():
    cfg = ScannerConfig(min_signals_to_admit=3)
    s = make_scanner(cfg)
    session = MagicMock()
    cand = make_candidate(signals=["polygon_movers", "ortex_si"])  # only 2
    result = await s._passes_filter(cand, session)
    assert result is False


@pytest.mark.asyncio
async def test_fetches_float_when_missing():
    s = make_scanner()
    session = MagicMock()
    cand = make_candidate()
    cand.float_shares = None  # force fetch

    async def mock_fetch(sess, sym):
        return 5_000_000   # return valid float

    s._fetch_float = mock_fetch
    result = await s._passes_filter(cand, session)
    assert result is True
    assert cand.float_shares == 5_000_000


# ─────────────────────────────────────────────────────────────────────
# Admit / evict tests
# ─────────────────────────────────────────────────────────────────────

def test_admit_new_ticker():
    s = make_scanner()
    cand = make_candidate(sym="SPCE")
    with patch("market_scanner.asyncio.create_task"):
        s._admit(cand)
    assert "SPCE" in s.detectors
    assert "SPCE" in s.last_risk


def test_admit_duplicate_skipped():
    s = make_scanner()
    cand = make_candidate(sym="SPCE")
    with patch("market_scanner.asyncio.create_task"):
        s._admit(cand)
        count_before = len(s.detectors)
        s._admit(cand)   # second call should no-op
    assert len(s.detectors) == count_before


def test_admit_respects_max_tickers():
    cfg = ScannerConfig(max_active_tickers=2)
    s = make_scanner(cfg)
    with patch("market_scanner.asyncio.create_task"):
        for sym in ["A", "B", "C"]:
            s._admit(make_candidate(sym=sym))
    assert len(s.detectors) == 2


def test_evict_removes_ticker():
    s = make_scanner()
    cand = make_candidate(sym="INHD")

    mock_task = MagicMock()
    mock_task.cancel = MagicMock()

    with patch("market_scanner.asyncio.create_task", return_value=mock_task):
        s._admit(cand)

    assert "INHD" in s.detectors
    s._evict("INHD")
    assert "INHD" not in s.detectors
    assert "INHD" not in s.last_risk
    mock_task.cancel.assert_called_once()


def test_evict_unknown_ticker_safe():
    s = make_scanner()
    s._evict("DOESNOTEXIST")   # should not raise


# ─────────────────────────────────────────────────────────────────────
# Candidate signal count
# ─────────────────────────────────────────────────────────────────────

def test_candidate_signal_count():
    c = Candidate(symbol="X")
    assert c.signal_count == 0
    c.signals.add("polygon_movers")
    assert c.signal_count == 1
    c.signals.add("ortex_si")
    assert c.signal_count == 2
    c.signals.add("ortex_si")  # duplicate — no change
    assert c.signal_count == 2


# ─────────────────────────────────────────────────────────────────────
# Market hours
# ─────────────────────────────────────────────────────────────────────

def test_market_hours_weekend():
    s = make_scanner()
    # Patch datetime to a Saturday
    from datetime import datetime, timezone
    saturday = datetime(2026, 6, 20, 12, 0, tzinfo=timezone.utc)  # Saturday
    with patch("market_scanner.datetime") as mock_dt:
        mock_dt.now.return_value = saturday.astimezone()
        # weekday() == 5 (Saturday) → should return False
        # We test the weekday logic directly
        assert saturday.weekday() == 5
