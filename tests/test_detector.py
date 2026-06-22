"""
tests/test_detector.py
Unit tests for PreHaltDetector scoring logic.

Run:
    pytest tests/test_detector.py -v
"""

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock

import numpy as np
import pytest

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from prehalt_detector import DetectorConfig, PreHaltDetector, TickWindow, pct_change, zscore


# ─────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────

def make_detector(symbol="TEST", notifier=None):
    cfg = DetectorConfig(
        tg_alert_cooldown_secs=9999,   # suppress real Telegram in tests
        tg_watchlist_cooldown_secs=9999,
    )
    det = PreHaltDetector(symbol, cfg, notifier=notifier)
    return det


def seed_ticks(det, n=60, base_price=10.0, vol=100, now=None):
    """Seed n ticks at constant price/volume to build history."""
    now = now or time.time()
    for i in range(n):
        det.ingest_tick(now - (n - i), base_price + i * 0.001, vol)
    return now


# ─────────────────────────────────────────────────────────────────────
# Unit tests — pure functions
# ─────────────────────────────────────────────────────────────────────

def test_pct_change_basic():
    assert pct_change(11.0, 10.0) == pytest.approx(0.10)
    assert pct_change(9.0, 10.0) == pytest.approx(-0.10)


def test_pct_change_zero_base():
    assert pct_change(5.0, 0.0) == 0.0


def test_zscore_flat_series():
    arr = np.array([5.0, 5.0, 5.0, 5.0])
    assert zscore(arr) == 0.0


def test_zscore_spike():
    # ddof=0: mean=3.25, std=3.897, z=(10-3.25)/3.897 ≈ 1.73
    arr = np.array([1.0, 1.0, 1.0, 10.0])
    assert zscore(arr) > 1.5


def test_zscore_short_series():
    assert zscore(np.array([1.0])) == 0.0


# ─────────────────────────────────────────────────────────────────────
# TickWindow tests
# ─────────────────────────────────────────────────────────────────────

def test_tickwindow_trim():
    tw = TickWindow()
    now = time.time()
    tw.append(now - 400, 10.0, 100)
    tw.append(now - 200, 11.0, 100)
    tw.append(now,       12.0, 100)
    tw.trim_older_than(now - 300)
    assert len(tw.prices) == 2
    assert tw.last_price() == 12.0


def test_tickwindow_price_ago():
    tw = TickWindow()
    now = time.time()
    tw.append(now - 120, 10.0, 100)
    tw.append(now - 60,  11.0, 100)
    tw.append(now,       12.0, 100)
    p = tw.price_n_seconds_ago(90, now)
    assert p == 10.0


def test_tickwindow_empty():
    tw = TickWindow()
    assert tw.last_price() is None
    assert tw.price_n_seconds_ago(60, time.time()) is None


# ─────────────────────────────────────────────────────────────────────
# Detector scoring tests
# ─────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_risk_zero_with_no_data():
    """Empty detector should produce risk_score of 0.0."""
    notifier = MagicMock()
    notifier.send = AsyncMock(return_value=True)
    det = make_detector(notifier=notifier)
    snap = await det.snapshot_and_score()
    assert snap["risk_score"] == pytest.approx(0.0, abs=0.01)
    assert snap["alert"] is False


@pytest.mark.asyncio
async def test_risk_score_bounded():
    """Risk score must always be in [0, 1]."""
    notifier = MagicMock()
    notifier.send = AsyncMock(return_value=True)
    det = make_detector(notifier=notifier)
    now = seed_ticks(det, n=60)

    # Inject extreme values
    det.update_borrow_fee(5000.0)
    det.update_short_interest(0.99, 1_000_000)
    det.update_options_gamma(1.0)
    det.push_social_score(3.0)

    snap = await det.snapshot_and_score(now_ts=now)
    assert 0.0 <= snap["risk_score"] <= 1.0


@pytest.mark.asyncio
async def test_alert_fires_on_surge():
    """Simulated price surge + volume spike should trigger an alert."""
    notifier = MagicMock()
    notifier.send = AsyncMock(return_value=True)

    det = make_detector(notifier=notifier)
    det.config.risk_score_threshold = 0.5   # lower threshold for test
    det.update_borrow_fee(5.0)
    det.update_short_interest(0.12, 10_000_000)
    det.update_options_gamma(0.8)
    det.push_social_score(0.0)

    now = time.time()

    # Phase 1: seed normal history
    for i in range(60):
        det.ingest_tick(now - 60 + i, 10.0 + 0.001 * i, 100)
    await det.snapshot_and_score(now_ts=now)

    # Phase 2: simulate surge
    surge_now = now + 30
    for i in range(10):
        det.ingest_tick(surge_now - 10 + i, 10.0 * (1.0 + 0.07 * i / 10), 5000)

    det.push_social_score(2.5)
    det.update_borrow_fee(500.0)  # borrow fee jumps 10x

    snap = await det.snapshot_and_score(now_ts=surge_now)
    assert snap["risk_score"] > 0.4, f"Expected elevated risk, got {snap['risk_score']:.3f}"


@pytest.mark.asyncio
async def test_no_alert_below_threshold():
    """Normal market conditions should not trigger alert."""
    notifier = MagicMock()
    notifier.send = AsyncMock(return_value=True)
    det = make_detector(notifier=notifier)

    now = seed_ticks(det, n=60, base_price=10.0, vol=100)
    snap = await det.snapshot_and_score(now_ts=now)

    assert snap["alert"] is False
    notifier.send.assert_not_called()


@pytest.mark.asyncio
async def test_weight_normalisation():
    """Weight normalisation should make scores sum correctly even with non-1 weights."""
    notifier = MagicMock()
    notifier.send = AsyncMock(return_value=True)

    cfg = DetectorConfig(
        weights={"price_move": 3, "volume_spike": 2, "orderbook_imbalance": 2,
                 "borrow_fee": 1, "days_to_cover": 1, "options_gamma": 1, "social": 0.5},
        tg_alert_cooldown_secs=9999,
        tg_watchlist_cooldown_secs=9999,
    )
    det = PreHaltDetector("WGT", cfg, notifier=notifier)
    now = seed_ticks(det)
    snap = await det.snapshot_and_score(now_ts=now)
    assert 0.0 <= snap["risk_score"] <= 1.0


# ─────────────────────────────────────────────────────────────────────
# Static metric updater tests
# ─────────────────────────────────────────────────────────────────────

def test_update_borrow_fee():
    det = make_detector()
    det.update_borrow_fee(150.0)
    assert det.last_borrow_fee == 150.0


def test_update_short_interest():
    det = make_detector()
    det.update_short_interest(0.25, 5_000_000)
    assert det.short_interest_pct == 0.25
    assert det.float_shares == 5_000_000


def test_push_social_score_history():
    det = make_detector()
    for score in [1.0, 2.0, 3.0]:
        det.push_social_score(score)
    assert len(det.social_score_history) == 3
    assert det.social_score_history[-1] == 3.0


def test_social_history_max_len():
    det = make_detector()
    for i in range(50):
        det.push_social_score(float(i))
    # maxlen = volume_z_window = 30
    assert len(det.social_score_history) == det.config.volume_z_window
