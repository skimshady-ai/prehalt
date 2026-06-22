"""
prehalt_detector.py
────────────────────────────────────────────────────────────────────
Weighted multi-signal pre-halt risk scorer for a single ticker.

Signals scored (7 total):
    1. Price move (1-minute window)          weight: 30%
    2. Volume spike (z-score vs history)     weight: 20%
    3. Order book imbalance (L2)             weight: 20%
    4. Borrow fee jump (ORTEX)               weight: 10%
    5. Days-to-cover (ORTEX)                 weight: 10%
    6. Options gamma exposure (FlashAlpha)   weight: 10%
    7. Social sentiment z-score (Finnhub)    weight:  5%

Alert fires when: risk_score >= 0.7 AND price_move_1m >= 5%
Watchlist ping:   risk_score >= 0.4 (separate cooldown bucket)

Feed stubs (marked with # STUB) must be replaced with real vendor
API calls once you have your API keys. The market_scanner.py layer
calls the update_* methods to seed static metrics before scoring.
"""

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, Optional

import numpy as np

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

from telegram_notifier import TelegramNotifier, build_alert_message, build_info_message

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────

@dataclass
class DetectorConfig:
    # Timing windows
    price_window_secs: int = 300          # 5-min window for exchange-style check
    short_window_secs: int = 60           # 1-min window for early detection
    volume_z_window: int = 30             # # of short windows for z-score baseline

    # Signal thresholds
    imbalance_threshold: float = 0.3      # L2 imbalance ratio trigger
    borrow_fee_jump_pct: float = 200.0    # % jump in CTB considered alarming
    days_to_cover_threshold: float = 3.0  # DTC threshold (score = DTC / this)
    price_move_threshold_pct: float = 0.05  # 5% move required alongside risk score

    # Alert thresholds
    risk_score_threshold: float = 0.7     # Full alert threshold
    tg_alert_cooldown_secs: int = 120     # Min gap between full alerts (per symbol)
    tg_watchlist_threshold: float = 0.4   # Watchlist ping threshold
    tg_watchlist_cooldown_secs: int = 300 # Min gap between watchlist pings

    # Signal weights (must sum to 1.0 after normalisation — auto-normalised)
    weights: Dict[str, float] = field(default_factory=lambda: {
        "price_move":          0.30,
        "volume_spike":        0.20,
        "orderbook_imbalance": 0.20,
        "borrow_fee":          0.10,
        "days_to_cover":       0.10,
        "options_gamma":       0.10,
        "social":              0.05,
    })


# ─────────────────────────────────────────────────────────────────────
# Utilities
# ─────────────────────────────────────────────────────────────────────

def zscore(series: np.ndarray) -> float:
    if len(series) < 2:
        return 0.0
    mean = np.mean(series)
    std  = np.std(series, ddof=0)
    return 0.0 if std == 0 else float((series[-1] - mean) / std)


def pct_change(a: float, b: float) -> float:
    return 0.0 if b == 0 else (a - b) / b


# ─────────────────────────────────────────────────────────────────────
# Tick window (rolling buffer)
# ─────────────────────────────────────────────────────────────────────

@dataclass
class TickWindow:
    timestamps: Deque[float] = field(default_factory=deque)
    prices:     Deque[float] = field(default_factory=deque)
    volumes:    Deque[float] = field(default_factory=deque)

    def append(self, ts: float, price: float, volume: float) -> None:
        self.timestamps.append(ts)
        self.prices.append(price)
        self.volumes.append(volume)

    def trim_older_than(self, cutoff_ts: float) -> None:
        while self.timestamps and self.timestamps[0] < cutoff_ts:
            self.timestamps.popleft()
            self.prices.popleft()
            self.volumes.popleft()

    def last_price(self) -> Optional[float]:
        return self.prices[-1] if self.prices else None

    def price_n_seconds_ago(self, seconds: int, now_ts: float) -> Optional[float]:
        cutoff = now_ts - seconds
        for i in range(len(self.timestamps) - 1, -1, -1):
            if self.timestamps[i] <= cutoff:
                return self.prices[i]
        return None

    def total_volume(self) -> float:
        return float(sum(self.volumes))


# ─────────────────────────────────────────────────────────────────────
# Detector
# ─────────────────────────────────────────────────────────────────────

class PreHaltDetector:
    """
    Single-ticker pre-halt risk scorer.

    Lifecycle:
        det = PreHaltDetector("SPCE")
        det.update_borrow_fee(120.0)        # seed from ORTEX
        det.update_short_interest(0.18, 5e6)
        det.update_options_gamma(0.75)      # seed from FlashAlpha
        det.push_social_score(2.1)          # seed from Finnhub
        det.ingest_tick(ts, price, volume)  # call for every tape tick
        snapshot = await det.snapshot_and_score()
    """

    def __init__(
        self,
        symbol: str,
        config: Optional[DetectorConfig] = None,
        notifier: Optional[TelegramNotifier] = None,
    ):
        self.symbol = symbol
        self.config = config or DetectorConfig()
        self.window = TickWindow()
        self.volume_short_history: Deque[float] = deque(
            maxlen=self.config.volume_z_window
        )
        self.social_score_history: Deque[float] = deque(
            maxlen=self.config.volume_z_window
        )

        # Static metrics — updated by scanner layer between snapshots
        self.last_borrow_fee: Optional[float] = None
        self.short_interest_pct: Optional[float] = None
        self.float_shares: Optional[float] = None
        self.options_gamma_exposure: Optional[float] = None

        self.last_alert_ts: Optional[float] = None

        # Telegram — alert uses full cooldown, watchlist uses separate bucket
        self.notifier = notifier or TelegramNotifier(
            cooldown_secs=self.config.tg_alert_cooldown_secs
        )
        self._watch_notifier = TelegramNotifier(
            cooldown_secs=self.config.tg_watchlist_cooldown_secs
        )

    # ── Feed stubs ── replace with real vendor API calls ─────────

    async def fetch_borrow_fee(self) -> Optional[float]:
        """
        # STUB — replace with ORTEX API call
        # Returns annualised cost-to-borrow % e.g. 150.0 = 150%
        # Docs: https://docs.ortex.com
        #
        # Example:
        #   resp = await session.get(
        #       f"https://api.ortex.com/v1/securities/{self.symbol}/short-interest",
        #       headers={"Authorization": f"Bearer {ORTEX_KEY}"}
        #   )
        #   data = await resp.json()
        #   return data["cost_to_borrow"]
        """
        return self.last_borrow_fee

    async def fetch_short_interest(self) -> Optional[Dict[str, Any]]:
        """
        # STUB — replace with ORTEX API call
        # Returns {"short_interest_pct": float, "days_to_cover": float, "float_shares": int}
        #
        # Example:
        #   resp = await session.get(
        #       f"https://api.ortex.com/v1/securities/{self.symbol}/short-interest",
        #       headers={"Authorization": f"Bearer {ORTEX_KEY}"}
        #   )
        #   data = await resp.json()
        #   return {"short_interest_pct": data["short_pct"],
        #           "days_to_cover": data["days_to_cover"],
        #           "float_shares": data["float_shares"]}
        """
        if self.short_interest_pct is None or self.float_shares is None:
            return None
        dtc = (self.short_interest_pct * self.float_shares) / max(
            1.0, self.window.total_volume()
        )
        return {
            "short_interest_pct": self.short_interest_pct,
            "days_to_cover": dtc,
            "float_shares": self.float_shares,
        }

    async def fetch_options_gamma(self) -> Optional[float]:
        """
        # STUB — replace with FlashAlpha API call
        # Returns normalised gamma exposure near ATM (0.0 – 1.0)
        # Docs: https://flashalpha.com/docs
        #
        # Example:
        #   resp = await session.get(
        #       f"https://lab.flashalpha.com/v1/exposure/gex/{self.symbol}",
        #       headers={"X-Api-Key": FLASHALPHA_KEY}
        #   )
        #   data = await resp.json()
        #   raw_gex = abs(data["net_gex"])
        #   return min(1.0, raw_gex / 5_000_000)   # normalise
        """
        return self.options_gamma_exposure

    async def fetch_social_score(self) -> Optional[float]:
        """
        # STUB — replace with Finnhub social sentiment API
        # Returns z-scored mention velocity (roughly -3 to +3)
        # Docs: https://finnhub.io/docs/api/stock-social-sentiment
        #
        # Example:
        #   resp = await session.get(
        #       f"https://finnhub.io/api/v1/stock/social-sentiment?symbol={self.symbol}",
        #       params={"token": FINNHUB_KEY}
        #   )
        #   data = await resp.json()
        #   reddit = data.get("reddit", [{}])[-1]
        #   return min(3.0, max(-3.0, reddit.get("score", 0) * 3))
        """
        return float(self.social_score_history[-1]) if self.social_score_history else None

    async def _compute_orderbook_imbalance(self) -> Optional[float]:
        """
        # STUB — replace with Polygon L2 snapshot
        # Returns (bid_vol_top - ask_vol_top) / (bid_vol_top + ask_vol_top)
        # Range: [-1.0, 1.0]  positive = bid-heavy, negative = ask-heavy
        #
        # Example:
        #   resp = await session.get(
        #       f"https://api.polygon.io/v2/last/nbbo/{self.symbol}",
        #       params={"apiKey": POLYGON_KEY}
        #   )
        #   data = await resp.json()["results"]
        #   bid_sz, ask_sz = data["BS"], data["AS"]
        #   total = bid_sz + ask_sz
        #   return (bid_sz - ask_sz) / total if total > 0 else None
        """
        return None

    # ── Tick ingest ───────────────────────────────────────────────

    def ingest_tick(self, ts: float, price: float, volume: float) -> None:
        """Call for every consolidated last-sale tick from Polygon WebSocket."""
        self.window.append(ts, price, volume)
        cutoff = ts - max(
            self.config.price_window_secs,
            self.config.short_window_secs * self.config.volume_z_window,
        )
        self.window.trim_older_than(cutoff)

    # ── Static metric updaters (called by scanner) ─────────────

    def update_short_interest(self, short_interest_pct: float, float_shares: float) -> None:
        self.short_interest_pct = short_interest_pct
        self.float_shares = float_shares

    def update_options_gamma(self, gamma_value: float) -> None:
        self.options_gamma_exposure = gamma_value

    def update_borrow_fee(self, borrow_fee_pct: float) -> None:
        self.last_borrow_fee = borrow_fee_pct

    def push_social_score(self, score: float) -> None:
        self.social_score_history.append(score)

    # ── Core scoring ──────────────────────────────────────────────

    async def snapshot_and_score(
        self, now_ts: Optional[float] = None
    ) -> Dict[str, Any]:
        """
        Compute a weighted risk score across all 7 signals.
        Fires Telegram alert if risk >= threshold and price confirms.
        Returns the full snapshot dict for logging / downstream use.
        """
        now_ts = now_ts or time.time()

        # ── Price move ──
        last_price = self.window.last_price()
        price_1m   = self.window.price_n_seconds_ago(self.config.short_window_secs, now_ts)
        price_5m   = self.window.price_n_seconds_ago(self.config.price_window_secs, now_ts)
        pm_short = pct_change(last_price, price_1m) if last_price and price_1m else 0.0
        pm_5m    = pct_change(last_price, price_5m) if last_price and price_5m else 0.0

        # ── Volume spike ──
        vol_last = self.window.total_volume()
        self.volume_short_history.append(vol_last)
        vol_z = (
            zscore(np.array(self.volume_short_history))
            if len(self.volume_short_history) >= 3
            else 0.0
        )

        # ── Order book ──
        imbalance_ratio = await self._compute_orderbook_imbalance()

        # ── Borrow fee ──
        borrow_fee = await self.fetch_borrow_fee()
        borrow_fee_score = 0.0
        if borrow_fee is not None and self.last_borrow_fee is not None and self.last_borrow_fee > 0:
            fee_jump_pct = pct_change(borrow_fee, self.last_borrow_fee) * 100.0
            borrow_fee_score = min(1.0, max(0.0, fee_jump_pct / self.config.borrow_fee_jump_pct))
        if borrow_fee is not None:
            self.last_borrow_fee = borrow_fee

        # ── Short interest / DTC ──
        si = await self.fetch_short_interest()
        dtc_score = 0.0
        if si:
            dtc = si.get("days_to_cover", 0.0)
            dtc_score = min(1.0, dtc / max(1.0, self.config.days_to_cover_threshold))

        # ── Options gamma ──
        gamma = await self.fetch_options_gamma()
        gamma_score = min(1.0, abs(gamma)) if gamma is not None else 0.0

        # ── Social sentiment ──
        social = await self.fetch_social_score()
        social_score = min(1.0, max(0.0, (social + 3) / 6)) if social is not None else 0.0

        # ── Individual signal scores ──
        pm_score  = min(1.0, max(0.0, abs(pm_short) / self.config.price_move_threshold_pct))
        vol_score = min(1.0, vol_z / 6.0) if vol_z > 0 else 0.0
        imb_score = (
            min(1.0, max(0.0, abs(imbalance_ratio) / self.config.imbalance_threshold))
            if imbalance_ratio is not None
            else 0.0
        )

        # ── Weighted risk score ──
        w = self.config.weights
        total_w = sum(w.values())
        n = {k: v / total_w for k, v in w.items()}  # normalise to sum=1

        risk_score = (
            n["price_move"]          * pm_score
            + n["volume_spike"]      * vol_score
            + n["orderbook_imbalance"] * imb_score
            + n["borrow_fee"]        * borrow_fee_score
            + n["days_to_cover"]     * dtc_score
            + n["options_gamma"]     * gamma_score
            + n["social"]            * social_score
        )

        result: Dict[str, Any] = {
            "symbol":              self.symbol,
            "ts":                  now_ts,
            "last_price":          last_price,
            "price_move_short":    pm_short,
            "price_move_5m":       pm_5m,
            "vol_z":               vol_z,
            "imbalance_ratio":     imbalance_ratio,
            "borrow_fee_score":    borrow_fee_score,
            "days_to_cover_score": dtc_score,
            "gamma_score":         gamma_score,
            "social_score":        social_score,
            "risk_score":          risk_score,
            "alert":               False,
            "alert_reason":        None,
        }

        # ── Alert logic ──
        if (
            risk_score >= self.config.risk_score_threshold
            and abs(pm_short) >= self.config.price_move_threshold_pct
        ):
            result["alert"] = True
            result["alert_reason"] = (
                f"risk_score={risk_score:.2f}, price_move_short={pm_short:.3f}"
            )
            self.last_alert_ts = now_ts
            logger.warning(
                "PRE-HALT ALERT  %s  risk=%.2f  price=%.4f  pm1m=%+.2f%%",
                self.symbol, risk_score, last_price or 0, pm_short * 100,
            )
            if self.notifier:
                await self.notifier.send(
                    build_alert_message(result), symbol=self.symbol
                )

        elif risk_score >= self.config.tg_watchlist_threshold:
            if self._watch_notifier:
                await self._watch_notifier.send(
                    build_info_message(result), symbol=self.symbol + "_watch"
                )

        return result
