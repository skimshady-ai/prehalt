"""
market_scanner.py
────────────────────────────────────────────────────────────────────
Autonomous market-wide pre-halt candidate scanner.

Pipeline every scan_interval_secs during market hours:
    1. Poll 4 sources in parallel (Polygon movers, Polygon volume,
       ORTEX SI screener, FlashAlpha GEX screener)
    2. Enrich candidates with Finnhub social sentiment
    3. Merge signals — candidate must appear in >= min_signals_to_admit sources
    4. Apply price / float filter
    5. Spin up a PreHaltDetector per new candidate
    6. Auto-evict tickers that go quiet (risk < evict_threshold for evict_after_secs)

Entry point:
    python src/market_scanner.py
"""

import asyncio
import logging
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Optional, Set

import aiohttp

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

from prehalt_detector import DetectorConfig, PreHaltDetector
from telegram_notifier import TelegramNotifier

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)
logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────
# Scanner configuration
# ─────────────────────────────────────────────────────────────────────

@dataclass
class ScannerConfig:
    # Timing
    scan_interval_secs: int = 60           # full market poll frequency
    detector_snapshot_secs: int = 30       # per-ticker scoring frequency
    evict_after_secs: int = 300            # evict if quiet for this long
    evict_threshold: float = 0.30          # "quiet" = risk below this

    # Admission filters
    min_price: float = 0.50
    max_price: float = 20.00
    max_float_shares: float = 50_000_000   # 50M share cap
    min_relative_volume: float = 3.0       # vs 30-day average
    min_signals_to_admit: int = 2          # must appear in >= N sources

    # Watchlist cap
    max_active_tickers: int = 20

    # Market hours (ET) — scanner sleeps outside these
    market_open_hour: int = 9
    market_open_minute: int = 25           # 5 min before open
    market_close_hour: int = 16
    market_close_minute: int = 5


# ─────────────────────────────────────────────────────────────────────
# Candidate data class
# ─────────────────────────────────────────────────────────────────────

@dataclass
class Candidate:
    symbol: str
    signals: Set[str] = field(default_factory=set)
    first_seen: float = field(default_factory=time.time)
    price: Optional[float] = None
    rel_volume: Optional[float] = None
    float_shares: Optional[float] = None
    short_interest_pct: Optional[float] = None
    days_to_cover: Optional[float] = None
    borrow_fee: Optional[float] = None
    gamma_exposure: Optional[float] = None
    social_score: Optional[float] = None

    @property
    def signal_count(self) -> int:
        return len(self.signals)


# ─────────────────────────────────────────────────────────────────────
# Scanner
# ─────────────────────────────────────────────────────────────────────

class MarketScanner:
    """
    Autonomous scanner that finds pre-halt candidates and manages
    a live watchlist of PreHaltDetector instances.
    """

    def __init__(self, config: Optional[ScannerConfig] = None):
        self.cfg = config or ScannerConfig()
        self.notifier = TelegramNotifier()

        # Live watchlist
        self.detectors: Dict[str, PreHaltDetector] = {}
        self.detector_tasks: Dict[str, asyncio.Task] = {}
        self.last_risk: Dict[str, float] = {}
        self.last_risk_time: Dict[str, float] = {}

        # API keys (loaded from .env)
        self.polygon_key    = os.environ["POLYGON_API_KEY"]
        self.ortex_key      = os.environ["ORTEX_API_KEY"]
        self.flashalpha_key = os.environ["FLASHALPHA_API_KEY"]
        self.finnhub_key    = os.environ["FINNHUB_API_KEY"]

    # ── Market hours ─────────────────────────────────────────────

    def _is_market_hours(self) -> bool:
        try:
            from zoneinfo import ZoneInfo
        except ImportError:
            from backports.zoneinfo import ZoneInfo  # type: ignore

        now = datetime.now(timezone.utc).astimezone(ZoneInfo("America/New_York"))
        if now.weekday() >= 5:  # Saturday / Sunday
            return False
        open_m  = self.cfg.market_open_hour  * 60 + self.cfg.market_open_minute
        close_m = self.cfg.market_close_hour * 60 + self.cfg.market_close_minute
        now_m   = now.hour * 60 + now.minute
        return open_m <= now_m <= close_m

    # ── Source pollers ────────────────────────────────────────────

    async def _poll_polygon_movers(
        self, session: aiohttp.ClientSession
    ) -> Dict[str, Candidate]:
        """
        Polygon top gainers + losers snapshot.
        Returns top 20 gainers and top 20 losers with price + relative volume.
        Docs: https://polygon.io/docs/rest/stocks/snapshots/top-market-movers
        """
        found: Dict[str, Candidate] = {}
        for direction in ("gainers", "losers"):
            url = (
                f"https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/{direction}"
                f"?include_otc=true&apiKey={self.polygon_key}"
            )
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as r:
                    if r.status != 200:
                        logger.warning("Polygon movers [%s] HTTP %s", direction, r.status)
                        continue
                    data = await r.json()
                    for item in data.get("tickers", []):
                        sym   = item.get("ticker", "")
                        day   = item.get("day", {})
                        prev  = item.get("prevDay", {})
                        price = day.get("c") or item.get("lastTrade", {}).get("p")
                        vol   = day.get("v", 0)
                        pvol  = prev.get("v", 1)
                        rel_v = vol / max(1, pvol)
                        if not self._price_ok(price):
                            continue
                        c = found.setdefault(sym, Candidate(symbol=sym))
                        c.signals.add("polygon_movers")
                        c.price = price
                        c.rel_volume = rel_v
            except Exception as exc:
                logger.warning("Polygon movers error: %s", exc)
        return found

    async def _poll_polygon_volume(
        self, session: aiohttp.ClientSession
    ) -> Dict[str, Candidate]:
        """
        Full market snapshot filtered for unusual relative volume (>= 3× average).
        Docs: https://polygon.io/docs/rest/stocks/snapshots/all-tickers
        """
        found: Dict[str, Candidate] = {}
        url = (
            f"https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers"
            f"?include_otc=true&apiKey={self.polygon_key}"
        )
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status != 200:
                    logger.warning("Polygon volume snapshot HTTP %s", r.status)
                    return found
                data = await r.json()
                for item in data.get("tickers", []):
                    sym   = item.get("ticker", "")
                    day   = item.get("day", {})
                    prev  = item.get("prevDay", {})
                    price = day.get("c")
                    vol   = day.get("v", 0)
                    pvol  = prev.get("v", 1)
                    rel_v = vol / max(1, pvol)
                    if not self._price_ok(price):
                        continue
                    if rel_v < self.cfg.min_relative_volume:
                        continue
                    c = found.setdefault(sym, Candidate(symbol=sym))
                    c.signals.add("unusual_volume")
                    c.price = price
                    c.rel_volume = rel_v
        except Exception as exc:
            logger.warning("Polygon volume error: %s", exc)
        return found

    async def _poll_ortex(
        self, session: aiohttp.ClientSession
    ) -> Dict[str, Candidate]:
        """
        ORTEX screener: high short interest + low days-to-cover.

        IMPORTANT: Verify the exact endpoint at https://docs.ortex.com
        after you get your API key. Update the url and params below if needed.
        Typical response fields: ticker/symbol, short_interest_pct,
        days_to_cover, cost_to_borrow, float_shares.
        """
        found: Dict[str, Candidate] = {}
        url = "https://api.ortex.com/v1/screener/short-interest"
        params = {
            "short_interest_pct_min": 10,   # >= 10% short interest
            "days_to_cover_max": 2,          # <= 2 days to cover
            "utilization_min": 80,           # >= 80% borrow utilization
            "limit": 50,
        }
        headers = {"Authorization": f"Bearer {self.ortex_key}"}
        try:
            async with session.get(
                url, params=params, headers=headers,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as r:
                if r.status != 200:
                    logger.warning("ORTEX screener HTTP %s", r.status)
                    return found
                data = await r.json()
                for item in data.get("data", []):
                    sym = item.get("ticker") or item.get("symbol", "")
                    if not sym:
                        continue
                    c = found.setdefault(sym, Candidate(symbol=sym))
                    c.signals.add("ortex_si")
                    c.short_interest_pct = item.get("short_interest_pct")
                    c.days_to_cover      = item.get("days_to_cover")
                    c.borrow_fee         = item.get("cost_to_borrow")
                    if item.get("float_shares"):
                        c.float_shares   = float(item["float_shares"])
        except Exception as exc:
            logger.warning("ORTEX error: %s", exc)
        return found

    async def _poll_flashalpha(
        self, session: aiohttp.ClientSession
    ) -> Dict[str, Candidate]:
        """
        FlashAlpha GEX screener: names in negative gamma regime.
        Negative gamma = dealer short gamma = amplified price moves.

        IMPORTANT: Verify the exact endpoint at https://flashalpha.com/docs
        after you get your API key. Update url and params below if needed.
        """
        found: Dict[str, Candidate] = {}
        url = "https://lab.flashalpha.com/v1/screener/gex"
        params = {
            "gamma_regime": "negative",  # dealer short gamma
            "min_oi": 500,               # minimum open interest for liquidity
            "limit": 50,
        }
        headers = {"X-Api-Key": self.flashalpha_key}
        try:
            async with session.get(
                url, params=params, headers=headers,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as r:
                if r.status != 200:
                    logger.warning("FlashAlpha screener HTTP %s", r.status)
                    return found
                data = await r.json()
                for item in data.get("results", []):
                    sym = item.get("symbol", "")
                    if not sym:
                        continue
                    gex = item.get("net_gex", 0)
                    gamma_norm = min(1.0, abs(gex) / 5_000_000)
                    c = found.setdefault(sym, Candidate(symbol=sym))
                    c.signals.add("flashalpha_gex")
                    c.gamma_exposure = gamma_norm
        except Exception as exc:
            logger.warning("FlashAlpha error: %s", exc)
        return found

    async def _enrich_finnhub(
        self,
        session: aiohttp.ClientSession,
        candidates: Dict[str, Candidate],
    ) -> None:
        """
        Finnhub social sentiment enrichment.
        Only called for candidates already flagged by other sources
        to conserve free-tier rate limits (60 calls/min).
        Docs: https://finnhub.io/docs/api/stock-social-sentiment
        """
        for sym, cand in list(candidates.items()):
            url = (
                f"https://finnhub.io/api/v1/stock/social-sentiment"
                f"?symbol={sym}&token={self.finnhub_key}"
            )
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=8)) as r:
                    if r.status != 200:
                        continue
                    data = await r.json()
                    reddit = data.get("reddit", [])
                    if reddit:
                        score    = reddit[-1].get("score", 0)
                        social_z = min(3.0, max(-3.0, float(score) * 3))
                        cand.social_score = social_z
                        if abs(social_z) > 1.5:
                            cand.signals.add("finnhub_social")
            except Exception as exc:
                logger.debug("Finnhub %s: %s", sym, exc)
            await asyncio.sleep(0.05)   # rate limit guard

    async def _fetch_float(
        self, session: aiohttp.ClientSession, sym: str
    ) -> Optional[float]:
        """Fetch share float from Polygon reference data endpoint."""
        url = (
            f"https://api.polygon.io/v3/reference/tickers/{sym}"
            f"?apiKey={self.polygon_key}"
        )
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=8)) as r:
                if r.status != 200:
                    return None
                data = await r.json()
                return data.get("results", {}).get("share_class_shares_outstanding")
        except Exception:
            return None

    # ── Filters ───────────────────────────────────────────────────

    def _price_ok(self, price) -> bool:
        if price is None:
            return False
        try:
            p = float(price)
        except (ValueError, TypeError):
            return False
        return self.cfg.min_price <= p <= self.cfg.max_price

    async def _passes_filter(
        self, cand: Candidate, session: aiohttp.ClientSession
    ) -> bool:
        if cand.float_shares is None:
            cand.float_shares = await self._fetch_float(session, cand.symbol)
        if cand.float_shares and cand.float_shares > self.cfg.max_float_shares:
            return False
        return cand.signal_count >= self.cfg.min_signals_to_admit

    # ── Watchlist management ──────────────────────────────────────

    def _admit(self, cand: Candidate) -> None:
        sym = cand.symbol
        if sym in self.detectors:
            return
        if len(self.detectors) >= self.cfg.max_active_tickers:
            logger.info("Watchlist full (%d). Skipping %s", self.cfg.max_active_tickers, sym)
            return

        logger.info("ADMIT  %-8s  signals=%s", sym, sorted(cand.signals))

        det_cfg = DetectorConfig(
            tg_alert_cooldown_secs=120,
            tg_watchlist_cooldown_secs=300,
        )
        det = PreHaltDetector(sym, det_cfg, self.notifier)

        # Seed static metrics from scan data
        if cand.short_interest_pct is not None and cand.float_shares is not None:
            det.update_short_interest(cand.short_interest_pct, cand.float_shares)
        if cand.borrow_fee is not None:
            det.update_borrow_fee(cand.borrow_fee)
        if cand.gamma_exposure is not None:
            det.update_options_gamma(cand.gamma_exposure)
        if cand.social_score is not None:
            det.push_social_score(cand.social_score)

        self.detectors[sym] = det
        self.last_risk[sym] = 0.0
        self.last_risk_time[sym] = time.time()
        self.detector_tasks[sym] = asyncio.create_task(self._run_detector(sym, det))

        asyncio.create_task(self.notifier.send(
            f"🔍 *New ticker admitted:* `{sym}`\n"
            f"_Signals: {', '.join(sorted(cand.signals))}_",
            symbol=sym + "_admit",
        ))

    def _evict(self, sym: str) -> None:
        logger.info("EVICT  %s", sym)
        task = self.detector_tasks.pop(sym, None)
        if task:
            task.cancel()
        self.detectors.pop(sym, None)
        self.last_risk.pop(sym, None)
        self.last_risk_time.pop(sym, None)

    # ── Per-ticker detector coroutine ─────────────────────────────

    async def _run_detector(self, sym: str, det: PreHaltDetector) -> None:
        """Score a ticker every detector_snapshot_secs and evict when quiet."""
        try:
            while True:
                now = time.time()
                snap = await det.snapshot_and_score(now_ts=now)
                risk = snap["risk_score"]
                self.last_risk[sym] = risk

                if risk >= det.config.risk_score_threshold:
                    self.last_risk_time[sym] = now   # reset eviction clock

                quiet_secs = now - self.last_risk_time.get(sym, now)
                if risk < self.cfg.evict_threshold and quiet_secs > self.cfg.evict_after_secs:
                    self._evict(sym)
                    break

                await asyncio.sleep(self.cfg.detector_snapshot_secs)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.error("Detector %s crashed: %s", sym, exc)

    # ── Main scan cycle ───────────────────────────────────────────

    async def _scan_once(self, session: aiohttp.ClientSession) -> None:
        logger.info("Scan  |  active watchlist: %d tickers", len(self.detectors))

        # 1. Poll all sources in parallel
        results = await asyncio.gather(
            self._poll_polygon_movers(session),
            self._poll_polygon_volume(session),
            self._poll_ortex(session),
            self._poll_flashalpha(session),
            return_exceptions=True,
        )

        # 2. Merge into single candidate map
        merged: Dict[str, Candidate] = {}
        for res in results:
            if isinstance(res, Exception):
                logger.warning("Source poll error: %s", res)
                continue
            for sym, cand in res.items():
                ex = merged.setdefault(sym, Candidate(symbol=sym))
                ex.signals |= cand.signals
                for attr in (
                    "price", "rel_volume", "float_shares",
                    "short_interest_pct", "days_to_cover",
                    "borrow_fee", "gamma_exposure",
                ):
                    if getattr(cand, attr) is not None:
                        setattr(ex, attr, getattr(cand, attr))

        # 3. Social enrichment (rate-limited, only for merged candidates)
        await self._enrich_finnhub(session, merged)

        # 4. Update active detectors / admit new candidates
        for sym, cand in merged.items():
            if sym in self.detectors:
                # Already monitoring — refresh static metrics
                det = self.detectors[sym]
                if cand.borrow_fee is not None:
                    det.update_borrow_fee(cand.borrow_fee)
                if cand.gamma_exposure is not None:
                    det.update_options_gamma(cand.gamma_exposure)
                if cand.social_score is not None:
                    det.push_social_score(cand.social_score)
                continue

            if await self._passes_filter(cand, session):
                self._admit(cand)

    # ── Entry point ───────────────────────────────────────────────

    async def run(self) -> None:
        logger.info("MarketScanner started  |  interval=%ds", self.cfg.scan_interval_secs)
        await self.notifier.send(
            "🟢 *MarketScanner online*\nSearching for pre\\-halt candidates\\.\\.\\.",
            symbol="__scanner_start__",
        )
        async with aiohttp.ClientSession() as session:
            while True:
                if self._is_market_hours():
                    await self._scan_once(session)
                else:
                    logger.info("Outside market hours — sleeping")
                await asyncio.sleep(self.cfg.scan_interval_secs)


# ─────────────────────────────────────────────────────────────────────
# Run
# ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    scanner = MarketScanner(
        ScannerConfig(
            scan_interval_secs=60,
            detector_snapshot_secs=30,
            min_signals_to_admit=2,
            max_active_tickers=20,
        )
    )
    asyncio.run(scanner.run())
