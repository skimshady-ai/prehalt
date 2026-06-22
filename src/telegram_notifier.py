"""
telegram_notifier.py
────────────────────────────────────────────────────────────────────
Telegram alert delivery for the Pre-Halt Detector system.

Reads credentials from environment variables (loaded via .env):
    TELEGRAM_BOT_TOKEN
    TELEGRAM_CHAT_ID

Features:
    - Per-symbol cooldown to prevent alert spam
    - Exponential back-off retry on network failures
    - MarkdownV2-formatted alert messages with signal progress bars
    - Separate watchlist ping builder for sub-threshold notifications
"""

import asyncio
import logging
import os
import time
from typing import Any, Dict, Optional

import aiohttp

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────
# Notifier
# ─────────────────────────────────────────────────────────────────────

class TelegramNotifier:
    """
    Async Telegram bot notifier with per-symbol cooldown and retry logic.

    Usage:
        notifier = TelegramNotifier()
        await notifier.send(build_alert_message(snapshot), symbol="SPCE")
    """

    _API_URL = "https://api.telegram.org/bot{token}/sendMessage"

    def __init__(
        self,
        bot_token: Optional[str] = None,
        chat_id: Optional[str] = None,
        cooldown_secs: int = 60,
        max_retries: int = 3,
        parse_mode: str = "MarkdownV2",
    ):
        self.bot_token = bot_token or os.environ["TELEGRAM_BOT_TOKEN"]
        self.chat_id = chat_id or os.environ["TELEGRAM_CHAT_ID"]
        self.cooldown_secs = cooldown_secs
        self.max_retries = max_retries
        self.parse_mode = parse_mode
        self._last_sent: Dict[str, float] = {}

    async def send(self, text: str, symbol: str = "") -> bool:
        """
        Send a Telegram message. Returns True on success.
        Silently drops the message if within the cooldown window for symbol.
        """
        if symbol and self._is_cooling_down(symbol):
            logger.debug("Cooldown active for %s — skipping", symbol)
            return False

        url = self._API_URL.format(token=self.bot_token)
        payload = {
            "chat_id": self.chat_id,
            "text": text,
            "parse_mode": self.parse_mode,
            "disable_web_page_preview": True,
        }

        for attempt in range(1, self.max_retries + 1):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        url,
                        json=payload,
                        timeout=aiohttp.ClientTimeout(total=10),
                    ) as resp:
                        if resp.status == 200:
                            if symbol:
                                self._last_sent[symbol] = time.time()
                            logger.info("Telegram sent: %s", symbol or "—")
                            return True
                        body = await resp.text()
                        logger.warning("Telegram HTTP %s: %s", resp.status, body)
                        return False
            except Exception as exc:
                wait = 2 ** attempt
                logger.warning(
                    "Telegram attempt %d/%d failed: %s — retrying in %ds",
                    attempt, self.max_retries, exc, wait,
                )
                if attempt < self.max_retries:
                    await asyncio.sleep(wait)

        logger.error("All Telegram retries exhausted for %s", symbol or "—")
        return False

    def _is_cooling_down(self, symbol: str) -> bool:
        last = self._last_sent.get(symbol)
        return last is not None and (time.time() - last) < self.cooldown_secs


# ─────────────────────────────────────────────────────────────────────
# Message builders
# ─────────────────────────────────────────────────────────────────────

def _esc(text: str) -> str:
    """Escape special characters for Telegram MarkdownV2."""
    special = r"\_*[]()~`>#+-=|{}.!"
    return "".join(f"\\{c}" if c in special else c for c in str(text))


def _bar(value: float, width: int = 8) -> str:
    """Mini ASCII progress bar: ████░░░░ 0.55"""
    filled = round(max(0.0, min(1.0, value)) * width)
    return "█" * filled + "░" * (width - filled) + f" {value:.2f}"


def build_alert_message(snapshot: Dict[str, Any]) -> str:
    """
    Build a MarkdownV2-formatted Telegram alert from a detector snapshot.
    Called automatically by PreHaltDetector when risk >= threshold.
    """
    sym       = snapshot.get("symbol", "???")
    risk      = snapshot.get("risk_score", 0.0)
    price     = snapshot.get("last_price")
    pm_short  = snapshot.get("price_move_short", 0.0)
    pm_5m     = snapshot.get("price_move_5m", 0.0)
    vol_z     = snapshot.get("vol_z", 0.0)
    borrow_s  = snapshot.get("borrow_fee_score", 0.0)
    dtc_s     = snapshot.get("days_to_cover_score", 0.0)
    gamma_s   = snapshot.get("gamma_score", 0.0)
    social_s  = snapshot.get("social_score", 0.0)
    imbalance = snapshot.get("imbalance_ratio")
    reason    = snapshot.get("alert_reason", "")

    if risk >= 0.9:
        level = "🔴 CRITICAL"
    elif risk >= 0.75:
        level = "🟠 HIGH"
    else:
        level = "🟡 ELEVATED"

    price_str = f"${price:.4f}" if price else "N/A"
    imb_str   = f"{imbalance:.2f}" if imbalance is not None else "N/A"

    lines = [
        f"*⚡ PRE\\-HALT ALERT — {_esc(sym)}*",
        f"`{level}`",
        "",
        f"*Risk Score:*  `{_esc(_bar(risk))}`",
        "",
        f"💲 *Price:*       `{_esc(price_str)}`",
        f"📈 *Move \\(1m\\):* `{_esc(f'{pm_short*100:+.2f}%')}`",
        f"📈 *Move \\(5m\\):* `{_esc(f'{pm_5m*100:+.2f}%')}`",
        "",
        "──────────────",
        "*Signal Breakdown:*",
        f"  Volume Spike   `{_esc(_bar(min(1.0, max(0.0, vol_z / 6.0))))}`",
        f"  Borrow Fee     `{_esc(_bar(borrow_s))}`",
        f"  Days\\-to\\-Cover `{_esc(_bar(dtc_s))}`",
        f"  Options γ GEX  `{_esc(_bar(gamma_s))}`",
        f"  Social Buzz    `{_esc(_bar(social_s))}`",
        f"  OB Imbalance   `{_esc(imb_str)}`",
        "──────────────",
        f"_{_esc(reason)}_",
    ]
    return "\n".join(lines)


def build_info_message(snapshot: Dict[str, Any]) -> str:
    """Lightweight watchlist ping — sub-threshold risk notification."""
    sym   = snapshot.get("symbol", "???")
    risk  = snapshot.get("risk_score", 0.0)
    price = snapshot.get("last_price")
    vol_z = snapshot.get("vol_z", 0.0)
    price_str = f"${price:.4f}" if price else "N/A"
    return (
        f"📊 *{_esc(sym)}* — {_esc(price_str)}\n"
        f"Risk: `{risk:.2f}` \\| Vol Z: `{_esc(str(round(vol_z, 2)))}`"
    )


# ─────────────────────────────────────────────────────────────────────
# Smoke test — run directly to verify your credentials
# ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass

    logging.basicConfig(level=logging.INFO)

    sample = {
        "symbol": "SPCE",
        "last_price": 3.47,
        "price_move_short": 0.072,
        "price_move_5m": 0.11,
        "vol_z": 4.8,
        "imbalance_ratio": 0.61,
        "borrow_fee_score": 0.85,
        "days_to_cover_score": 0.70,
        "gamma_score": 0.80,
        "social_score": 0.78,
        "risk_score": 0.91,
        "alert": True,
        "alert_reason": "risk_score=0.91, price_move_short=0.072",
    }

    print("── Message preview ──────────────────────────────────")
    print(build_alert_message(sample))
    print("─────────────────────────────────────────────────────")

    async def _test():
        n = TelegramNotifier()
        ok = await n.send(build_alert_message(sample), symbol="SPCE_test")
        print("Sent:", ok)
        sys.exit(0 if ok else 1)

    asyncio.run(_test())
