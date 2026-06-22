# API Endpoint Reference

Quick reference for every external call in the codebase.
Verify these against each vendor's live docs after signing up — endpoints
and parameter names can change with API versions.

---

## Polygon / Massive

**Base URL:** `https://api.polygon.io`  
**Auth:** `?apiKey=YOUR_KEY` query param on every request  
**Docs:** https://polygon.io/docs/rest/stocks

| Endpoint | Used in | Notes |
|----------|---------|-------|
| `GET /v2/snapshot/locale/us/markets/stocks/gainers` | `_poll_polygon_movers()` | `include_otc=true` for OTC coverage |
| `GET /v2/snapshot/locale/us/markets/stocks/losers` | `_poll_polygon_movers()` | Same params |
| `GET /v2/snapshot/locale/us/markets/stocks/tickers` | `_poll_polygon_volume()` | Full market snapshot — large response |
| `GET /v3/reference/tickers/{symbol}` | `_fetch_float()` | Field: `share_class_shares_outstanding` |
| `GET /v2/last/nbbo/{symbol}` | `_compute_orderbook_imbalance()` STUB | Fields: `BS` (bid size), `AS` (ask size) |

**WebSocket (for live tick ingest):**  
`wss://socket.polygon.io/stocks`  
Subscribe: `{"action":"subscribe","params":"T.SPCE"}` for trades on SPCE  
Each message calls `det.ingest_tick(ts, price, volume)`

---

## ORTEX

**Base URL:** `https://api.ortex.com`  
**Auth:** `Authorization: Bearer YOUR_KEY` header  
**Docs:** https://docs.ortex.com

| Endpoint | Used in | Notes |
|----------|---------|-------|
| `GET /v1/screener/short-interest` | `_poll_ortex()` | Params: `short_interest_pct_min`, `days_to_cover_max`, `utilization_min`, `limit` |
| `GET /v1/securities/{symbol}/short-interest` | `fetch_borrow_fee()` STUB | Fields: `cost_to_borrow`, `days_to_cover`, `short_pct`, `float_shares` |

**Important:** Verify exact endpoint paths at https://docs.ortex.com after signup.
ORTEX may use `/v2/` or different path structure. Check the field names
in the response — they may be `ticker` or `symbol`, `short_interest_pct` or `short_pct`.

---

## FlashAlpha

**Base URL:** `https://lab.flashalpha.com`  
**Auth:** `X-Api-Key: YOUR_KEY` header  
**Docs:** https://flashalpha.com/docs

| Endpoint | Used in | Notes |
|----------|---------|-------|
| `GET /v1/screener/gex` | `_poll_flashalpha()` | Params: `gamma_regime=negative`, `min_oi=500`, `limit=50` |
| `GET /v1/exposure/gex/{symbol}` | `fetch_options_gamma()` STUB | Fields: `net_gex`, `gamma_flip`, `net_gex_label` |

**GEX normalisation:**  
`gamma_norm = min(1.0, abs(net_gex) / 5_000_000)`  
Adjust the 5M divisor based on typical GEX magnitudes you observe.

---

## Finnhub

**Base URL:** `https://finnhub.io/api/v1`  
**Auth:** `token=YOUR_KEY` query param  
**Docs:** https://finnhub.io/docs/api

| Endpoint | Used in | Notes |
|----------|---------|-------|
| `GET /stock/social-sentiment?symbol={sym}` | `_enrich_finnhub()` + `fetch_social_score()` STUB | Fields: `reddit[].score`, `reddit[].mention` |

**Rate limit:** 60 calls/min on free tier.  
The scanner only calls Finnhub for candidates already flagged by other sources
(typically 5–20 tickers), so 60/min is sufficient.

**Social score normalisation:**  
`social_z = min(3.0, max(-3.0, score * 3))`  
Maps Finnhub's [-1, 1] score to roughly [-3, 3] z-score range used internally.

---

## Telegram

**Base URL:** `https://api.telegram.org/bot{token}`  
**Auth:** Token embedded in URL  
**Docs:** https://core.telegram.org/bots/api

| Endpoint | Used in | Notes |
|----------|---------|-------|
| `POST /sendMessage` | `TelegramNotifier.send()` | Body: `chat_id`, `text`, `parse_mode=MarkdownV2` |
| `GET /getUpdates` | Manual setup step | Used once to get your `TELEGRAM_CHAT_ID` |

---

## Adding the Polygon WebSocket Tick Feed

The current codebase uses REST polling. For production with real-time tick data,
add a WebSocket consumer to feed `det.ingest_tick()`:

```python
# Example WebSocket tick consumer (add to market_scanner.py)
import websockets
import json

async def _stream_ticks(self, symbols: list[str]):
    uri = "wss://socket.polygon.io/stocks"
    async with websockets.connect(uri) as ws:
        # Authenticate
        await ws.send(json.dumps({"action": "auth", "params": self.polygon_key}))
        # Subscribe to trades
        subs = ",".join(f"T.{sym}" for sym in symbols)
        await ws.send(json.dumps({"action": "subscribe", "params": subs}))
        async for msg in ws:
            events = json.loads(msg)
            for event in events:
                if event.get("ev") != "T":
                    continue
                sym    = event["sym"]
                price  = event["p"]
                volume = event["s"]
                ts     = event["t"] / 1000   # ms → seconds
                if sym in self.detectors:
                    self.detectors[sym].ingest_tick(ts, price, volume)
```

Add `pip install websockets` to requirements.txt when implementing this.
