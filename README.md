# Pre-Halt Detector

Autonomous pre-halt detection system for US equities. Scans the full market
every 60 seconds, admits candidates that match multi-source squeeze signals,
scores them with a 7-factor weighted risk model, and fires Telegram alerts
when risk >= 0.7 with price confirmation.

## Architecture

```
market_scanner.py          ← Runs continuously, finds tickers autonomously
    └── prehalt_detector.py    ← Scores each candidate (7 signals, weighted)
            └── telegram_notifier.py   ← Delivers alerts to your phone
```

## Data Sources

| Vendor | Data | Plan | Cost |
|--------|------|------|------|
| Polygon/Massive | Price ticks, L2, options Greeks | Advanced | $199/mo |
| ORTEX | Short interest, cost-to-borrow, days-to-cover | Advanced | $129/mo |
| FlashAlpha | Gamma exposure, gamma flip, dealer positioning | Basic | $79/mo |
| Finnhub | Social sentiment, Reddit/news buzz | Free | $0/mo |
| Telegram | Alert delivery | Free | $0/mo |
| **Total** | | | **$407/mo** |

## Quick Start

```bash
# 1. Clone and enter
git clone <your-repo-url>
cd prehalt_detector

# 2. Install deps
pip install -r requirements.txt

# 3. Configure keys
cp .env.example .env
# Edit .env with your API keys

# 4. Run
python src/market_scanner.py
```

## Signal Weights (DetectorConfig)

| Signal | Weight | Source |
|--------|--------|--------|
| Price move (1m) | 30% | Polygon |
| Volume spike (z-score) | 20% | Polygon |
| Order book imbalance | 20% | Polygon L2 |
| Borrow fee jump | 10% | ORTEX |
| Days-to-cover | 10% | ORTEX |
| Options gamma exposure | 10% | FlashAlpha |
| Social sentiment | 5% | Finnhub |

## Candidate Admission Criteria

- Price: $0.50 – $20.00
- Float: < 50M shares
- Relative volume: > 3× 30-day average
- Must appear in ≥ 2 independent sources
- Max 20 active tickers simultaneously

## Alert Tiers

- **Full alert** (Telegram): risk_score >= 0.7 AND price_move_1m >= 5%
- **Watchlist ping** (Telegram): risk_score >= 0.4 (separate 5-min cooldown)
- **Auto-evict**: risk_score < 0.30 for 5 consecutive minutes

## Repo Structure

```
prehalt_detector/
├── src/
│   ├── telegram_notifier.py   ← Alert delivery + message formatting
│   ├── prehalt_detector.py    ← Core risk scorer
│   └── market_scanner.py      ← Autonomous discovery + watchlist manager
├── tests/
│   ├── test_detector.py       ← Unit tests for scoring logic
│   └── test_scanner.py        ← Unit tests for filter/admission logic
├── docs/
│   └── api_endpoints.md       ← Vendor endpoint reference
├── .env.example               ← Key template (safe to commit)
├── .env                       ← Your actual keys (NEVER commit)
├── .gitignore
├── requirements.txt
└── README.md
```

## Tuning

Edit `ScannerConfig` at the bottom of `src/market_scanner.py`:

```python
scanner = MarketScanner(ScannerConfig(
    scan_interval_secs=60,       # How often to poll sources
    min_signals_to_admit=2,      # Lower=more candidates, more noise
    max_price=20.00,             # Raise for mid-cap coverage
    max_float_shares=50_000_000, # Lower for tighter low-float focus
    min_relative_volume=3.0,     # Raise to reduce noise
    max_active_tickers=20,       # Cap on simultaneous detectors
))
```

## Running in Background

```bash
# Start
nohup python src/market_scanner.py > scanner.log 2>&1 &

# Watch logs
tail -f scanner.log

# Stop
pkill -f market_scanner.py
```

## Disclaimer

This code is for educational and research purposes. Not financial advice.
Validate with your compliance team before using in production.
