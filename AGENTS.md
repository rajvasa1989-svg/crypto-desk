# AGENTS.md — Crypto & Tokenized RWA Trading Desk (Delta Exchange India)

## 1. STRICT FOLDER ISOLATION
When working in `/Users/raj/Desktop/Crypto`, NEVER read, modify, or reference sibling folders on Desktop (`Intraday_v2`, `MCX & Stock Options Trading`, `Intraday Automated Trading`, `Logictics Sample`). All audits, SQLite/Parquet forensics, and code changes stay strictly inside this repository.

## 2. NON-NEGOTIABLE ARCHITECTURE & DESK LAWS
1. **Strict Layered DAG (`tests/test_dag.py`):**
   - `config.py` -> `core/` -> `feed/` -> `strategy/` -> `execution/` -> `dashboard/` -> `daemon.py`.
   - Keep `tests/test_dag.py` green at all times (0 circular imports, 0 upward edges).
2. **24/7 Rollover & Capital Pool Discipline:**
   - Runs 24/7 on port `8503` (Granian ASGI) with a shared ₹50,000 rolling INR capital pool across Delta Exchange India crypto perpetuals and tokenized RWA metals/commodities.
   - Session rollover boundary is `00:00 UTC` (`05:30 IST`).
3. **Dual-Ledger Separation (`data/crypto_desk.db` vs `data/shadow_desk.db`):**
   - Never mix main paper trades and shadow A/B trades in the same query without explicit labeling.
   - Always inspect filter choke rate (`gate_block` vs `gate_pass` in `events`) before tuning or adding filters (>70% block rate = choke triage required).
4. **No Silent Restarts / Warmup Thrashing:**
   - Monitor `logs/com.raj.crypto-v2.desk.err.log` for repeated history warmup loops or feed disconnects; fix root causes instead of masking exceptions.
5. **Deletion-First Strategy Governance:**
   - Before adding new cartridges, run net-PnL, slippage, and funding-rate forensics on `data/crypto_desk.db` and `data/shadow_desk.db` and quarantine negative-expectancy strategies.
6. **STRICT 11-INSTRUMENT UNIVERSE LOCK (NEVER DIVERT):**
   - **8 Crypto Perpetuals:** `BTCUSD`, `ETHUSD`, `SOLUSD`, `XRPUSD`, `DOGEUSD`, `LTCUSD`, `ZECUSD`, `AAVEUSD` (Taker 0.05%, Maker 0.02%).
   - **3 Metals / RWA / Commodity Perpetuals:** `XAUTUSD` (Gold, 0.01%/0.01%), `SLVONUSD` (Silver, 0.01%/0.01%), `OILUSD` (Crude Oil, 0.02%/0.02%).
   - **3 Options Underlyings (Separate Engine & Rules):** `BTC`, `ETH`, `XAUT`.
   - Do NOT add or divert research/trading to illiquid small-cap/meme perps outside these 11 instruments.

## 3. MANDATORY VERIFICATION GATE
Before finishing ANY code or cartridge change, run and pass:
```bash
.venv/bin/pytest tests/test_dag.py -v && .venv/bin/pytest -q && .venv/bin/ruff check .
```
