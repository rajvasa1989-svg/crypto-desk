# Backend-to-UI Authority Verification, Directed Dataflow Graph (BFS) Audit & Operator Control-Theory Evaluation

**Audit Date:** 2026-12-16  
**Workspace Root:** `/Users/raj/Desktop/Crypto`  
**Audit Mode:** Strictly Read-Only Static Verification (0 existing files modified; 100% semantics derived from executable source files)

---

## Section 1: In-Scope Coverage Manifest (`191` Files) & Discovered Stack / Transport Topology

### 1.1 Coverage Manifest & Exclusion Compliance
All `191` executable backend modules, configuration/governance schemas, API/stream controllers, and UI/frontend assets inside `/Users/raj/Desktop/Crypto` were enumerated with strict enforcement of the exclusion filter (`.git/`, `.venv/`, `venv/`, `env/`, `node_modules/`, `__pycache__/`, `.pytest_cache/`, `.ruff_cache/`, `logs/`, `reports/`, `cache/`, `data/`, `snapshots/`, `docs/`, `*.md`, `*.log`, `*.csv`, `*.sqlite*`, `*.db`, `*.parquet`, `*.pkl`, `.env*`, `*secret*`, `*credential*`, `research/*.json`):

| File Category | Extensions | Count | Key Surfaces / Modules |
| :--- | :--- | ---: | :--- |
| Backend Python Source | `.py` | 131 | `run_desk.py`, `daemon.py`, `config.py`, `feature_bridge.py`, `ml_meta_filter.py`, `dashboard/app.py`, `core/*`, `execution/*`, `feed/*`, `strategy/*`, `research/*`, `tests/*` |
| Strategy & Governance Schemas | `.toml` | 56 | `pyproject.toml`, `strategy/manifests/*.toml` (46 strategy cartridges + research/governance manifests) |
| Frontend JavaScript | `.js` | 2 | `dashboard/static/dashboard.js` (`3,166` LOC), `dashboard/static/charts.js` (`419` LOC) |
| Frontend HTML Template | `.html` | 1 | `dashboard/static/index.html` (`825` LOC; `195` static DOM IDs; `75` static interactive controls) |
| Frontend Stylesheet | `.css` | 1 | `dashboard/static/dashboard.css` (`2,549` LOC; `383` unique CSS class selectors) |
| **Total In-Scope Files** | — | **191** | **Backend/UI Boundary Core: `9,025` LOC across 5 primary files** |

### 1.2 Discovered Tech Stack & Transport Topology (Code-Derived)
- **Runtime Process Architecture (`run_desk.py:build_desk_asgi_app`)**: Single-process ASGI server (`Granian`, `workers=1`) running `FastAPI` (`dashboard/app.py:create_app`, `2,066` LOC) and `CryptoDeskDaemon.run_forever()` (`daemon.py`) on one shared `asyncio` event loop.
- **State Stores**:
  - In-memory live snapshot dict (`live_state_provider`) updated by `CryptoDeskDaemon` (`daemon.py`).
  - SQLite persistence (`store.query(...)` over `trades`, `orders`, `positions`, `delta_orders`, `shadow_trades`, `risk_blocks`, `tuning_runs`, `research_graveyard`).
  - Filesystem TOML strategy manifests (`strategy/manifests/*.toml`) + JSON freeze-lock state (`_save_frozen_strategies`) + EOD digest JSON files (`digests_dir`).
- **Frontend Stack**: Zero-bundler Vanilla ES6 JavaScript inside an IIFE (`dashboard/static/dashboard.js`, `53` top-level IIFE functions) + HTML5 2D Canvas renderer (`dashboard/static/charts.js`, `3` exported renderers) + server-injected `__CSRF_TOKEN__` into static `dashboard/static/index.html` (`dashboard/app.py:L1522-L1541`).
- **Transport Protocols**:
  - **Primary Read Stream**: Server-Sent Events (`GET /api/stream`, `dashboard/app.py:L2048-L2061` -> `new EventSource("/api/stream")`, `dashboard.js:L3132`), emitting full JSON snapshots (`_build_snapshot()`) every `1.0s` per connected client.
  - **Fallback / On-Demand REST Reads**: `GET /api/boot`, `GET /api/state`, `GET /api/gate-funnel`, `GET /api/digest/latest`, `GET /api/digest/{digest_id}`, `GET /api/trade/{trade_id}`, `GET /api/logs`, `GET /api/trades.csv`.
  - **Mutation Channel**: `POST` JSON requests via `apiPost()` (`dashboard.js:L171-L190`) attaching `X-CSRF-Token` header with automatic single-retry CSRF token refresh via `GET /api/boot` (`dashboard.js:L165`).

### 1.3 Complete `E_back` Inventory (`33` Routes in `dashboard/app.py`)
| # | Method | Route Path | Handler (`dashboard/app.py`) | CSRF Guard | Reachable From `E_front`? | Frontend Caller (`file:line`) |
| :-: | :--- | :--- | :--- | :-: | :-: | :--- |
| 1 | `GET` | `/` | `index` (`L1522-L1541`) | No | Yes | Browser root entry |
| 2 | `GET` | `/api/boot` | `api_boot` (`L1546-L1551`) | No | Yes | `dashboard.js:L165, L2514` |
| 3 | `GET` | `/api/health` | `api_health` (`L1554-L1569`) | No | **ORPHAN (UI)** | None (external healthcheck candidate) |
| 4 | `GET` | `/api/state` | `api_state` (`L1572-L1573`) | No | Yes (Redundant) | `dashboard.js:L2723, L2736, L3072, L3119` |
| 5 | `GET` | `/api/quant-decisions` | `api_quant_decisions` (`L1576-L1596`) | No | **ORPHAN** | None |
| 6 | `GET` | `/api/paper-brain` | `api_paper_brain` (`L1599-L1605`) | No | **ORPHAN** | None |
| 7 | `POST` | `/api/paper-brain/toggle` | `api_paper_brain_toggle` (`L1608-L1613`) | Yes | **ORPHAN** | None |
| 8 | `GET` | `/api/shadow-condors` | `api_shadow_condors` (`L1616-L1622`) | No | **ORPHAN** | None |
| 9 | `GET` | `/api/gate-funnel` | `api_gate_funnel` (`L1625-L1626`) | No | Yes | `dashboard.js:L3032` |
| 10 | `GET` | `/api/scorecard` | `api_scorecard` (`L1629-L1630`) | No | **ORPHAN** | None |
| 11 | `GET` | `/api/digest/latest` | `api_digest_latest` (`L1633-L1636`) | No | Yes | `dashboard.js:L970` |
| 12 | `GET` | `/api/digest/{digest_id}` | `api_digest_by_id` (`L1639-L1643`) | No | Yes | `dashboard.js:L966` |
| 13 | `POST` | `/api/digest/generate` | `api_digest_generate` (`L1646-L1668`) | Yes | Yes | `dashboard.js:L990` |
| 14 | `GET` | `/api/trades.csv` | `api_trades_csv` (`L1671-L1707`) | No | Yes | `index.html:L281` (`<a href>`) |
| 15 | `GET` | `/api/strategies` | `api_strategies` (`L1710-L1711`) | No | **ORPHAN** | None |
| 16 | `POST` | `/api/strategies/{strategy_id}/toggle` | `api_toggle_strategy` (`L1714-L1743`) | Yes | Yes | `dashboard.js:L2734` |
| 17 | `POST` | `/api/plugins/reconcile` | `api_reconcile_plugins` (`L1746-L1750`) | Yes | Yes | `dashboard.js:L3070` |
| 18 | `GET` | `/api/strategies/{strategy_id}/toml` | `api_get_strategy_toml` (`L1753-L1768`) | No | **ORPHAN** | None |
| 19 | `POST` | `/api/strategies/{strategy_id}/toml` | `api_save_strategy_toml` (`L1771-L1793`) | Yes | **ORPHAN** | None |
| 20 | `POST` | `/api/strategies/{strategy_id}/params` | `api_update_strategy_params` (`L1796-L1859`) | Yes | **ORPHAN** | None |
| 21 | `POST` | `/api/strategies/{strategy_id}/freeze` | `api_toggle_freeze` (`L1862-L1870`) | Yes | **ORPHAN** | None |
| 22 | `POST` | `/api/instrument/{underlying}/pause` | `api_pause_instrument` (`L1873-L1884`) | Yes | Yes | `dashboard.js:L2721` |
| 23 | `GET` | `/api/trade/{trade_id}` | `api_trade_detail` (`L1887-L1922`) | No | Yes | `dashboard.js:L273` |
| 24 | `GET` | `/api/logs` | `api_logs` (`L1925-L1947`) | No | Yes | `dashboard.js:L2455` |
| 25 | `POST` | `/api/research/rollback` | `api_research_rollback` (`L1950-L1976`) | Yes | **ORPHAN** | None |
| 26 | `POST` | `/api/positions/{position_id}/close` | `api_close_position` (`L1979-L1984`) | Yes | Yes | `dashboard.js:L2765` |
| 27 | `POST` | `/api/control/halt` | `api_halt` (`L1987-L1994`) | Yes | Yes | `dashboard.js:L2687` |
| 28 | `POST` | `/api/control/flatten` | `api_flatten` (`L1997-L2002`) | Yes | Yes | `dashboard.js:L2709, L3020` |
| 29 | `POST` | `/api/control/restart` | `api_restart_desk` (`L2005-L2019`) | Yes | Yes | `dashboard.js:L2502` |
| 30 | `POST` | `/api/control/test-paper-trade` | `api_test_paper_trade` (`L2022-L2028`) | Yes | **ORPHAN** | None |
| 31 | `POST` | `/api/mirror/toggle` | `api_mirror_toggle` (`L2031-L2038`) | Yes | Yes | `dashboard.js:L3007` |
| 32 | `POST` | `/api/mirror/sync-wallet` | `api_mirror_sync` (`L2041-L2046`) | Yes | Yes | `dashboard.js:L2994` |
| 33 | `GET` | `/api/stream` | `api_stream` (`L2049-L2061`) | No | Yes | `dashboard.js:L3132` |

---

## Section 2: `G_render` & `G_control` Topology, Orphan Ledger & Multi-Source Formula Collisions

### 2.1 `G_render` (Read Path) Topology
Every active UI view flows through one of two read pipelines:
1. **Primary Push Pipeline (`1.0s` cadence per connected client)**:
   `SQLite (trades LIMIT 500, orders LIMIT 100, delta_orders LIMIT 50, tuning_runs LIMIT 30, research_graveyard LIMIT 30, positions) + Live Memory Dict + Disk TOML Glob`
   `-> dashboard/app.py:_build_snapshot (L848-L1513)`
   `-> GET /api/stream (L2049-L2061)`
   `-> dashboard.js:init:acceptSnapshot (L3112-L3117) -> render(snap) (L2470-L2484)`
   `-> 6 Tab/Chrome Renderers: renderTopbar (L448), renderLiveTab (L1130), renderTradesTab (L1657), renderMirrorTab (L1962), renderAnalyticsTab (L2161), renderSettingsTab (L2435)`.
2. **On-Demand Pull Pipelines**:
   - Trade Forensics Drawer: `GET /api/trade/{trade_id}` (`app.py:L1887`) -> `openTradeDrawer` (`dashboard.js:L239-L307`) -> `DeskCharts.drawTradeForensics` (`charts.js:L303-L419`).
   - EOD Quant Digest Modal: `GET /api/digest/latest` / `/api/digest/{id}` (`app.py:L1633, L1639`) -> `openDigestModal` (`L960`) -> `renderDigestModal` (`L654-L947`).
   - Gate Funnel Range Filter: `GET /api/gate-funnel?range=...` (`app.py:L1625`) -> `renderGateFunnel` (`L2044-L2127`).
   - Desk Logs Tail: `GET /api/logs?lines=120` (`app.py:L1925`) -> `renderSettingsTab` (`L2455`).

### 2.2 `G_control` (Write / Mutation Path) Topology
| DOM Control (`index.html` / dynamic `dashboard.js`) | JS Handler (`dashboard.js`) | Safety Modal? | In-Flight Lock? | Backend Route (`dashboard/app.py`) | Daemon / Disk Mutation (`daemon.py` / `app.py`) |
| :--- | :--- | :-: | :-: | :--- | :--- |
| `#btnPauseDesk` (`index.html:L354`) | `bindEvents` (`L2675-L2690`) | Yes (`openSafetyModal`) | Modal close | `POST /api/control/halt` (`L1987`) | `daemon.handle_command("set_halted")` (`daemon.py:L2394`) |
| `#btnFlattenAll` (`index.html:L46`), `#btnExitAllDelta` (`L355`) | `bindEvents` (`L2694-L2713`, `L3013-L3024`) | Yes (`openSafetyModal`) | Modal close | `POST /api/control/flatten` (`L1997`) | `daemon.flatten_all_detailed("MANUAL_FLATTEN")` (`daemon.py:L2413`) |
| Dynamic `[data-close-pos]` (`renderLiveTab`) | `bindEvents` (`L2756-L2769`) | Yes (`openSafetyModal`) | Modal close | `POST /api/positions/{id}/close` (`L1979`) | `daemon._close_position(pid, "MANUAL_EXIT")` (`daemon.py:L2416`) |
| `#btnRestartDesk` (`L13`), `#btnTopbarRestart` (`L42`), `#btnFeedAlertRestart` (`L771`) | `promptRestartDesk` (`L2485-L2531`) | Yes (`openSafetyModal`) | `restarting` flag | `POST /api/control/restart` (`L2005`) | `command_handler("restart_desk")` + process exit |
| `#btnToggleDeltaMirror` (`L353`) | `bindEvents` (`L2999-L3011`) | Yes (`openSafetyModal`) | Modal close | `POST /api/mirror/toggle` (`L2031`) | `daemon.handle_command("mirror_toggle")` (`daemon.py:L2489`) |
| `#btnSyncDeltaFunds` (`L352`) | `bindEvents` (`L2991-L2997`) | No | No | `POST /api/mirror/sync-wallet` (`L2041`) | `command_handler("mirror_sync_wallet")` |
| `#btnReconcilePlugins` (`L669`) | `bindEvents` (`L3068-L3075`) | No | No | `POST /api/plugins/reconcile` (`L1746`) | `command_handler("reconcile_plugins")` + direct `fetch("/api/state")` |
| `#btnDigestGenerate` (`L801`) | `generateFreshDigest` (`L985-L1003`) | No | Button text | `POST /api/digest/generate` (`L1646`) | Synchronous EOD digest build & write to `digests_dir` |
| **Dynamic `[data-pause-und]` (11 Lane Cards)** | `bindEvents` (`L2716-L2726`) | **NO (U3)** | **NO (U4)** | `POST /api/instrument/{u}/pause` (`L1873`) | `daemon.handle_command("pause_instrument")` + **bypasses `acceptSnapshot()`** |
| **Dynamic `[data-toggle-strat]` (46 Strategy Pills)** | `bindEvents` (`L2728-L2739`) | **NO (U3)** | **NO (U4)** | `POST /api/strategies/{id}/toggle` (`L1714`) | **Direct unlocked TOML write on disk** + **bypasses `acceptSnapshot()`** |

### 2.3 Set-Difference Orphan Ledger (`E_back \ E_front`, Dead Wire Keys, Dead JS/CSS)
1. **Orphaned Backend Routes (`13` of `33` routes = `39.4%`)**:
   - `GET /api/health` (`L1554-L1569`, `17` LOC — UI orphan; retain only if required by external LaunchAgent/liveness probe)
   - `GET /api/quant-decisions` (`L1576-L1596`, `22` LOC)
   - `GET /api/paper-brain` (`L1599-L1605`, `8` LOC) & `POST /api/paper-brain/toggle` (`L1608-L1613`, `7` LOC)
   - `GET /api/shadow-condors` (`L1616-L1622`, `8` LOC)
   - `GET /api/scorecard` (`L1629-L1630`, `3` LOC)
   - `GET /api/strategies` (`L1710-L1711`, `3` LOC)
   - `GET /api/strategies/{strategy_id}/toml` (`L1753-L1768`, `17` LOC)
   - `POST /api/strategies/{strategy_id}/toml` (`L1771-L1793`, `24` LOC — legacy Workbench raw TOML writer)
   - `POST /api/strategies/{strategy_id}/params` (`L1796-L1859`, `65` LOC — legacy Workbench parameter mutator)
   - `POST /api/strategies/{strategy_id}/freeze` (`L1862-L1870`, `10` LOC — self-unlockable freeze toggle)
   - `POST /api/research/rollback` (`L1950-L1976`, `28` LOC — uncalled rollback route)
   - `POST /api/control/test-paper-trade` (`L2022-L2028`, `8` LOC — synthetic trade injector)
2. **Dead Wire Payload Keys Serialized Every `1.0s` Over SSE (`12` of `41` top-level keys in `_build_snapshot`, `L1394-L1513`)**:
   - `universe`, `intraday_curve`, `orders` (SQLite query `L858` runs every second for `0` `snap.orders` readers), `regime_1h`, `ml_calibration`, `paper_brain`, `market_flow`, `desk_backup`, `shadow_condors`, `thesis_arbitrator_enabled`, `staged_trade_manager_enabled`, `research` (SQLite queries `tuning_runs` `L860`, `research_graveyard` `L861`, `challengers` `L1354-L1371`, and `snapshots_dir.glob("*.toml")` `L1480` all execute on every `1.0s` SSE tick for `0` `snap.research` readers).
3. **Dead Frontend Renderer & Dead CSS**:
   - `dashboard/static/charts.js:drawIntradayPnlCurve` (`L73-L214`, `142` LOC = `33.9%` of `charts.js`) has `0` callers anywhere in `dashboard.js` or `index.html`.
   - `dashboard/static/dashboard.css`: `32` dead CSS classes (`~213` LOC) left over from deleted Workbench (`wb-*`), Head-to-Head (`h2h-*`), Strategy Drilldown (`strategy-drilldown`), and legacy grid/strip layouts (`block-strip*`, `radar-grid-3`, `lane-grid-3`, `perf-strat-grid-2x2`, `hero-chart-wrap`).
4. **Redundant Transport Collisions**:
   - `GET /api/state` (`app.py:L1572`) is manually fetched immediately after `POST` mutations at `dashboard.js:L2723`, `L2736`, and `L3072` while `/api/stream` SSE is actively pushing the exact same `_build_snapshot()` payload every `1.0s` — AND those three call sites bypass `acceptSnapshot()` monotonicity checks.

### 2.4 Multi-Source Formula Collisions (`M_front` vs `M_back`)
| Conceptual Metric | Backend Authority (`M_back`) | Competing Frontend / Secondary Formula (`M_front` / `M_back_2`) | Drift / Failure Mechanism |
| :--- | :--- | :--- | :--- |
| **Overall Net P&L & Trade Count** | `dashboard/app.py:L865` (`SELECT COUNT(*), SUM(net_pnl) FROM trades` — unbounded) | `dashboard/app.py:L857` (`LIMIT 500`) -> `dashboard.js:renderTradesTab:L1680-L1685` & `L1707-L1716` (`filtered.reduce(...)`) | Silent truncation at `501+` trades; `"Overall"` Trade Tab KPI & Underlying Matrix drift from Live Tab `Settled P&L` |
| **Edge Explorer (PF, Expectancy, Share %, Avg Slip)** | `dashboard/app.py:_finalize_slice_metrics` (`L265-L282`) | `dashboard.js:renderAnalyticsTab` (`L2330-L2358`, re-buckets `snap.trades` when `edgeInstrument !== "ALL"`) | Duplicate PF formula with hardcoded sentinel `99`, UTC hour bucketing in JS `Date`, and `LIMIT 500` truncation |
| **Trade Charges / Indian GST Split** | `execution/*` fee/GST calculator stored in `trades.charges` | `dashboard.js:openTradeDrawer:L243` (`const baseFee = totalChg / 1.18`) | Hardcoded `18%` GST divisor in JS; breaks on any tax/fee schedule change or zero-GST component |
| **Position Notional & Margin Fallback** | `dashboard/app.py:_enrich_position_metrics` (`L166-L262`) | `dashboard.js:renderLiveTab:L1560-L1562` (`entry_price * qty * contract_value * (fx \|\| 85)`) | Hardcoded `fx = 85` fallback in JS diverges from live USD/INR rate (`live_fx`) |
| **Trailing-Lock Floor & Price Rail Geometry** | `execution/*` exit/trailing stop manager | `dashboard.js:buildPriceRail:L358-L447` (`plannedFloor = Math.max(0, Math.round(diff * unitInr))`) | Client-side gross PnL floor estimation ignores exit fees, GST, funding, and slippage |
| **Desk Win/Loss Streak** | `daemon.py` streak-lock tracker (`scanner[].status === "STREAK_LOCK"`) | `dashboard.js:renderLiveTab:L1268-L1287` (sorts `snap.trades` filtered on `t.position_net_inr != null`) | Diverges when multi-leg/partial fills or >500 trades occur; filters on `position_net_inr` while Trade Tab sums `net_pnl` |
| **Per-Underlying Live R-Multiple & Open PnL** | `dashboard/app.py:_enrich_position_metrics` (`L166-L262`) | `dashboard.js:renderLiveTab:L1429-L1436` (`openPnl / totalRisk` fallback to unweighted mean of `r_multiple`) | Dual denominator branch in JS produces non-canonical portfolio R when any position lacks `initial_risk_inr` |
| **Risk / Margin Thresholds & Loss Buffer** | `config.py` & `core/risk_gate.py` | `dashboard.js:checkChimeTriggers:L1111-L1112` & `renderLiveTab:L1221, L1243-L1258` (`50000`, `5000`, `utilPct >= 70`) | Hardcoded capital (`50000`) and daily SL (`5000`) fallbacks + alert thresholds duplicated in JS |

---

## Section 3: Formal Authority Falsification & Deterministic 4-Partition Triage Ledger

Every node in `G_render`, `G_control`, `C_ui`, and `M_front` is assigned to exactly one mutually exclusive partition (`A`, `B`, `C`, or `D`) based on formal falsification of invariants **`U1`** (Dumb-Glass / Zero Client Math), **`U2`** (Single-Canonical-Render / Zero Metric Drift), **`U3`** (Mutation Safety & Anti-Overfitting Gate), and **`U4`** (Optimistic/Stale UI Prevention).

### PARTITION A — Authoritative Real-Time & Emergency Surface (Retain & Harden) (`9` Units)
| ID | Surface / Endpoint / Control | Exact Source Trace | Rationale & Required Hardening (`U4`) |
| :--- | :--- | :--- | :--- |
| **A-01** | Primary SSE State Stream | `dashboard/app.py:api_stream:L2048-L2061` -> `dashboard.js:init:L3112-L3151` | Retain as sole push transport. **Harden (`U4`)**: Offload `_build_snapshot()` off the shared `workers=1` asyncio event loop into a single shared background cache (1 snapshot/sec fanned out to all SSE clients instead of N redundant SQLite scans/sec) and emit a monotonic `snapshot_seq: int` alongside `boot_id`. |
| **A-02** | Boot & CSRF Token Handshake | `dashboard/app.py:api_boot:L1546-L1551` -> `dashboard.js:L165, L2514` | Retain for CSRF refresh and post-restart `boot_id` verification. |
| **A-03** | Emergency Desk Halt / Resume | `#btnPauseDesk` (`index.html:L354`) -> `dashboard.js:L2675-L2690` -> `POST /api/control/halt` (`app.py:L1987-L1994`) -> `daemon.py:L2394` | Retain behind `openSafetyModal`. **Harden (`U4`)**: Return `503` instead of phantom `200 OK {"status":"ok"}` (`app.py:L1994`) when `command_handler is None`; disable confirm button while request is in flight. |
| **A-04** | Emergency Flatten All Positions | `#btnFlattenAll` (`index.html:L46`), `#btnExitAllDelta` (`L355`) -> `dashboard.js:L2694-L2713, L3013-L3024` -> `POST /api/control/flatten` (`app.py:L1997-L2002`) -> `daemon.py:L2413` | Retain behind `openSafetyModal`. **Harden (`U4`)**: Return `503` if `command_handler is None` (`app.py:L2002`) and reconcile strictly via next SSE `snapshot_seq`. |
| **A-05** | Single-Position Emergency Close | `[data-close-pos]` -> `dashboard.js:L2756-L2769` -> `POST /api/positions/{id}/close` (`app.py:L1979-L1984`) -> `daemon.py:L2416` | Retain behind `openSafetyModal`. **Harden (`U4`)**: Disable target row button until SSE confirms position removal; return `503` if `command_handler is None`. |
| **A-06** | Controlled Desk Restart | `#btnRestartDesk` (`L13`), `#btnTopbarRestart` (`L42`), `#btnFeedAlertRestart` (`L771`) -> `dashboard.js:promptRestartDesk:L2485-L2531` -> `POST /api/control/restart` (`app.py:L2005-L2019`) | Retain with `openSafetyModal` and `boot_id` polling recovery (`L2514`). |
| **A-07** | Mirror Live-Execution Toggle & Wallet Sync | `#btnToggleDeltaMirror` (`L353`), `#btnSyncDeltaFunds` (`L352`) -> `dashboard.js:L2991-L3011` -> `POST /api/mirror/toggle` (`L2031`), `POST /api/mirror/sync-wallet` (`L2041`) | Retain. **Harden (`U4`)**: Add in-flight button disable on `#btnSyncDeltaFunds` and fail closed (`503`) when `command_handler is None` (`app.py:L2038`). |
| **A-08** | Read-Only Forensics & Audit Surfaces | `GET /api/trade/{trade_id}` (`L1887`), `GET /api/trades.csv` (`L1671`), `GET /api/logs` (`L1925`), `GET /api/gate-funnel` (`L1625`), `GET /api/digest/latest` (`L1633`), `GET /api/digest/{id}` (`L1639`), `POST /api/digest/generate` (`L1646`) | Retain read-only audit/export views; move `POST /api/digest/generate` execution to `asyncio.to_thread()` so it cannot stall the `workers=1` event loop. |
| **A-09** | Canvas Renderers (Active Only) | `charts.js:drawSparkline:L216-L301` (`dashboard.js:L1537`), `charts.js:drawTradeForensics:L303-L419` (`dashboard.js:L265`) | Retain pure 2D canvas projection (`O(n)` pixel mapping) once price-path inputs are pre-validated server-side. |

---

### PARTITION B — Backend SSOT Migration (Violates `U1` or `U2`) (`11` Units)

| ID | Violated Invariant | Frontend Offender (`file:func:lines`) | Concrete `S_0 -> S_drift` Falsification Trace | Canonical Backend Wire Key to Add / Use | Exact Frontend Lines to Delete |
| :--- | :-: | :--- | :--- | :--- | :--- |
| **B-01** | `U1`, `U2` | `dashboard.js:renderTradesTab:L1680-L1716` (`filtered.reduce(...)`, per-underlying & per-strategy re-aggregation) | **`S_0`**: SQLite `trades` has `501` closed paper trades; trade #1 has `net_pnl = +₹1,200`. **`S_1`**: `_build_snapshot` (`app.py:L865`) computes `cum_pnl` over all `501` rows, while `L857` truncates `snap.trades` to `LIMIT 500`. **`S_drift`**: Live Tab `Settled P&L` includes trade #1 (`+₹1,200`), while Trade Tab `"Overall"` KPI card & Underlying Matrix (`L1680, L1708`) silently drop trade #1 — **₹1,200 divergence on the same `"Overall"` metric**. | `GET /api/trades/summary?range=&group=&type=&qview=&underlying=&strategy=&book=` (SQLite `SUM/COUNT/AVG` over full table, no `LIMIT 500`) + `attribution.by_underlying` computed via SQLite `GROUP BY` | `dashboard.js:L1680-L1685`, `L1700-L1719`, `L1744-L1745`, `L1804-L1805` (~38 LOC) |
| **B-02** | `U1`, `U2` | `dashboard.js:renderAnalyticsTab:L2326-L2365` (Edge Explorer client re-bucketing by `type`, `exit`, `hour` + PF/Expectancy/Slippage) | **`S_0`**: User selects `edgeInstrument = "BTC"` and `edgeDim = "by_hour"`. **`S_1`**: `dashboard.js:L2330-L2358` re-buckets `snap.trades` (`LIMIT 500`), runs JS `new Date(closed_ts_ms).getUTCHours()`, and computes `profit_factor = b.gl > 0 ? b.gw / b.gl : (b.gw > 0 ? 99 : 0)`. **`S_drift`**: Drops all BTC trades older than the global 500-trade window and duplicates `app.py:_finalize_slice_metrics:L265-L282` in JS. | `GET /api/analytics/edge?dim={dim}&underlying={u}` backed by SQLite `GROUP BY` + single `_finalize_slice_metrics()` | `dashboard.js:L2326-L2360` (35 LOC) |
| **B-03** | `U1` | `dashboard.js:buildPriceRail:L358-L447` (trailing-lock floor & rail geometry arithmetic) | **`S_0`**: Open futures position with trailing stop armed above entry. **`S_1`**: `buildPriceRail` (`L410`) computes `plannedFloor = Math.max(0, Math.round(diff * unitInr))` in JS without exit brokerage, 18% GST, accrued funding, or L2 slippage. **`S_drift`**: Displays a positive `"locked profit"` floor on glass that turns negative net of charges upon actual stop fill. | `positions[].price_rail: { sl_pct, entry_pct, lock_pct, mark_pct, target_pct, lock_net_floor_inr, state_badge }` computed inside `app.py:_enrich_position_metrics` (`L166-L262`) | `dashboard.js:L376-L420` (~45 LOC) |
| **B-04** | `U1` | `dashboard.js:openTradeDrawer:L243` (`const baseFee = totalChg / 1.18`) | **`S_0`**: Broker updates GST rate or trade includes a non-GST funding/regulatory fee line item. **`S_1`**: `openTradeDrawer` (`L243`) divides `trade.charges` by hardcoded `1.18` in JS. **`S_drift`**: Fabricates an inaccurate base fee vs GST split on glass that contradicts broker tax invoices. | `trade.base_fee_inr` and `trade.gst_inr` persisted/returned by `GET /api/trade/{trade_id}` (`app.py:L1887`) | `dashboard.js:L242-L245` (4 LOC) |
| **B-05** | `U1`, `U2` | `dashboard.js:renderLiveTab:L1268-L1301` (client-side Desk Win/Loss Streak calculation) | **`S_0`**: Last 2 closes are partial scale-outs (`position_net_inr == null`) followed by a loss. **`S_1`**: `L1268` filters `snap.trades` on `t.position_net_inr != null` and re-sorts in JS. **`S_drift`**: Desk Pulse banner shows a different streak count/direction than `daemon.py`'s `STREAK_LOCK` state machine. | `kpis.desk_streak: { type, count, label, tone, last_closed_ts_ms, streak_lock_count }` computed from `daemon.py` canonical streak engine | `dashboard.js:L1268-L1301` (34 LOC) |
| **B-06** | `U1`, `U2` | `dashboard.js:renderLiveTab:L1137-L1258` & `checkChimeTriggers:L1111-L1112` (capital return %, usable %, day WR %, loss buffer %, alert thresholds) | **`S_0`**: `config.py` capital pool or daily SL changes from `₹50,000` / `₹5,000` or warning threshold changes from `70%`. **`S_1`**: JS falls back to hardcoded `50000` (`L1137, L807, L1966`) and `5000` (`L1111`) and evaluates `utilPct >= 70` (`L1221`) locally. **`S_drift`**: Alert banners and audio chimes fire at wrong percentages vs backend `RiskGate`. | `risk.return_pct`, `risk.usable_pct`, `risk.daily_sl_used_pct`, `risk.daily_sl_remaining_inr`, `risk.meter_pct`, `risk.margin_alert: { level, message }`, `kpis.day_win_rate_pct` | `dashboard.js:L1111-L1112`, `L1137-L1159`, `L1214-L1258` (~55 LOC) |
| **B-07** | `U1`, `U2` | `dashboard.js:renderLiveTab:L1378-L1436` (per-underlying total net, win rate, open PnL, portfolio R-multiple) | **`S_0`**: Underlying has 2 open positions, 1 missing `initial_risk_inr`. **`S_1`**: `L1430-L1436` switches between `openPnl / totalRisk` and unweighted mean of `r_multiple`. **`S_drift`**: Non-canonical R-multiple on Lane Card disagrees with Open Positions table & RiskGate exposure. | `attribution.by_underlying[].{ total_net_inr, losses, win_rate_pct, open_pnl_inr, portfolio_r_multiple }` | `dashboard.js:L1378-L1381`, `L1429-L1436` (~16 LOC) |
| **B-08** | `U1` | `dashboard.js:renderLiveTab:L1560-L1562` (fallback notional & margin with hardcoded `fx \|\| 85`) | **`S_0`**: Live USD/INR is `89.40`, and a position payload omits `notional_inr` or `margin_used_inr`. **`S_1`**: JS computes `entry_price * qty * contract_value * 85`. **`S_drift`**: Understates INR notional and margin by `~5%` on glass. | Guarantee non-null `notional_inr` & `margin_used_inr` from `app.py:_enrich_position_metrics` (`L166-L262`) and delete JS fallback math | `dashboard.js:L1560-L1562` (3 LOC) |
| **B-09** | `U1` | `dashboard.js:renderLiveTab:L1609, L1621` (L2 orderbook `bidPct` & `basis_bps >= 10` warning threshold) | **`S_0`**: Backend adjusts basis crowding threshold per asset class (e.g., `15 bps` for RWA vs `10 bps` for Crypto). **`S_1`**: JS hardcodes `Math.abs(basis_bps) >= 10` (`L1621`) and computes `bidPct` (`L1609`). **`S_drift`**: False-positive amber warnings on glass. | `market[u].bid_depth_pct`, `market[u].basis_tone` | `dashboard.js:L1609`, `L1621` (2 LOC) |
| **B-10** | `U1` | `dashboard.js:renderMirrorTab:L1966, L1998` (`bal / Math.max(1, pool)` with hardcoded `50000`) | **`S_0`**: Paper rolling pool != `50000` and `risk.rolling_capital` is transient `0`. **`S_1`**: JS divides Delta wallet balance by hardcoded `50000`. **`S_drift`**: Displays misleading mirror scale multiplier. | `mirror.scale_ratio_label` computed in `app.py:_build_snapshot` | `dashboard.js:L1966, L1998` (2 LOC) |
| **B-11** | `U1` | `dashboard.js:renderAnalyticsTab:L2166-L2178, L2264, L2272-L2292` & `renderGateFunnel:L2054-L2078` & `renderPaperResearch:L2139` | **`S_0`**: Multiple charts/tables independently sort `instrument_diagnostics`, count status buckets, compute daily calendar win rates, and normalize bar widths. **`S_drift`**: Status counts and sort priorities live in JS instead of backend analytics serializer. | Pre-sorted `attribution.instrument_diagnostics` + `diagnostics_summary_counts`, `daily_calendar[].win_rate_pct`, `gate_funnel.by_underlying[].pass_pct` | `dashboard.js:L2054-L2078`, `L2139`, `L2166-L2178`, `L2264`, `L2272-L2292` (~38 LOC) |

---

### PARTITION C — Cognitive Consolidation & Mutation Lockouts (Violates `U2` or `U3`) (`5` Units)

| ID | Violated Invariant | Surface / Route (`file:lines`) | Concrete Failure / Overfitting Risk (`S_0 -> S_fail`) | Required Control-Theory Fix |
| :--- | :-: | :--- | :--- | :--- |
| **C-01** | `U3`, `U4` | **One-Click Strategy Enable/Disable on Live Lane Cards**: `[data-toggle-strat]` (`dashboard.js:L2728-L2739`) -> `POST /api/strategies/{id}/toggle` (`app.py:L1714-L1743`) | **`S_0`**: Operator accidentally clicks a strategy pill on a Live lane card (or impulsively disables a strategy after 1 losing trade during live session). **`S_1`**: Fires `POST /api/strategies/{id}/toggle` with **ZERO `openSafetyModal`**, **ZERO in-flight button lock**, **ZERO `asyncio.Lock` around `.toml` disk write**, and **ZERO statistical/cooldown gate**. **`S_fail`**: Live `.toml` manifest mutated on disk mid-session without confirmation; double-click triggers concurrent read-modify-write race on the TOML file. | Move strategy toggling out of high-frequency Live Lane Cards into a governed **Strategy Governance** drawer/panel; require `openSafetyModal` showing open-position count + 7d sample size (`n < 30` anti-overfitting warning/cooldown lockout); guard disk write with per-strategy `asyncio.Lock`. |
| **C-02** | `U3`, `U4` | **One-Click Instrument Pause/Resume on Live Lane Cards**: `[data-pause-und]` (`dashboard.js:L2716-L2726`) -> `POST /api/instrument/{u}/pause` (`app.py:L1873-L1884`) | **`S_0`**: Underlying has active open positions. **`S_1`**: Single click on lane card fires `POST /api/instrument/{u}/pause` with **ZERO confirmation modal**, **ZERO in-flight button disable**, and **bypasses `acceptSnapshot()`** (`L2723-L2724`). **`S_fail`**: Unintended entry pause/resume plus ABA stale-UI flicker when an older SSE frame arrives right after `/api/state`. | Require `openSafetyModal` when resuming or pausing an underlying with active open positions; disable button until next SSE `snapshot_seq` confirms state; delete direct `fetch("/api/state")` (`L2723`). |
| **C-03** | `U4` | **Uncoordinated Post-Mutation `/api/state` Fetches Bypassing `acceptSnapshot()`**: `dashboard.js:L2723-L2724`, `L2736-L2737`, `L3072-L3073` | **`S_0`**: User clicks Pause, Toggle Strategy, or Reconcile Plugins. **`S_1`**: Handler calls `fetch("/api/state")` and passes raw JSON straight to `render(snap)` bypassing `init():acceptSnapshot()` (`L3112-L3117`). **`S_fail`**: An in-flight SSE event from `50ms` earlier overwrites the newly rendered state, or vice versa, causing phantom toggle flip-flops on glass. | Delete all 3 post-mutation `fetch("/api/state")` calls; route all state updates through a single monotonic `acceptSnapshot(snap)` keyed on `snapshot_seq` pushed via `/api/stream` (and trigger an immediate SSE broadcast from backend after mutations). |
| **C-04** | `U3` | **Ungated Reconcile Plugins Action**: `#btnReconcilePlugins` (`index.html:L669`) -> `dashboard.js:L3068-L3075` -> `POST /api/plugins/reconcile` (`app.py:L1746-L1750`) | **`S_0`**: User clicks Reconcile Plugins twice rapidly while strategies are scanning. **`S_fail`**: No in-flight disable or backend lock; concurrent hot-reloads race against strategy execution ticks. | Add in-flight button lock, server-side `asyncio.Lock`, and return a structured diff summary (`added`, `removed`, `reloaded`). |
| **C-05** | `U2` | **Redundant Client-Side `localStorage` Saved Views + Hardcoded Static Filter Counts**: `index.html:L163-L170, L264-L266, L310` (`All (11)`, `Crypto (8)`, `Metals & RWA (3)`, `Shadow (35S)`) & `dashboard.js:L2915-L2947` | **`S_0`**: Cartridge or instrument universe changes (e.g., 35 shadow -> 7 shadow or 12 instruments). **`S_drift`**: Static HTML button labels (`Shadow (35S)`, `All (11)`) hardcode stale counts on glass directly contradicting live backend `strategies.length`. | Populate all filter pill counts dynamically from backend `snap.kpis.universe_counts` (zero hardcoded numbers in `index.html`). |

---

### PARTITION D — Dead Surface & Autonomous Plumbing Prune (`6` Units)

| ID | Category | Exact Dead Code / Route / Key Trace | Verification Proof | Exact Action & LOC Saved |
| :--- | :--- | :--- | :--- | :--- |
| **D-01** | **Orphaned Backend Routes (`12` Removable + `1` External Check)** | `dashboard/app.py`: `api_quant_decisions` (`L1576-L1596`), `api_paper_brain` (`L1599-L1605`), `api_paper_brain_toggle` (`L1608-L1613`), `api_shadow_condors` (`L1616-L1622`), `api_scorecard` (`L1629-L1630`), `api_strategies` (`L1710-L1711`), `api_get_strategy_toml` (`L1753-L1768`), `api_save_strategy_toml` (`L1771-L1793`), `api_update_strategy_params` (`L1796-L1859`), `api_toggle_freeze` (`L1862-L1870`), `api_research_rollback` (`L1950-L1976`), `api_test_paper_trade` (`L2022-L2028`). *(Note: `GET /api/health` `L1554-L1569` has `0` UI callers — keep ONLY if used by LaunchAgent/external probe.)* | AST + regex cross-reference across 100% of `dashboard.js`, `charts.js`, and `index.html` confirms **`0` frontend callers**. Includes 6 unguarded/dangerous legacy mutation endpoints (`toml`, `params`, `freeze`, `rollback`, `paper-brain/toggle`, `test-paper-trade`). | **Delete all 12 dead routes** (`-203` LOC in `dashboard/app.py`) + `_save_frozen_strategies` (`-2` LOC). |
| **D-02** | **Dead Wire Payload Keys & Redundant Per-Second SQLite/Disk Queries (`12` Keys)** | `dashboard/app.py:_build_snapshot`: `orders` (`L858, L1447`), `tuning_runs` (`L860, L1477`), `graveyard` (`L861, L1478`), `challengers` (`L1354-L1371, L1479`), `snapshots_dir.glob("*.toml")` (`L1480`), `intraday_curve` (`L945, L993, L1143-L1144, L1449`), `universe` (`L1433-L1437`), `regime_1h` (`L1409`), `ml_calibration` (`L1469`), `paper_brain` (`L1470`), `market_flow` (`L1471`), `desk_backup` (`L1472`), `shadow_condors` (`L1473`), `thesis_arbitrator_enabled` (`L1474`), `staged_trade_manager_enabled` (`L1475`) | Exact `snap.<key>` reference audit proves **`0` frontend reads** for all 12 keys. Yet `_build_snapshot()` executes 3 extra SQLite queries + 1 filesystem glob + JSON serialization for them on every `1.0s` SSE tick! | **Prune all 12 dead keys & their builders** from `_build_snapshot()` (`-55` LOC in `dashboard/app.py`; eliminates 3 SQLite queries + disk glob per SSE tick). |
| **D-03** | **Dead Canvas Renderer (`33.9%` of `charts.js`)** | `dashboard/static/charts.js:drawIntradayPnlCurve:L73-L214` | `grep` across `dashboard.js` & `index.html` confirms **`0` callers** (`DeskCharts.drawIntradayPnlCurve` is never invoked). | **Delete `drawIntradayPnlCurve`** (`-142` LOC in `dashboard/static/charts.js`). |
| **D-04** | **Dead Legacy CSS Selectors (`32` Classes)** | `dashboard/static/dashboard.css`: `.wb-bounds`, `.wb-diff-box`, `.wb-diff-row`, `.wb-field`, `.wb-fields-grid`, `.wb-input`, `.h2h-card`, `.h2h-grid`, `.h2h-head`, `.h2h-table`, `.strategy-drilldown`, `.hero-chart-wrap`, `.block-pills`, `.block-strip*`, `.radar-grid-3`, `.lane-grid-3`, `.perf-strat-grid-2x2`, `.perf-index-col`, `.perf-index-columns`, `.kpi-grid`, `.kv-sub`, `.inst-label`, `.seg-count`, `.strat-alert-tag`, `.strat-state`, `.table-group-row`, `.cmd-group-lbl`, `.diag-card-title`, `.radar-opt-exp`, `.radar-opt-strike` | Exhaustive class token scan across `index.html`, `dashboard.js`, and `charts.js` confirms **`0` DOM or template references**. | **Prune all 32 dead CSS rule blocks** (`~-213` LOC in `dashboard/static/dashboard.css`). |
| **D-05** | **Redundant Post-Mutation REST Polling** | `dashboard.js:L2723-L2724`, `L2736-L2737`, `L3072-L3073` (`fetch("/api/state")` inside mutation click handlers) | Duplicates active `EventSource("/api/stream")` push channel while bypassing `acceptSnapshot()`. | **Delete all 3 redundant `fetch("/api/state")` calls** (`-6` LOC in `dashboard.js`). Retain `/api/state` solely for initial boot (`L3119`) and >10s SSE stall recovery (`L3157`). |
| **D-06** | **Redundant Static HTML Hardcoded Labels** | `index.html:L163-L170, L264-L266, L310` (static counts like `Shadow (35S)`) | Hardcoded numeric labels drift from live cartridge registry. | Replace static numeric suffixes with empty `<span>` targets hydrated from backend snapshot (`-0` net LOC, eliminates `U2` drift). |

---

## Section 4: Canonical Wire Schema, Control-Surface State Machine, 4-Stage Refactor Plan & Completeness Proof

### 4.1 Canonical Backend-Authoritative Wire Schema (`v2` SSE Snapshot)
Every view reads strictly from pre-computed backend keys emitted by a single shared background snapshot broadcaster (`1.0s` cadence + immediate push on mutation) carrying a monotonic `snapshot_seq`:

```json
{
  "schema_version": 2,
  "boot_id": "string",
  "snapshot_seq": 10421,
  "ts_ms": 1797417600000,
  "utc_iso": "HH:MM:SS UTC",
  "ist_iso": "HH:MM:SS IST",
  "utc_day": "YYYY-MM-DD",
  "code_changed": false,
  "changed_files": [],
  "feed": { "connected": true, "last_data_ts_ms": 0, "stale_sec": 0, "reconnect_count": 0 },
  "risk": {
    "halted": false,
    "initial_capital": 50000.0,
    "rolling_capital": 50000.0,
    "usable_capital": 40000.0,
    "usable_pct": 80.0,
    "return_pct": 0.0,
    "used_margin": 0.0,
    "idle_margin": 40000.0,
    "margin_util_pct": 0.0,
    "margin_alert": { "level": "ok", "message": "" },
    "daily_loss_limit_inr": 5000.0,
    "daily_total_pnl": 0.0,
    "daily_sl_used_pct": 0.0,
    "daily_sl_remaining_inr": 5000.0,
    "open_risk_inr": 0.0,
    "open_risk_pct": 0.0,
    "meter_pct": 0.0
  },
  "kpis": {
    "total_trades_all_time": 0,
    "cumulative_net_pnl_inr": 0.0,
    "day_wins": 0, "day_losses": 0, "day_win_rate_pct": 0.0, "day_max_dd": 0.0,
    "day_by_type": { "FUTURES": {}, "OPTIONS": {} },
    "desk_streak": { "type": "FLAT", "count": 0, "label": "Even (0)", "tone": "muted", "last_closed_ts_ms": 0, "streak_lock_count": 0 },
    "universe_counts": { "total": 11, "crypto": 8, "rwa": 3, "paper_strats": 39, "shadow_strats": 7 }
  },
  "positions": [
    {
      "position_id": "...", "notional_inr": 0.0, "margin_used_inr": 0.0,
      "price_rail": { "sl_pct": 2, "entry_pct": 30, "lock_pct": 45, "mark_pct": 62, "target_pct": 98, "lock_net_floor_inr": 0.0, "state_badge": "ARMED" }
    }
  ],
  "attribution": {
    "by_underlying": [{ "underlying": "BTC", "total_net_inr": 0.0, "wins": 0, "losses": 0, "win_rate_pct": 0.0, "open_pnl_inr": 0.0, "portfolio_r_multiple": 0.0 }],
    "diagnostics_summary_counts": { "WORKING": 0, "HARMING": 0, "WATCH": 0, "BLOCKED": 0, "IDLE": 0 }
  }
}
```
*Note: Full historical slicing for Trade Tab & Analytics Edge Explorer moves to dedicated SQLite-backed read endpoints (`GET /api/trades/summary`, `GET /api/analytics/edge`) so `snap.trades` is strictly a paginated row feed and never an aggregation source.*

### 4.2 Operator Control-Surface State Machine (`U3` & `U4` Compliant)
- **Tier 1 — High-Frequency Emergency Overrides (1-Step `openSafetyModal` + Immediate Execution)**:
  - `Halt/Resume Desk` (`POST /api/control/halt`), `Flatten All` (`POST /api/control/flatten`), `Close Single Position` (`POST /api/positions/{id}/close`), `Restart Desk` (`POST /api/control/restart`), `Toggle Mirror` (`POST /api/mirror/toggle`).
  - State transitions: `IDLE -> MODAL_OPEN -> IN_FLIGHT (button disabled, spinner) -> AWAITING_SSE_SEQ (wait for snapshot_seq > pre_seq) -> RECONCILED | ERROR_ROLLBACK`.
- **Tier 2 — Governed Structural Mutations (Locked Behind Modal + Anti-Overfitting Gate + `asyncio.Lock`)**:
  - `Toggle Strategy` (`POST /api/strategies/{id}/toggle`), `Pause/Resume Instrument` (`POST /api/instrument/{u}/pause`), `Reconcile Plugins` (`POST /api/plugins/reconcile`).
  - Gate checks before commit: (1) Open positions on target strategy/underlying displayed in modal; (2) For strategy toggle, surface closed-trade sample count (`n`) and enforce explicit acknowledgement if `n < 30` (preventing emotional overfitting on small samples); (3) Server acquires per-resource `asyncio.Lock` and fails closed (`503`) if `command_handler is None`.
- **Tier 3 — Deleted Legacy / Autonomous Endpoints (Zero UI Exposure)**:
  - Raw TOML editing, live parameter tweaking, self-unlockable freeze, uncalled rollback, and synthetic paper-trade injection are permanently deleted from HTTP surface (`D-01`); structural parameter changes occur strictly via offline version-controlled research workflows.

### 4.3 Dependency-Ordered 4-Stage Refactor Plan & Projected LOC Reduction

| Stage | Scope & Dependency Order | Regression Verification Assertions |
| :--- | :--- | :--- |
| **Stage 1: Dead Surface & Wire Prune (`D-01`..`D-05`)** | Delete 12 orphan routes (`app.py`), prune 12 dead wire keys + 3 redundant SQLite queries & disk glob from `_build_snapshot()`, delete `charts.js:drawIntradayPnlCurve`, prune 32 dead CSS classes (`dashboard.css`). | `pytest` route inventory test confirms `E_back \ E_front == {"/api/health"}`; SSE payload size drops by >35%; zero console errors across all 5 tabs. |
| **Stage 2: Event-Loop Decoupling & Monotonic SSE (`A-01`, `C-03`, `D-05`)** | Move `_build_snapshot()` to a single shared `1.0s` background producer (`asyncio.to_thread`) emitting monotonic `snapshot_seq`; fail closed (`503`) when `command_handler is None`; delete 3 post-mutation `fetch("/api/state")` calls in `dashboard.js` and enforce `acceptSnapshot()` monotonicity. | Load test with 5 concurrent SSE clients shows 1 SQLite snapshot/sec (not 5/sec); synthetic out-of-order `snapshot_seq` frames are dropped by `acceptSnapshot()`. |
| **Stage 3: Backend SSOT Migration (`B-01`..`B-11`)** | Add SQLite-backed `GET /api/trades/summary` & `GET /api/analytics/edge`; emit `price_rail`, `base_fee_inr`/`gst_inr`, `desk_streak`, `risk.*_pct`, `margin_alert`, `portfolio_r_multiple`, and `universe_counts` in `_build_snapshot()`; delete all 11 client-side math/aggregation blocks from `dashboard.js`. | Seed SQLite with `550` trades -> assert Live Tab `Settled P&L` === Trade Tab `"Overall"` Net P&L === Analytics Edge Explorer total to `₹0.01`; grep `dashboard.js` for `/ 1.18`, `\|\| 85`, `profit_factor:`, `.reduce(` financial sums returns `0` hits. |
| **Stage 4: Mutation Safety & Anti-Overfitting Lockouts (`C-01`, `C-02`, `C-04`, `C-05`)** | Add `openSafetyModal` + open-position & `n < 30` sample-size gates + in-flight button locks to strategy toggle & instrument pause; add `asyncio.Lock` around TOML writes in `api_toggle_strategy`; hydrate all static HTML filter pill counts from `snap.kpis.universe_counts`. | Automated UI/API test verifies double-click on strategy toggle sends exactly 1 POST; concurrent TOML writes serialize cleanly; `423 Locked` respected on frozen cartridges. |

#### Projected LOC Reduction Per File
| File | Current LOC | Removable / Migrated LOC | Projected Post-Refactor LOC | Net Change |
| :--- | ---: | ---: | ---: | ---: |
| `dashboard/app.py` | 2,066 | `-260` (dead routes + dead wire builders) / `+95` (SSOT summary/edge + broadcaster) | ~1,901 | **-165 LOC (-8.0%)** |
| `dashboard/static/dashboard.js` | 3,166 | `-277` (`M_front` math + redundant `/api/state` polls) / `+35` (`U3`/`U4` modal & seq guards) | ~2,924 | **-242 LOC (-7.6%)** |
| `dashboard/static/charts.js` | 419 | `-142` (`drawIntradayPnlCurve` dead code) | ~277 | **-142 LOC (-33.9%)** |
| `dashboard/static/dashboard.css` | 2,549 | `-213` (32 dead legacy CSS rule blocks) | ~2,336 | **-213 LOC (-8.4%)** |
| `dashboard/static/index.html` | 825 | `-0` (replace hardcoded count text with dynamic `<span>` targets) | ~825 | **0 LOC (0.0%)** |
| **Total (Core UI/API Boundary)** | **9,025** | **-892 gross / +130 hardened SSOT** | **~8,263** | **-762 LOC (-8.4%)** |

---

### 4.4 Completeness Proof
| Verification Dimension | Audited Count | Evidence / Coverage Status |
| :--- | ---: | :--- |
| Total In-Scope Workspace Files | `191` (`131 .py`, `56 .toml`, `2 .js`, `1 .html`, `1 .css`) | 100% enumerated; zero excluded files touched or read |
| Backend Routes (`E_back`) | `33` (`dashboard/app.py:L1522-L2061`) | 100% mapped against `E_front` (`20` active, `13` UI orphans: `12` dead + `1` `/api/health`) |
| Frontend Network Callers (`E_front`) | `25` (`dashboard.js` + `1` `index.html` `href`, `0` in `charts.js`) | 100% traced to backend handlers and `acceptSnapshot()` compliance |
| Static HTML Controls (`C_ui`) & DOM IDs | `75` interactive elements / `195` static IDs (`0` broken JS `getElementById`) | 100% cross-checked against `dashboard.js` and `dashboard.css` (`32` dead CSS classes found) |
| Top-Level SSE Wire Keys (`_build_snapshot`) | `41` (`L1394-L1513`) | 100% audited (`29` active, `12` dead wire keys serialized every `1.0s`) |
| Mutually Exclusive Partition Units (`A + B + C + D`) | `31` (`A: 9`, `B: 11`, `C: 5`, `D: 6`) | 100% of verified surfaces, formulas, mutations, and dead code accounted for with zero overlap |
| Workspace Mutation Check | `0` existing files modified | Strict read-only invariant preserved; single deliverable `UI_Authority_Audit_2026-12-16.md` written |
