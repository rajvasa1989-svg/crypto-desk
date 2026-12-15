# Consolidated Master Fix Plan — Delta Exchange India Desk

- **Generated:** `2026-12-16`
- **Sources Merged & Deduplicated:** `Audit_2026-12-15.md` (`17` verified defects) + `Audit by SubQ Savant` (`76` verified defects)
- **Total Unique Issues to Fix:** **`84`** (`77` desk/runtime/dashboard/test issues + `7` offline research script issues; `11` overlapping defects deduplicated cleanly)

## Summary Counts

| Category / Fix Wave | Count | Scope |
| :--- | :---: | :--- |
| **Wave 1 — Immediate Stability, Data Integrity & Security (Active Paper Desk)** | `16` | Engine liveness, Parquet archive loss, `FeatureBridge` collision, WS `all_trades` & stall watchdog, event-loop stalls, HMAC/pickle RCE, dashboard auth/CSRF, insolvency floor, signed risk |
| **Wave 2 — Execution Realism, Feed Hygiene & Strategy Isolation** | `24` | Strategy dispatch isolation, hot-reload warmup/`_engines.py` watch, out-of-order books, REST/WS bar collision, clock skew, pending-signal TTL, cancel-only enforcement, paper fill realism, funding settlement, VDA TDS, volume delta, fail-open guards, `PaperBrain` partial-exit & RWA fee bugs |
| **Wave 3 — Config, Dashboard Accuracy, State Hygiene & Governance** | `26` | Manifest param/exit_plan validation, TOML RMW races & formatting, env-var strictness, `PAPER_LENIENT_MODE` isolation, `LIMIT 500` KPI divergence, FX export (`usd_inr_rate`), SQLite indexes, bounded log tailing, cache eviction, shadow RiskGate & partial-TP, `quant_digest` FX, governor/autotuner wiring, `live_ready` gating |
| **Wave 4 — Live-Mirror Hardening (Mandatory Before Unpausing Real Money)** | `6` | Exit mirroring, post-send `client_order_id` reconciliation, exchange-side SL/TP & dead-man switch, floor lot sizing + margin check, fresh wallet sync gate, partial-fill order state machine |
| **Wave 5 — Broken Offline CLIs, Dead Code & Test Suite Hardening** | `5` | `ParquetReplayEngine` / `PaperExecutionAdapter` API contracts, `replay_brain.py` CLI, `dashboard/ipc.py` cleanup, 3s synchronous TOML parse loop, test-suite realism gaps |
| **Wave 6 — Offline Research Pipeline (`research/*.py`)** | `7` | Walk-forward validation leakage, DSR trial count, options trade array truncation, unused live IV, skipped API chunks, stop gap-fill realism, empty-frame crashes |
| **GRAND TOTAL** | **`84`** | **All verified unique defects across both audits** |

---

## Wave 1 — Immediate Stability, Data Integrity & Security (`16` Issues)

| Fix ID | Orig IDs | Sev | Module(s) | Root Defect & Required Fix |
| :--- | :--- | :---: | :--- | :--- |
| `FIX-01` | `DEFECT-01`, `SubQ #60` | FATAL | `ml_meta_filter.py:165, 608-625` | Hardcoded default HMAC key authenticates `pickle.loads()`. Require `CRYPTO_DESK_ML_HMAC_KEY` with no static fallback (or migrate off pickle to JSON/msgpack). |
| `FIX-02` | `DEFECT-02`, `SubQ #48` | FATAL | `feed/market_recorder.py:66-79, 217-244` | Concurrent flush races on fixed `.parquet.tmp` and `except Exception` overwrites entire daily archive. Add `_io_lock`, unique `mkstemp` paths, and quarantine unreadable files instead of truncating. |
| `FIX-03` | `SubQ #10` | FATAL | `execution/risk_gate.py:93-95, 146-159` | `rolling_capital = max(1_000.0, initial + cumulative)` floors insolvency away and `sync_utc_day()` auto-unhalts at `00:00 UTC`. Add terminal `INSOLVENT` halt requiring manual reset when equity <= 0. |
| `FIX-04` | `SubQ #11` | FATAL | `run_desk.py:110-122`, `strategy/loader.py:457-467` | Unsupervised `engine_task` + unguarded `watch_loop()` lets one transient file error kill the trading engine while Granian stays alive. Wrap `watch_loop()` in `try/except` and add a done-callback on `engine_task` that terminates the process for LaunchAgent restart. |
| `FIX-05` | `DEFECT-04` | CRITICAL | `feed/delta_ws.py:314-341` | `_send_subscriptions()` only subscribes to `("ticker", "ob_l2")` and omits `"all_trades"`, permanently starving `MarketFlow`. Add `"all_trades"` to subscription channels. |
| `FIX-06` | `SubQ #28` | CRITICAL | `feature_bridge.py:55-151`, `daemon.py:648-649` | `FeatureBridge` keys `_micro` and `_closed_bars` by `symbol` instead of `instrument_key`, causing option ticks/1h bars to overwrite perp state and corrupt ML/Chronos features. Key by `instrument_key` (or separate perp/options namespaces). |
| `FIX-07` | `DEFECT-06`, `SubQ #12` | CRITICAL | `dashboard/app.py:1546-2065`, `feed/market_recorder.py:194, 215` | Synchronous SQLite `_build_snapshot()`, disk I/O, Parquet flushes, and 10s blocking HTTP (`api_mirror_sync`) run on the shared Granian event loop. Offload via `asyncio.to_thread()` and cache 1s snapshots. |
| `FIX-08` | `SubQ #13` | CRITICAL | `daemon.py:1898, 2046`, `ml_meta_filter.py:390, 578` | Chronos CPU inference, `PaperBrain.refresh()`, and `MLMetaFilter.save_state()` (pickle + `fsync`) run inline on the trading event loop. Offload inference/refresh/persistence to worker threads. |
| `FIX-09` | `SubQ #08` | CRITICAL | `strategy/plugins/_engines.py:1502-1576` | `OptionsIronCondorStrategy` emits only 1 short leg and `STRATEGY_POSITION_OPEN` blocks the 2nd leg, creating a naked short option. Disable/rename or wire true 4-leg atomic execution. |
| `FIX-10` | `SubQ #09` | CRITICAL | `execution/risk_gate.py:215-231`, `execution/position_book.py:145-151` | Short-option margin uses inconsistent arbitrary 1.0x vs 2.5x multipliers with no SPAN/exposure margin or wing check. Unify margin model and block naked short options without wings. |
| `FIX-11` | `SubQ #07` | CRITICAL | `execution/position_book.py:285-294`, `daemon.py:2291-2313` | Option expiry and assignment are unmodeled (`ltp <= 0` ignored; stale premium closed hours later on time-stop). Add per-contract expiry settlement at intrinsic value and forbid `max_hold_min <= 0` on options. |
| `FIX-12` | `DEFECT-07`, `SubQ #32` | HIGH | `execution/risk_gate.py:217-234` | `position_risk_at_stop_inr()` uses `abs(entry_price - stop_price)`, counting locked-in trailing profit as positive risk. Use signed `max(0.0, (entry - stop) * sign)`. |
| `FIX-13` | `DEFECT-08`, `SubQ #14` | HIGH | `daemon.py:347, 584-598, 686-694, 729` | Cross-thread unsynchronized mutation of `_candles_1h`, `_symbol_to_key`, strategy `ce_key`/`pe_key`, registry, and `BarBuilder`. Guard shared snapshots under `_trade_lock` or mutate only on the event loop. |
| `FIX-14` | `DEFECT-09` | HIGH | `feed/delta_ws.py:355-398` | Stall watchdog resets `last_data_mono` on raw/error/subscription/stale frames. Update `last_data_mono` only after a valid, fresh `tick`, `book`, or `trade_print` passes validation. |
| `FIX-15` | `DEFECT-11`, `SubQ #59` | HIGH | `dashboard/app.py:419, 525-538, 1546-1571` | No auth/Host validation and `csrf_token` exposed on unauthenticated `GET /api/boot` & `/api/health`. Remove `csrf_token` from public GETs, enforce `Host`/`Origin` allowlist, and require auth token when non-loopback. |
| `FIX-16` | `DEFECT-12` | HIGH | `daemon.py:189, 1198, 1357, 1417, 1736` | `_last_entry_candle_ts` is shared across PAPER and SHADOW books without a book discriminator. Key by `(book, strategy_id)`. |

---

## Wave 2 — Execution Realism, Feed Hygiene & Strategy Isolation (`24` Issues)

| Fix ID | Orig IDs | Sev | Module(s) | Root Defect & Required Fix |
| :--- | :--- | :---: | :--- | :--- |
| `FIX-17` | `DEFECT-10a` | HIGH | `daemon.py:697-720` | `_check_funding_settlement()` returns early if `dt.minute != 0`, permanently skipping 8h funding if feed stalls across minute `:00`. Widen catch-up window and track settled slot per position. |
| `FIX-18` | `SubQ #35` | HIGH | `daemon.py:185-186, 697-718, 2228` | Funding slot map is in-memory only (double-charges on restart during `:00`) and reads prior tick's rate before updating `_last_ticks`. Persist settled slot in SQLite and use current tick rate. |
| `FIX-19` | `DEFECT-10b`, `SubQ #24` | HIGH | `daemon.py:194, 1989-2021` | `_pending_signals` has no TTL, executing hours-old signals or rolled/expired option keys. Enforce per-timeframe TTL and drop on option roll. |
| `FIX-20` | `SubQ #25` | HIGH | `daemon.py:2011-2060, 2125-2133` | `_flush_pending_signals()` pops ready signals before ML/execution; any exception drops all ready signals. Process one-by-one with isolated `try/except`. |
| `FIX-21` | `SubQ #18` | HIGH | `core/event_bus.py:59-86`, `daemon.py:2336-2353` | `EventBus` swallows exceptions into an unbounded `handler_errors` list and `on_candle()` advances `_last_candle_ts` before `dispatch_candle()`. Advance watermark only after dispatch and bound/surface errors. |
| `FIX-22` | `SubQ #19` | HIGH | `strategy/base.py:83-114` | `StrategyRegistry.dispatch_tick/candle/book()` has no per-strategy `try/except`; one strategy crash silences all later strategies. Isolate each strategy call. |
| `FIX-23` | `SubQ #26` | HIGH | `daemon.py:2226-2334` | `on_tick()` has no per-stage fault containment; a DB error during MTM aborts `BarBuilder` and pending flushes after `_last_ticks` was mutated. Isolate stages and keep bar building independent of DB failures. |
| `FIX-24` | `SubQ #20` | HIGH | `daemon.py:2371-2372` | `on_book()` unconditionally overwrites `self._books[key]` with out-of-order older snapshots. Reject `book.ts_ms < current.ts_ms`. |
| `FIX-25` | `SubQ #21` | HIGH | `daemon.py:2685-2759` | `rest_poll_loop()` pushes 30s REST funding snapshots through full `on_tick()` / `BarBuilder` while WS is healthy, corrupting volume deltas and OI. Decouple funding/OI refresh from `BarBuilder`. |
| `FIX-26` | `SubQ #22` | HIGH | `feed/delta_ws.py:392-395`, `daemon.py:2703-2705` | Hard local-clock skew guard (`-5000 <= now_ms() - ts_ms < 15000`) drops 100% of ticks if local clock drifts >5s ahead. Estimate exchange clock offset instead of blind drops. |
| `FIX-27` | `SubQ #23` | HIGH | `daemon.py:1234-1235` | `_regime_1h` is checked only for `is None`, never for staleness. Reject regimes older than `N * 3600s`. |
| `FIX-28` | `SubQ #27` | HIGH | `daemon.py:2718-2736` | Exchange `cancel_only` status is displayed in UI telemetry but never blocks entries in `_process_signal()`/`RiskGate`. Enforce entry block on cancel-only symbols and expire stale status. |
| `FIX-29` | `SubQ #15` | HIGH | `strategy/loader.py:357-395` | Failed hot-reload writes `state="ERROR"` with new manifest while keeping old strategy enabled in registry. Unregister/disable old instance or keep displaying old manifest on reload failure. |
| `FIX-30` | `SubQ #16` | HIGH | `strategy/loader.py:370-376`, `strategy/plugins/_engines.py:194` | Hot-reload wipes `_candles` without re-warming, silently benching 4h cartridges for days. Migrate `_candles` or re-warm from `FeatureBridge` on reload. |
| `FIX-31` | `SubQ #17` | HIGH | `dashboard/app.py:146-163`, `strategy/loader.py:221-236` | Edits to `strategy/plugins/_engines.py` are ignored by both mtime restart banner and plugin watcher. Include `strategy/` in `_scan_code_mtimes()`. |
| `FIX-32` | `SubQ #29` | HIGH | `execution/paper_broker.py:74-78` | `sweep_orderbook()` fills unbounded residual size at `prices[-1] * 1.0002` (2 bps). Add realistic impact curve or cap/reject beyond visible depth. |
| `FIX-33` | `SubQ #30` | HIGH | `execution/paper_broker.py:55-57, 89-91` | Missing/stale book falls back to flat 4 bps across all instruments (25–100x undercharge on thin RWA/options). Use per-symbol spread penalty or block. |
| `FIX-34` | `SubQ #31` | HIGH | `execution/paper_broker.py:249-271, 319-345` | Maker orders assume 100% guaranteed fill with zero queue/adverse-selection modeling. Model trade-through/queue fill or use taker for exits. |
| `FIX-35` | `SubQ #33` | HIGH | `daemon.py:462-508` | `qty = max(1, ...)` forces 1 lot even when 1 lot exceeds per-trade risk budget by ~9–10x on options. Return `0` and skip when 1 lot exceeds risk cap. |
| `FIX-36` | `SubQ #34` | HIGH | `execution/position_book.py:140`, `daemon.py:1604` | Missing `ContractSpec` defaults `contract_value = 1.0` (1000x error on BTC perp, 100x on DOGE). Fail closed when `spec is None`. |
| `FIX-37` | `SubQ #38` | HIGH | `feed/delta_ws.py:110-117`, `feed/bar_builder.py:75-78` | `parse_delta_message()` prefers per-trade `size` over cumulative `volume`, breaking `BarBuilder`'s monotonic delta and causing `_volume_surge_ok()` to pass blindly. Use one documented cumulative volume source. |
| `FIX-38` | `SubQ #39` | HIGH | `strategy/plugins/_engines.py:329-356`, `daemon.py:1597, 2645` | Microstructure guards fail open when data is missing, and `_feed_mode` only updates inside `state_snapshot()` (when dashboard polls). Derive feed mode from `DeltaFeed` and fail closed on missing required microstructure. |
| `FIX-39` | `SubQ #42` | HIGH | `execution/paper_brain.py:326-335` | Off-by-one `action` check in `replay_position_profit_lock()` checks prior tick's action against current `qty`, disqualifying every partial-exit position (`clean=False`). Validate using `cur_action`. |
| `FIX-40` | `DEFECT-15` | MEDIUM | `execution/paper_brain.py:263, 717` | `PaperBrain.refresh()` calls `replay_position_profit_lock(..., spec=None)`, charging 5 bps crypto fee on RWA/commodity perps (`XAUT`/`SLVON` 1 bp, `CRUDE` 2 bps). Pass actual instrument `ContractSpec`. |

---

## Wave 3 — Config, Dashboard Accuracy, State Hygiene & Governance (`26` Issues)

| Fix ID | Orig IDs | Sev | Module(s) | Root Defect & Required Fix |
| :--- | :--- | :---: | :--- | :--- |
| `FIX-41` | `SubQ #40` | HIGH | `execution/position_book.py:702-709` | `close_position()` pops in-memory position and returns `None` when SQLite `DELETE` rowcount is `0`, silently erasing exposure with no trade record. Reconcile and alert instead of popping silently. |
| `FIX-42` | `SubQ #41` | HIGH | `daemon.py:1970-1984` | `flatten_all_detailed()` reports `len(main_ids)` instead of actual successful closes and ignores `mirror.close_all_positions()` result. Count verified closes and surface failures. |
| `FIX-43` | `SubQ #44` | HIGH | `daemon.py:1344-1420, 1652-1659` | Shadow book bypasses `RiskGate` (unlimited leverage) and mixes paper-overflow trades with A/B shadow strategies under the same `strategy_id`. Add shadow `RiskGate` and tag overflow provenance separately. |
| `FIX-44` | `SubQ #51` | HIGH | `strategy/loader.py:128-143` | Arbitrary TOML `[params]` overwrite trusted structural bindings (`strategy_id`, `perp_key`, `instrument_type`, `qty`). Strip reserved binding keys before merging `params`. |
| `FIX-45` | `SubQ #52` | HIGH | `strategy/manifest.py:117-157`, `dashboard/app.py:1795-1859` | `exit_plan` fields (`sl_pct`, `target_pct`, `max_hold_min`, `max_spread_bps`) are completely unvalidated and editable via API. Enforce positive finite bounds in `validate_manifest()` and API routes. |
| `FIX-46` | `SubQ #54` | HIGH | `dashboard/app.py`, `execution/autotuner.py`, `execution/governor.py` | Concurrent TOML read-modify-write across dashboard, autotuner, and governor loses edits and drops unknown fields/comments. Acquire `flock` for full RMW cycle and preserve sections. |
| `FIX-47` | `SubQ #57` | HIGH | `config.py:75-99` | Malformed env vars silently fall back to defaults (e.g., typo in daily SL or ML veto flag). Fail fast at startup on invalid env values. |
| `FIX-48` | `SubQ #58` | HIGH | `daemon.py:140-151, 200-203` | `PAPER_LENIENT_MODE=1` disables cluster caps, loss-streak locks, and ML veto on the shared `RiskGate` even if live mirror is armed. Assert `mirror.paused` when lenient mode is active. |
| `FIX-49` | `SubQ #61` | HIGH | `dashboard/app.py:311-317, 1377` | `_compute_session_regime()` calls unguarded `int(pr.get(...))`; one string param in a valid TOML bricks `/api/state` and `/api/stream` with 500s forever. Use safe coercer with default. |
| `FIX-50` | `SubQ #63` | HIGH | `run_governor.py`, `run_research_lab.py` | `DuckDBGovernor` and `PerStrategyAutoTuner` are never invoked in production (CLIs only count rows), leaving governance advisory-only. Wire scheduled execution with audit logging or document explicitly. |
| `FIX-51` | `SubQ #64` | HIGH | `core/quant_decisions.py:314-342, 400-449` | `live_ready` ignores `enabled=False` and `QUARANTINED`/`DRAINING` states, flagging disabled strategies as ready for live promotion. Require `enabled` and active `PAPER`/`CANARY` lifecycle. |
| `FIX-52` | `DEFECT-13a`, `SubQ #62` | MEDIUM | `execution/risk_gate.py:478-497`, `dashboard/app.py:855` | `RiskGate.snapshot()` omits `usd_inr_rate`, forcing dashboard to hardcode `85.0`. Export `usd_inr_rate` in `RiskGate.snapshot()`. |
| `FIX-53` | `DEFECT-13b` | MEDIUM | `dashboard/app.py:453, 857` | `_build_snapshot()` derives win rate, PF, strategy breakdown, and calendar PnL from `LIMIT 500` trades, diverging from full-history `cumulative_realized_pnl`. Compute aggregate KPIs via SQL over all rows. |
| `FIX-54` | `DEFECT-14`, `SubQ #37` | MEDIUM | `execution/position_book.py:42, 658, 779` | `_annual_vda_turnover_inr` resets to `0.0` on restart and 1% VDA TDS is never deducted from cash/capital. Hydrate FY turnover from SQLite `trades` and model TDS impact on capital. |
| `FIX-55` | `DEFECT-16` | MEDIUM | `execution/risk_gate.py:424-425`, `feed/delta_resolver.py:338` | Unguarded `float(raw_sw)` in `RiskGate.evaluate()` and unguarded `int(r["time"])` in `fetch_history_candles()`. Wrap both coercions safely. |
| `FIX-56` | `DEFECT-17` | MEDIUM | `core/quant_digest.py:581` | EOD Quant Digest hardcodes `DEFAULT_USD_INR_RATE` (`85.0`) and unsigned `abs(entry - stop)`. Use signed risk and live FX rate. |
| `FIX-57` | `SubQ #43` | MEDIUM | `daemon.py:1422-1461, 2311-2313` | Shadow `PARTIAL_TP` triggers `_close_shadow_position()` closing 100% of remaining qty instead of partial scale-out. Route through `partial_close_position()`. |
| `FIX-58` | `SubQ #45` | MEDIUM | `execution/iron_condor.py:289-313, 641-654` | Shadow-condor realized PnL omits expiry-settled legs with missing last quote (`pnl_inr=None`), dropping tail losses. Compute expiry intrinsic payoff for all legs. |
| `FIX-59` | `SubQ #47` | MEDIUM | `dashboard/app.py:1931-1938`, `core/quant_digest.py:137-139` | `_tail()` reads entire unrotated log files into memory (`read_text().splitlines()`). Seek from EOF to read bounded tail and add log rotation. |
| `FIX-60` | `SubQ #50` | MEDIUM | `daemon.py:177-188`, `feed/market_recorder.py:103-104`, `ml_meta_filter.py:183` | Per-instrument dicts (`_books`, `_last_ticks`, `_last_candle_ts`, `_pending_queue`) grow without bound as daily options roll. Evict expired/unsubscribed keys on roll. |
| `FIX-61` | `SubQ #53` | MEDIUM | `strategy/manifest.py:137-139` | `timeframes_sec = "900"` iterates string characters and silently becomes `(9,)`. Require list/tuple of ints and reject `str`. |
| `FIX-62` | `SubQ #55` | MEDIUM | `execution/autotuner.py:28-37, 183-188` | Tuned `auto_be_r`, `min_top_book_qty`, `partial_tp_r`, `partial_tp_frac` are written under `[params]` instead of `[exit_plan]` and silently ignored. Route all `ExitPlan` keys to `[exit_plan]`. |
| `FIX-63` | `SubQ #56` | MEDIUM | `execution/autotuner.py:151-156`, `dashboard/app.py:76-90` | TOML writers serialize lists/dicts as quoted strings, corrupting types on round-trip. Implement proper TOML array/inline-table formatting. |
| `FIX-64` | `SubQ #36` | STRUCTURAL | `execution/risk_gate.py:93-103`, `daemon.py:234-260` | Rolling capital and daily SL derive from unbounded all-time trade history across capital eras. Anchor capital to configured pool + reconciled epoch equity. |
| `FIX-65` | `SubQ #46` | STRUCTURAL | `core/store.py:15-179` | Missing SQLite indexes on `events(topic, ts_ms)`, `trades(closed_ts_ms)`, `orders(ts_ms)`, `research_graveyard(ts_ms)` and no retention policy. Add indexes and pruning. |
| `FIX-66` | `SubQ #49` | STRUCTURAL | `core/store.py:294-301` | Unused `ParquetRecorder._ensure_writer()` truncates existing daily files on reopen. Delete unused class or switch to append-safe partitioned writes. |

---

## Wave 4 — Live-Mirror Hardening (Mandatory Before Unpausing Real Money, `6` Issues)

| Fix ID | Orig IDs | Sev | Module(s) | Root Defect & Required Fix |
| :--- | :--- | :---: | :--- | :--- |
| `FIX-67` | `DEFECT-03a`, `SubQ #01` | FATAL (Live) | `daemon.py:1778, 1815-1984`, `execution/delta_live_mirror.py` | Live exits (`_close_position`, `_partial_close_position`) are never mirrored to Delta Exchange India. Route opens, partials, and closes through one unified adapter with `reduce_only=True` exits. |
| `FIX-68` | `DEFECT-03b`, `SubQ #02` | FATAL (Live) | `execution/delta_live_mirror.py:129-171, 426-465` | Post-send timeout/5xx logs `ERROR` without querying `client_order_id` or pausing mirror, leaving ghost fills unrecoverable. Persist `SUBMITTING` intent before send, reconcile via `GET /v2/orders` & `/v2/positions`, and fail closed on ambiguity. |
| `FIX-69` | `SubQ #03` | FATAL (Live) | `execution/delta_live_mirror.py:418-423`, `daemon.py:2897-2911` | Plain market orders have no exchange-side reduce-only SL/TP and `_watch_engine()` takes no corrective action on stalls. Attach exchange-side SL/TP and add an independent dead-man watchdog. |
| `FIX-70` | `DEFECT-03c`, `SubQ #04` | FATAL (Live) | `execution/delta_live_mirror.py:345` | `live_qty = max(1, int(round(paper_qty * scale)))` forces 1 lot even when wallet margin cannot cover it. Use `math.floor()`, reject `< 1`, and verify required margin against synced wallet. |
| `FIX-71` | `SubQ #05` | CRITICAL (Live) | `execution/delta_live_mirror.py:95-114, 361` | `_hydrate_last_wallet_sync()` restores arbitrarily old `wallet_sync` rows with no freshness check. Require same-process sync within `max_age_ms` before mirroring. |
| `FIX-72` | `SubQ #06` | CRITICAL (Live) | `execution/paper_broker.py:238-302`, `core/models.py` | Execution model assumes 100% instant fills with no `PARTIAL`/`REJECTED`/`CANCELLED`/`PENDING` states. Implement an order state machine tracking real filled vs residual qty. |

---

## Wave 5 — Broken Offline CLIs, Dead Code & Test Suite Hardening (`5` Issues)

| Fix ID | Orig IDs | Sev | Module(s) | Root Defect & Required Fix |
| :--- | :--- | :---: | :--- | :--- |
| `FIX-73` | `DEFECT-05`, `SubQ #65` | CRITICAL | `execution/replay_engine.py:64-322`, `execution/adapter.py:87-98` | Calls non-existent `PositionBook` methods, legacy equities `FeeSchedule` kwargs, and wrong Parquet layout (`ticks.parquet`/`ltq`). Refactor to current `PositionBook`/`PaperBroker`/`MarketDataRecorder` APIs or remove. |
| `FIX-74` | `SubQ #66` | STRUCTURAL | `replay_brain.py:26-32` | Passes raw `str` path instead of `DeskStore` to `PaperBrain` and calls non-existent `run_profit_lock_replay()` / `close()`. Fix CLI wiring to `DeskStore` + `refresh()`/`snapshot()`. |
| `FIX-75` | `SubQ #67` | STRUCTURAL | `dashboard/ipc.py:27-136` | Unused Unix socket IPC unlinks non-symlink files at socket path with no auth. Delete dead module or add auth & safe socket handling. |
| `FIX-76` | `SubQ #68` | STRUCTURAL | `strategy/loader.py:274-303, 457-467` | 3-second `watch_loop()` re-parses all 55 TOML manifests synchronously on the event loop even when mtimes are unchanged. Parse only mtime-changed files and offload discovery. |
| `FIX-77` | `SubQ #69` | STRUCTURAL | `tests/test_audit_regressions.py`, `tests/test_ml_meta_and_upgrades.py`, `tests/test_crypto_desk.py` | Key regression tests use 1 ms tick spacing (defeating 15s throttle), 2023 timestamps (hitting stale fallback), or skip runtime instantiation of `ParquetReplayEngine`. Fix test fixtures to assert true runtime behavior. |

---

## Wave 6 — Offline Research Pipeline (`research/*.py`, `7` Issues)

| Fix ID | Orig IDs | Sev | Module(s) | Root Defect & Required Fix |
| :--- | :--- | :---: | :--- | :--- |
| `FIX-78` | `SubQ #70` | HIGH (Research) | `research/run_inverted_pyramid_v2.py:587`, `v3_mega.py:696` | `smelt_end = 75%` leaks the `50–75%` validation split into feature/recipe selection. Restrict smelting strictly to `0–50%` with purge gap before validation. |
| `FIX-79` | `SubQ #71` | MEDIUM (Research) | `research/run_inverted_pyramid_v2.py:685-688`, `v3_mega.py:791-795` | DSR `n_trials` counts only final parameter grid, omitting upstream feature-mining search. Include full search trial count or use nested CV. |
| `FIX-80` | `SubQ #72` | MEDIUM (Research) | `research/run_inverted_pyramid_v3_mega.py:423-424, 481-483` | Fixed `max_trades` buffer silently drops later option trades from OOS statistics. Size dynamically or to full bar count `n`. |
| `FIX-81` | `SubQ #73` | LOW (Research) | `research/run_inverted_pyramid_v3_mega.py:841-864` | `live_iv_mult` is computed and printed but never applied (synthetic IV used instead). Apply `live_iv_mult` or remove misleading printout. |
| `FIX-82` | `SubQ #74` | MEDIUM (Research) | `research/fetch_all11_complete_audit.py`, `fetch_multitimeframe_and_oi.py`, `fetch_delta_top20_and_audit_api.py` | Failed API chunks are silently skipped after 3 retries (or break early on 2 empty responses), leaving silent holes in historical Parquet files. Fail closed or log/retry missing ranges. |
| `FIX-83` | `SubQ #75` | MEDIUM (Research) | `research/run_inverted_pyramid_v2.py:286-305`, `v3_mega.py:278-299` | Stop-losses fill at exact stop price even when a bar opens beyond the stop. Fill at `open` on adverse gaps (matching `sniper_backtest_engine.py`). |
| `FIX-84` | `SubQ #76` | LOW (Research) | `research/run_naked_truth_audit.py:602`, `dissect_all11_microstructure.py:93, 149` | Unchecked `.loc[...]` / `.iloc[-1]` / `idxmax()` crash midway on missing timeframes or empty symbols. Guard empty frames before indexing. |
