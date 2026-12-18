(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const RWA_SET = new Set(["XAUT", "SLVON", "CRUDE"]);
  const isRwa = (u) => RWA_SET.has(String(u || "").toUpperCase());
  const on = (id, evt, fn) => { const el = $(id); if (el) el.addEventListener(evt, fn); };

  const state = {
    csrfToken: (document.querySelector('meta[name="desk-token"]') || {}).content || "",
    bootId: "",
    activeTab: "live",
    liveGroup: "ALL",
    liveType: "ALL",
    tradeRange: "ALL",
    tradeGroup: "ALL",
    tradeType: "ALL",
    tradeUnderlying: "ALL",
    tradeStrategy: "ALL",
    tradeBookMode: "PAPER",
    tradeQuickView: "",
    tradeDayFilter: "",
    gateRange: "ALL",
    gateData: null,
    edgeDim: "by_strategy",
    edgeInstrument: "ALL",
    latest: null,
    prevPrices: {},
    sparkCache: {},
    pendingSafetyAction: null,
    savedViews: [],
    logsLoadedOnce: false,
    digestArchive: [],
    currentDigest: null,
    forensicsExpanded: false,
    seenDigestId: "",
    seenDigestDay: "",
    seenRiskBlocks: { day: "", count: 0 },
    soundEnabled: true,
    audioCtx: null,
    prevChimeState: null,
    feedDownSinceMs: 0,
    feedAlertDismissed: false,
  };

  try {
    state.savedViews = JSON.parse(localStorage.getItem("crypto_v2_saved_views") || "[]") || [];
    state.seenDigestId = localStorage.getItem("crypto_v2_seen_digest_id") || "";
    state.seenDigestDay = localStorage.getItem("crypto_v2_seen_digest_day") || "";
    state.seenRiskBlocks = JSON.parse(localStorage.getItem("crypto_v2_seen_risk_blocks") || '{"day":"","count":0}') || { day: "", count: 0 };
    state.soundEnabled = localStorage.getItem("crypto_v2_sound") !== "OFF";
  } catch (_e) {
    state.savedViews = [];
    state.seenDigestId = "";
    state.seenDigestDay = "";
    state.seenRiskBlocks = { day: "", count: 0 };
    state.soundEnabled = true;
  }

  function esc(v) {
    return String(v == null ? "" : v)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function fmtInr(v, signed = false) {
    const n = Number(v || 0);
    const abs = Math.abs(n).toLocaleString("en-IN", { maximumFractionDigits: 2 });
    if (n < 0) return `-₹${abs}`;
    if (signed && n > 0) return `+₹${abs}`;
    return `₹${abs}`;
  }

  function fmtPx(v) {
    const n = Number(v || 0);
    if (!n) return "—";
    if (n >= 1000) return n.toLocaleString("en-US", { maximumFractionDigits: 2 });
    if (n >= 1) return n.toLocaleString("en-US", { maximumFractionDigits: 4 });
    return n.toFixed(5);
  }

  function fmtTimeIst(tsMs) {
    if (!tsMs) return "—";
    try {
      return new Date(Number(tsMs)).toLocaleTimeString("en-IN", {
        hour12: false,
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        timeZone: "Asia/Kolkata",
      });
    } catch (_e) {
      return "—";
    }
  }

  function fmtDateIst(tsMs) {
    if (!tsMs) return "";
    try {
      return new Date(Number(tsMs)).toLocaleDateString("en-IN", {
        day: "2-digit",
        month: "short",
        timeZone: "Asia/Kolkata",
      });
    } catch (_e) {
      return "";
    }
  }

  function fmtTradeSpanIst(openedMs, closedMs) {
    const d1 = fmtDateIst(openedMs);
    const t1 = fmtTimeIst(openedMs);
    const d2 = fmtDateIst(closedMs);
    const t2 = fmtTimeIst(closedMs);
    if (d1 && d2 && d1 !== d2) return `${d1} ${t1} → ${d2} ${t2}`;
    return `${d1 ? d1 + " " : ""}${t1} → ${t2}`;
  }

  function fmtHold(openedMs, closedMs) {
    const end = closedMs || Date.now();
    const mins = Math.max(0, Math.round((end - Number(openedMs || end)) / 60000));
    if (mins < 60) return `${mins}m`;
    return `${Math.floor(mins / 60)}h ${mins % 60}m`;
  }

  function fmtTf(mins) {
    const m = Math.max(1, Number(mins || 15));
    if (m >= 60 && m % 60 === 0) return `${m / 60}h`;
    return `${m}m`;
  }

  function pnlCls(v) {
    const n = Number(v || 0);
    return n > 0 ? "pos" : n < 0 ? "neg" : "muted";
  }

  function showToast(msg) {
    const box = $("toastBox");
    if (!box) return;
    box.textContent = msg;
    box.classList.remove("hidden");
    clearTimeout(box._t);
    box._t = setTimeout(() => box.classList.add("hidden"), 3200);
  }

  function syncBootIdOrReload(nextBootId) {
    if (!nextBootId) return false;
    if (state.bootId && nextBootId !== state.bootId) {
      state.bootId = nextBootId;
      try {
        sessionStorage.removeItem("crypto_v2_pending_restart_boot");
        sessionStorage.removeItem("crypto_v2_pending_restart_files");
        sessionStorage.setItem("crypto_v2_active_tab", state.activeTab || "live");
        sessionStorage.setItem("crypto_v2_trade_book", state.tradeBookMode || "PAPER");
      } catch (_e) {}
      window.location.reload();
      return true;
    }
    state.bootId = nextBootId;
    return false;
  }

  async function refreshCsrfToken() {
    try {
      const health = await fetch("/api/boot", { cache: "no-store", signal: AbortSignal.timeout(3000) }).then((r) => r.json());
      if (health && health.csrf_token) state.csrfToken = health.csrf_token;
      if (health && health.boot_id) syncBootIdOrReload(health.boot_id);
    } catch (_e) {}
  }

  async function apiPost(url, payload, retry = true) {
    const res = await fetch(url, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Crypto-CSRF": state.csrfToken,
      },
      body: JSON.stringify(payload || {}),
    });
    if (res.status === 403 && retry) {
      const previous = state.bootId;
      await refreshCsrfToken();
      if (previous && previous !== state.bootId) throw new Error("Desk restarted. Please retry.");
      return apiPost(url, payload, false);
    }
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.detail || `HTTP ${res.status}`);
    return data;
  }

  function switchTab(tab) {
    if (tab === "checkmate" || location.hash === "#checkmate") {
      history.replaceState(null, "", location.pathname + location.search + (tab === "checkmate" ? "#checkmate" : ""));
    }
    state.activeTab = tab;
    try { sessionStorage.setItem("crypto_v2_active_tab", tab); } catch (_e) {}
    document.querySelectorAll(".tab-btn").forEach((b) => b.classList.toggle("active", b.dataset.tab === tab));
    document.querySelectorAll(".tab-panel").forEach((p) => p.classList.toggle("active", p.id === `tab-${tab}`));
    if (tab === "settings" && !state.logsLoadedOnce) {
      state.logsLoadedOnce = true;
      loadLogs();
    }
    if (state.latest) render(state.latest);
  }

  function setCardAlert(elId, level, text) {
    const el = $(elId);
    if (!el) return;
    if (!level || !text) {
      el.classList.add("hidden");
      el.textContent = "";
      return;
    }
    el.className = `card-alert-chip ${el.classList.contains("inline") ? "inline " : ""}${level}`;
    el.textContent = text;
    el.classList.remove("hidden");
  }

  // =========================================================================
  // STRUCTURAL SAFETY MODAL (ZERO confirm()/alert())
  // =========================================================================
  function openSafetyModal({ badge = "Safety Confirmation", title, sub, facts = [], confirmText = "Confirm", onConfirm }) {
    $("safetyBadge").textContent = badge;
    $("safetyTitle").textContent = title;
    $("safetySub").textContent = sub;
    $("safetyFacts").innerHTML = facts
      .map((f) => `<div class="safety-fact"><span>${esc(f.label)}</span><strong>${esc(f.value)}</strong></div>`)
      .join("");
    $("btnSafetyConfirm").textContent = confirmText;
    state.pendingSafetyAction = onConfirm;
    $("safetyBackdrop").classList.remove("hidden");
  }

  function closeSafetyModal() {
    state.pendingSafetyAction = null;
    $("safetyBackdrop").classList.add("hidden");
  }

  // =========================================================================
  // SLIDE-OVER TRADE FORENSICS DRAWER (LIVE /api/trade/{trade_id})
  // =========================================================================
  function openTradeDrawer(trade) {
    $("drawerTitle").textContent = `${trade.strategy_id} · ${trade.underlying} (${trade.instrument_type})`;
    $("drawerSub").textContent = `${trade.instrument_key} · ${trade.side} · ${trade.exit_reason}`;
    const totalChg = Number(trade.charges || 0);
    const baseFee = trade.base_fee_inr != null ? Number(trade.base_fee_inr) : null;
    const gstFee = trade.gst_inr != null ? Number(trade.gst_inr) : null;
    const body = $("drawerBody");
    body.innerHTML = `
      <div class="forensics-chart-wrap"><canvas id="drawerForensicsCanvas"></canvas></div>
      <div class="drawer-grid">
        <div class="drawer-stat"><span>Net P&amp;L (INR)</span><strong class="${pnlCls(trade.net_pnl)}">${fmtInr(trade.net_pnl, true)}</strong><div class="sub-cell">${trade.r_multiple != null ? `${Number(trade.r_multiple) >= 0 ? "+" : ""}${Number(trade.r_multiple).toFixed(2)}R` : ""}</div></div>
        <div class="drawer-stat"><span>Gross P&amp;L</span><strong>${fmtInr(trade.gross_pnl, true)}</strong><div class="sub-cell">MFE ${Number(trade.mfe_pct || 0).toFixed(2)}% · MAE ${Number(trade.mae_pct || 0).toFixed(2)}%</div></div>
        <div class="drawer-stat"><span>Delta Fees + 18% GST</span><strong>${fmtInr(totalChg)}</strong><div class="sub-cell" id="drawerFeeSplit">${baseFee != null && gstFee != null ? `Base ${fmtInr(baseFee)} + GST ${fmtInr(gstFee)}` : "Loading tax split..."}</div></div>
        <div class="drawer-stat"><span>8h Funding Paid</span><strong>${fmtInr(trade.funding_paid || 0)}</strong></div>
        <div class="drawer-stat"><span>Entry → Exit (USD)</span><strong>$${fmtPx(trade.entry_price)} → $${fmtPx(trade.exit_price)}</strong></div>
        <div class="drawer-stat"><span>Slippage / Hold</span><strong>${Number(trade.slippage_bps || 0).toFixed(1)} bps · ${fmtHold(trade.opened_ts_ms, trade.closed_ts_ms)}</strong><div class="sub-cell">${esc(fmtTradeSpanIst(trade.opened_ts_ms, trade.closed_ts_ms))}</div></div>
      </div>
      <div class="lab-subhead" style="margin-top:14px">Matched Execution Orders</div>
      <div id="drawerOrdersWrap" class="table-wrap"><div class="empty-cell">Loading execution fills...</div></div>
    `;
    $("drawerBackdrop").classList.remove("hidden");
    $("tradeDrawer").classList.remove("hidden");
    if (window.DeskCharts) {
      const c = $("drawerForensicsCanvas");
      const midTs = Math.round((Number(trade.opened_ts_ms) + Number(trade.closed_ts_ms)) / 2);
      const midPx = (Number(trade.entry_price) + Number(trade.exit_price)) / 2;
      window.DeskCharts.drawTradeForensics(c, trade, [
        { ts_ms: trade.opened_ts_ms, price: trade.entry_price },
        { ts_ms: midTs, price: midPx },
        { ts_ms: trade.closed_ts_ms, price: trade.exit_price },
      ]);
    }
    if (trade.trade_id) {
      const q = state.tradeBookMode === "SHADOW" ? "?book=SHADOW" : "";
      fetch(`/api/trade/${encodeURIComponent(trade.trade_id)}${q}`)
        .then((r) => (r.ok ? r.json() : null))
        .then((detail) => {
          const wrap = $("drawerOrdersWrap");
          if (!wrap || !detail) return;
          if (detail.trade && detail.trade.base_fee_inr != null && $("drawerFeeSplit")) {
            $("drawerFeeSplit").textContent = `Base ${fmtInr(detail.trade.base_fee_inr)} + GST ${fmtInr(detail.trade.gst_inr)}`;
          }
          const ords = detail.orders || [];
          if (!ords.length) {
            wrap.innerHTML = '<div class="empty-cell">No matching order records stored for this trade.</div>';
            return;
          }
          wrap.innerHTML = `
            <table class="data-table">
              <thead>
                <tr><th>Time (IST)</th><th>Order ID</th><th>Side</th><th class="num">Fill</th><th class="num">Slip</th><th class="num">Fees</th></tr>
              </thead>
              <tbody>
                ${ords
                  .map(
                    (o) => `<tr>
                      <td>${fmtTimeIst(o.ts_ms)}</td>
                      <td>${esc(o.order_id)}</td>
                      <td>${esc(o.side)}</td>
                      <td class="num">$${fmtPx(o.price)}</td>
                      <td class="num">${Number(o.slippage_bps || 0).toFixed(1)} bps</td>
                      <td class="num">${fmtInr(o.charges)}</td>
                    </tr>`
                  )
                  .join("")}
              </tbody>
            </table>`;
        })
        .catch(() => {});
    }
  }

  function closeTradeDrawer() {
    $("drawerBackdrop").classList.add("hidden");
    $("tradeDrawer").classList.add("hidden");
  }

  // =========================================================================
  // CMD+K COMMAND PALETTE
  // =========================================================================
  function openCmdPalette() {
    $("cmdBackdrop").classList.remove("hidden");
    $("cmdInput").value = "";
    renderCmdResults("");
    setTimeout(() => $("cmdInput").focus(), 20);
  }

  function closeCmdPalette() {
    $("cmdBackdrop").classList.add("hidden");
  }

  function renderCmdResults(q) {
    const query = (q || "").trim().toLowerCase();
    const items = [
      { group: "Tabs", title: "Paper Trade", sub: "Hero KPIs, 11 instruments, open positions, market radar", run: () => switchTab("live") },
      { group: "Tabs", title: "Trade", sub: "Filterable ledger, forensics drawer, CSV export", run: () => switchTab("trades") },
      { group: "Tabs", title: "Delta (Live)", sub: "Read-only Delta Exchange India wallet & live lock status", run: () => switchTab("mirror") },
      { group: "Tabs", title: "Analytics", sub: "Per-instrument diagnostics, cartridges, gate funnel, heatmaps, edge explorer", run: () => switchTab("analytics") },
      { group: "Tabs", title: "Checkmate ML", sub: "Predictions and results against our strategies", run: () => switchTab("checkmate") },
      { group: "Tabs", title: "Settings", sub: "Rolling pool guardrails, Delta fee schedules, desk logs", run: () => switchTab("settings") },
      { group: "Filters", title: "Filter: Crypto (8)", sub: "BTC, ETH, SOL, XRP, DOGE, ZEC, LTC, AAVE", run: () => { state.liveGroup = "CRYPTO"; switchTab("live"); } },
      { group: "Filters", title: "Filter: Metals & RWA (3)", sub: "XAUT Gold, SLVON Silver, CRUDE Oil", run: () => { state.liveGroup = "RWA_METALS"; switchTab("live"); } },
      { group: "Filters", title: "Filter: Options Only", sub: "BTC, ETH, XAUT Gold options cartridges", run: () => { state.liveType = "OPTIONS"; switchTab("live"); } },
      { group: "Digests", title: "Open 24h EOD Quant Digest", sub: "Past 24 hours 3-Tier Inverted Pyramid desk review", run: () => openDigestModal() },
      { group: "Control", title: "Restart Crypto v2 Desk", sub: "Cleanly restart desk via LaunchAgent KeepAlive (positions safe in WAL)", run: () => promptRestartDesk() },
    ];
    const filtered = items.filter((it) => !query || it.title.toLowerCase().includes(query) || it.sub.toLowerCase().includes(query));
    const box = $("cmdResults");
    box.innerHTML = filtered
      .map(
        (it, idx) => `
      <div class="cmd-item ${idx === 0 ? "selected" : ""}" data-cidx="${idx}">
        <div><strong>${esc(it.title)}</strong><span class="cmd-item-sub">${esc(it.sub)}</span></div>
        <span class="pill pill-muted">${esc(it.group)}</span>
      </div>`
      )
      .join("");
    box._items = filtered;
  }

  // =========================================================================
  // POSITION PRICE RAIL HELPER
  // =========================================================================
  function buildPriceRail(pos) {
    const entry = Number(pos.entry_price || 0);
    const ltp = Number(pos.last_price || entry);
    const sl = Number(pos.stop_price || 0);
    const tgt = Number(pos.target_price || 0);
    const rail = pos.price_rail || {};
    const isBuy = rail.is_buy != null ? Boolean(rail.is_buy) : String(pos.side || "BUY").toUpperCase() === "BUY";
    const ePct = Number(rail.entry_pct ?? 50);
    const lPct = Number(rail.mark_pct ?? 50);
    const lockPct = rail.lock_pct != null ? Number(rail.lock_pct) : null;
    const fillLeft = Number(rail.fill_left_pct ?? Math.min(ePct, lPct));
    const fillW = Number(rail.fill_width_pct ?? Math.abs(lPct - ePct));
    const fav = isBuy ? ltp >= entry : ltp <= entry;
    const lockActive = Boolean(rail.lock_active || pos.trail_active);
    const badgeState = String(rail.state_badge || "OPEN");
    const floorNet = rail.lock_net_floor_inr != null ? Number(rail.lock_net_floor_inr) : null;

    let subHtml = "";
    let statePill = '<span class="pill pill-muted">Open Risk</span>';
    if (badgeState === "LOCKED" || lockActive) {
      statePill = `<span class="pill pill-green">${pos.trail_active ? "Trailing" : "BE Lock"}</span>`;
      const floorTxt = floorNet != null ? fmtInr(floorNet, true) : "—";
      subHtml = `<div class="pos-rail-sub locked"><span>Net floor ≈ ${floorTxt}</span><span>Stop ${fmtPx(sl)}</span></div>`;
    } else if (badgeState === "ARMED" && pos.trail_trigger_price) {
      statePill = '<span class="pill pill-amber">Watch Lock</span>';
      const floorTxt = floorNet != null ? fmtInr(floorNet, true) : "—";
      subHtml = `<div class="pos-rail-sub armed-watch" title="Backend-computed net P&L floor at initial trailing stop after estimated charges."><span>Trail @ ${fmtPx(pos.trail_trigger_price)}</span><span>Est. net ${floorTxt}</span></div>`;
    }

    const slLabel = lockActive ? `SL* ${fmtPx(sl)}` : `SL ${fmtPx(sl)}`;
    const lockZoneHtml = lockActive && lockPct != null
      ? `<div class="pos-rail-lock-fill" style="left:${Math.min(ePct, lockPct)}%;width:${Math.abs(lockPct - ePct)}%"></div>`
      : "";
    const trailMarkHtml = lockPct != null && badgeState !== "OPEN"
      ? `<div class="pos-rail-trail-mark ${lockActive ? "locked" : ""}" style="left:${lockPct}%"></div>`
      : "";

    return `
      <div class="pos-rail-cell">
        <div class="pos-rail-top">
          <span class="pos-rail-prices">${fmtPx(entry)} → ${fmtPx(ltp)}</span>
          ${statePill}
        </div>
        <div class="pos-rail-labels">
          <span>${slLabel}</span>
          <span>TGT ${fmtPx(tgt)}</span>
        </div>
        <div class="pos-rail-track">
          ${lockZoneHtml}
          <div class="pos-rail-fill ${fav ? "pos-bg" : "neg-bg"}" style="left:${fillLeft}%;width:${fillW}%"></div>
          <div class="pos-rail-entry" style="left:${ePct}%"></div>
          ${trailMarkHtml}
          <div class="pos-rail-dot ${fav ? "pos-dot" : "neg-dot"}" style="left:${lPct}%"></div>
        </div>
        ${subHtml}
      </div>`;
  }

  // =========================================================================
  // RENDERERS
  // =========================================================================
  function renderTopbar(snap) {
    if (syncBootIdOrReload(snap.boot_id)) return;
    const risk = snap.risk || {};
    const feed = snap.feed || {};
    const mirror = snap.mirror || {};

    const ccBanner = $("codeChangeBanner");
    const curBoot = snap.boot_id || state.bootId || "";
    let pendingBoot = "";
    let pendingFiles = "";
    try {
      pendingBoot = sessionStorage.getItem("crypto_v2_pending_restart_boot") || "";
      pendingFiles = sessionStorage.getItem("crypto_v2_pending_restart_files") || "";
    } catch (_e) {}
    if (pendingBoot && curBoot && pendingBoot !== curBoot) {
      try {
        sessionStorage.removeItem("crypto_v2_pending_restart_boot");
        sessionStorage.removeItem("crypto_v2_pending_restart_files");
      } catch (_e) {}
      pendingBoot = "";
      pendingFiles = "";
    }
    const staticOnly = snap.changed_files?.length && snap.changed_files.every(f => /\.(js|css|html)$/.test(f));
    if (staticOnly) {
      // Static assets are served directly from disk. No engine restart is required.
      ccBanner.classList.add("hidden");
    } else if (snap.code_changed) {
      const files = (snap.changed_files || []).join(", ");
      if (curBoot) {
        try {
          sessionStorage.setItem("crypto_v2_pending_restart_boot", curBoot);
          sessionStorage.setItem("crypto_v2_pending_restart_files", files);
        } catch (_e) {}
      }
      $("codeChangeText").textContent = `Code updated on disk (${files || "desk files"}) — restart desk to apply changes.`;
      ccBanner.classList.remove("hidden");
    } else if (pendingBoot && pendingBoot === curBoot) {
      $("codeChangeText").textContent = `Code updated on disk (${pendingFiles || "desk files"}) — restart desk to apply changes.`;
      ccBanner.classList.remove("hidden");
    } else {
      ccBanner.classList.add("hidden");
    }

    const age = feed.last_data_ts_ms ? Math.max(0, Math.floor((Date.now() - feed.last_data_ts_ms) / 1000)) : null;
    const restricted = feed.cancel_only || [];
    const statusOld = Date.now() - feed.status_checked_ms > 120000;
    const source = feed.mode === "ws" ? "WS" : feed.mode === "rest_fallback" ? "REST" : "No fresh ticks";
    $("brandDot").title = source;
    $("brandDot").className = "brand-dot " + (feed.connected ? "ok" : "err");
    const sr = snap.session_regime || {};
    const pAwake = sr.paper_awake != null ? sr.paper_awake : (sr.awake_strategies != null ? sr.awake_strategies : 9);
    const pTot = sr.paper_total != null ? sr.paper_total : (sr.total_strategies != null ? sr.total_strategies : 9);
    $("sessionRegimePill").textContent = `${sr.label || "24/7 UTC"} · ${pAwake}/${pTot} paper awake`;
    $("sessionRegimePill").className = "pill " + (sr.code === "LDN_NY" || sr.code === "NY" ? "pill-green" : "pill-blue");
    $("deskModePill").textContent = risk.halted ? `HALTED: ${risk.halt_reason || "MANUAL"}` : `Paper · ${source}${age === null ? "" : " · " + age + "s"}`;
    $("deskModePill").className = "pill " + (risk.halted || !feed.connected ? "pill-red" : "pill-green");
    if (restricted.length && !risk.halted) {
      $("deskModePill").textContent = `Delta · ${restricted.length} cancel-only${statusOld ? " (last known)" : ""}`;
      $("deskModePill").className = "pill pill-amber";
    }
    $("liveMirrorPill").textContent = mirror.paper_only
      ? "Paper Only (Live Locked)"
      : mirror.paused
        ? "Delta Mirror: PAUSED"
        : "Delta Mirror: LIVE";
    $("liveMirrorPill").className = "pill " + (mirror.paused || mirror.paper_only ? "pill-amber" : "pill-red");
    $("lossCapPill").textContent = `SL Cap (10%): -${fmtInr(risk.daily_loss_limit_inr || 5000)}`;
    updateFeedAlertPopup(feed);
    if ($("btnPauseDesk")) $("btnPauseDesk").textContent = risk.halted ? "Resume Desk" : "Pause Desk";
    $("clockText").textContent = `${snap.utc_iso || ""} | ${snap.ist_iso || ""}`;

    const banner = $("systemIssueBanner");
    if (risk.halted && risk.halt_reason === "DAILY_LOSS_LIMIT") {
      $("systemIssueTitle").textContent = "Daily Loss Limit Breached (10% Cap)";
      $("systemIssueSub").textContent = `UTC day P&L ${fmtInr(risk.daily_total_pnl, true)} hit -${fmtInr(risk.daily_loss_limit_inr)}. Auto-resumes at 00:00 UTC.`;
      banner.classList.remove("hidden");
    } else if (restricted.length) {
      $("systemIssueTitle").textContent = statusOld ? "Last known Delta restriction" : "Delta India · Cancel-only";
      $("systemIssueSub").textContent = `${restricted.join(", ")}. Last trades may be unchanged. Checking every minute.`;
      banner.classList.remove("hidden");
    } else {
      banner.classList.add("hidden");
    }

    const m = snap.market || {};
    const topSyms = ["BTC", "ETH", "SOL", "ZEC", "AAVE", "LTC", "XAUT", "CRUDE"];
    $("tickerStrip").innerHTML = topSyms
      .map((s) => `<div class="ticker-item"><span class="t-lbl">${esc(s)}</span><span class="t-val">${m[s]?.ltp ? fmtPx(m[s].ltp) : "—"}</span></div>`)
      .join("");

    const openCnt = (snap.positions || []).length;
    $("badgeLive").textContent = String(openCnt);
    $("badgeLive").classList.toggle("hidden", openCnt === 0);
    const shadowCnt = (snap.strategies || []).filter((s) => String(s.lifecycle_state || "").toUpperCase() === "SHADOW").length;
    const shadowOpen = Number(snap.shadow_open_count || 0);
    const shadowBadge = $("badgeShadow");
    if (shadowBadge) {
      shadowBadge.textContent = shadowOpen > 0 ? `${shadowCnt}S · ${shadowOpen} open` : `${shadowCnt}S`;
      shadowBadge.classList.toggle("hidden", shadowCnt === 0);
    }
    checkDigestPopup(snap.latest_digest || null);
    checkRiskBlockChip(snap);
  }

  function checkRiskBlockChip(snap) {
    const chip = $("riskBlockChip");
    if (!chip) return;
    const gf = (snap && snap.gate_funnel) || {};
    const todayTotal = Number(gf.today_block_total || 0);
    const day = (snap && snap.utc_day) || new Date().toISOString().slice(0, 10);
    const seen = state.seenRiskBlocks || { day: "", count: 0 };
    const seenCount = seen.day === day ? Number(seen.count || 0) : 0;
    const unread = Math.max(0, todayTotal - seenCount);
    if (unread > 0) {
      const topSummary = (gf.today_blocks || []).slice(0, 3).map((b) => `${b.reason_label || b.reason}: ${b.count}`).join(" · ");
      chip.textContent = `Risk Blocks: +${unread}`;
      chip.title = `${unread} new risk block${unread === 1 ? "" : "s"} today (${topSummary || "logged"}). Click to open Risk Block Logbook.`;
      chip.classList.remove("hidden");
    } else {
      chip.classList.add("hidden");
    }
  }

  function acknowledgeRiskBlocksAndJump() {
    const snap = state.latest || {};
    const gf = snap.gate_funnel || {};
    const day = snap.utc_day || new Date().toISOString().slice(0, 10);
    const total = Number(gf.today_block_total || 0);
    state.seenRiskBlocks = { day, count: total };
    try { localStorage.setItem("crypto_v2_seen_risk_blocks", JSON.stringify(state.seenRiskBlocks)); } catch (_e) {}
    const chip = $("riskBlockChip");
    if (chip) chip.classList.add("hidden");
    switchTab("analytics");
    setTimeout(() => {
      const card = $("riskBlockLogbookCard");
      if (card) card.scrollIntoView({ behavior: "smooth", block: "start" });
    }, 60);
  }

  // =========================================================================
  // 24H EOD QUANT DIGEST POPUP & INSTITUTIONAL READER MODAL
  // =========================================================================
  function markDigestSeen(digestId, utcDay = "") {
    const day = utcDay || (state.latest && state.latest.latest_digest && state.latest.latest_digest.utc_day) || new Date().toISOString().slice(0, 10);
    if (digestId) {
      state.seenDigestId = digestId;
      try { localStorage.setItem("crypto_v2_seen_digest_id", digestId); } catch (_e) {}
    }
    if (day) {
      state.seenDigestDay = day;
      try { localStorage.setItem("crypto_v2_seen_digest_day", day); } catch (_e) {}
    }
    $("digestPopupCard").classList.add("hidden");
    $("digestUnreadDot").classList.add("hidden");
  }

  function checkDigestPopup(meta) {
    if (!meta || !meta.digest_id) {
      $("digestUnreadDot").classList.add("hidden");
      return;
    }
    const day = meta.utc_day || "";
    const isAutoDaily = meta.trigger !== "manual";
    const isNewDay = Boolean(day) && day !== state.seenDigestDay;
    const shouldNotify = isAutoDaily && isNewDay && meta.digest_id !== state.seenDigestId;
    $("digestUnreadDot").classList.toggle("hidden", !shouldNotify);
    const modalOpen = !$("digestBackdrop").classList.contains("hidden");
    if (shouldNotify && !modalOpen) {
      const opsPill = $("digestPopupOpsPill");
      const tone = meta.ops_tone === "red" ? "pill-red" : meta.ops_tone === "amber" ? "pill-amber" : "pill-green";
      opsPill.className = `pill ${tone}`;
      opsPill.textContent = meta.ops_badge || "Ops: System Clean";
      const pnlStr = fmtInr(meta.net_pnl_inr || 0, true);
      const headline = meta.headline || "24h EOD Quant Digest Ready";
      $("digestPopupTitle").textContent = `${headline} · ${pnlStr} (${Number(meta.trades_count || 0)}t)`;
      $("digestPopupBody").textContent = meta.one_big_thing || "Past 24 hours Crypto v2 quant digest is ready.";
      $("digestPopupCard").classList.remove("hidden");
    }
  }

  function renderSpotlightCard(kind, tr) {
    const isBest = kind === "best";
    const title = isBest ? "Best Trade (24h)" : "Worst Trade (24h)";
    if (!tr) {
      return `<div class="qd-spot-card ${kind}"><div class="qd-sec-lbl">${title}</div><div class="muted">No closed trades in past 24 hours.</div></div>`;
    }
    return `<div class="qd-spot-card ${kind}">
      <div class="qd-spot-top">
        <div>
          <div class="qd-sec-lbl" style="margin-bottom:2px">${title}</div>
          <strong>${esc(tr.label)}</strong>
        </div>
        <div class="qd-spot-pnl ${pnlCls(tr.net_pnl)}">${fmtInr(tr.net_pnl, true)}</div>
      </div>
      <div class="qd-spot-meta">
        <span class="pill ${tr.r_mult >= 0 ? "pill-green" : "pill-red"}">${Number(tr.r_mult || 0) >= 0 ? "+" : ""}${Number(tr.r_mult || 0).toFixed(2)}R</span>
        <span>${esc(tr.side)} ${Number(tr.qty || 0)} &middot; ${esc(tr.contract)}</span>
        <span>${esc(tr.exit_label)} &middot; ${esc(tr.hold_label)}</span>
      </div>
      <div class="qd-spot-meta muted">
        <span>Entry $${fmtPx(tr.entry_price)} &rarr; Exit $${fmtPx(tr.exit_price)}</span>
        <span>Gross ${fmtInr(tr.gross_pnl, true)} &middot; Fees ${fmtInr(tr.charges)}</span>
      </div>
    </div>`;
  }

  function renderDigestModal(d) {
    const body = $("digestModalBody");
    if (!d) {
      $("digestModalTitle").textContent = "No 24h EOD Digest Generated Yet";
      body.innerHTML = '<div class="empty-cell">No digest on disk yet. Click <strong>Refresh 24h</strong> above to build one now.</div>';
      return;
    }
    state.currentDigest = d;
    const research = d.research;
    const simDetails = research ? `
      <details class="qd-details">
        <summary><span class="qd-det-title">Paper research · rejected signals</span>
          <span class="qd-det-preview">${Number(research.started)} started · ${Number(research.skipped)} skipped ·
            ${Number(research.open_rejected)} open</span></summary>
        <div class="qd-det-body">
          <div>Independent simulations closed in 24h · excluded from paper P&amp;L</div>
          <ul class="qd-list">${research.simulated.map(x =>
            `<li>${esc(x.reason)} · ${x.wins}/${x.n} profitable · ${fmtInr(x.net,true)} net · ${fmtInr(x.mean_margin)} mean margin</li>`
          ).join("") || "<li>Awaiting exits</li>"}</ul>
          <div>Options · ${research.option_pass} passed · ${Object.entries(research.option_blocks).map(
            ([name,n]) => esc(name) + " × " + n).join(" · ") || "No blocks"}</div>
          <div>Paper exit giveback · ${research.giveback.map(x => esc(x.reason) + " " + x.points + " pp").join(" · ") || "Awaiting observations"}</div>
          <div>90-day review · ${research.reviews.map(x => esc(x.ledger + " " + x.strategy + " " + x.action)).join(" · ") || "Collecting evidence"}</div>
        </div>
      </details>` : "";
    const t1 = d.tier1 || {};
    const t2 = d.tier2 || {};
    const sc = t2.scorecard || {};
    const t3 = d.tier3 || {};
    const ops = t1.ops || {};
    const opsTone = ops.tone === "red" ? "pill-red" : ops.tone === "amber" ? "pill-amber" : "pill-green";
    const pnlTone = pnlCls(t1.net_pnl_inr || 0);
    const heroTone = t1.verdict_tone === "green" ? "tone-green" : t1.verdict_tone === "red" ? "tone-red" : "";

    $("digestModalTitle").textContent = `${d.generated_ist || "Past 24h"} · ${d.window_label || ""}`;

    const actions = t1.action_plan || [];
    const actionCardsHtml = actions.length
      ? actions
          .map((a) => {
            const pillCls = a.tone === "red" ? "pill-red" : a.tone === "amber" ? "pill-amber" : "pill-green";
            const cardTone = a.tone === "red" ? "tone-red" : a.tone === "amber" ? "tone-amber" : "tone-green";
            return `<div class="qd-action-card ${cardTone}">
              <div class="qd-action-head">
                <span class="qd-action-title">${esc(a.title)}</span>
                <span class="pill ${pillCls}">${esc(a.tag)}</span>
              </div>
              <p class="qd-action-detail">${esc(a.detail)}</p>
            </div>`;
          })
          .join("")
      : '<div class="empty-cell">No action items triggered in the past 24 hours.</div>';

    const typeRows = (t2.type_split || [])
      .map(
        (r) => `<tr>
          <td><strong>${esc(r.type)}</strong></td>
          <td class="num">${Number(r.trades || 0)}</td>
          <td class="num">${Number(r.win_rate_pct || 0).toFixed(0)}%</td>
          <td class="num">${fmtInr(r.charges || 0)}</td>
          <td class="num ${pnlCls(r.net_pnl)}"><strong>${fmtInr(r.net_pnl, true)}</strong></td>
        </tr>`
      )
      .join("");

    const exitRows = (t2.exit_attribution || []).length
      ? (t2.exit_attribution || [])
          .map(
            (e) => `<tr>
              <td><strong>${esc(e.label)}</strong></td>
              <td class="num">${Number(e.trades || 0)}</td>
              <td class="num">${esc(e.avg_hold || "0m")}</td>
              <td class="num ${pnlCls(e.net_pnl)}"><strong>${fmtInr(e.net_pnl, true)}</strong></td>
            </tr>`
          )
          .join("")
      : '<tr><td colspan="4" class="empty-cell">No exits in past 24 hours.</td></tr>';

    const wfRows = (t2.waterfall || [])
      .map(
        (w) => `<tr>
          <td><strong>${esc(w.stage)}</strong></td>
          <td class="num ${pnlCls(w.amount_inr)}">${fmtInr(w.amount_inr, true)}</td>
          <td class="muted">${esc(w.note)}</td>
        </tr>`
      )
      .join("");

    const stratRows = (t2.strategy_attribution || []).length
      ? (t2.strategy_attribution || [])
          .map((s) => {
            const sigTone = s.signal === "ENGINE" ? "pill-green" : s.signal === "LEAK" ? "pill-red" : "pill-muted";
            return `<tr>
              <td title="${esc(s.strategy_id)}"><strong>${esc(s.label)}</strong></td>
              <td class="num">${Number(s.trades || 0)}</td>
              <td class="num">${Number(s.win_rate_pct || 0).toFixed(1)}%</td>
              <td class="num ${pnlCls(s.net_pnl)}"><strong>${fmtInr(s.net_pnl, true)}</strong></td>
              <td class="num ${pnlCls(s.net_r)}">${Number(s.net_r || 0) >= 0 ? "+" : ""}${Number(s.net_r || 0).toFixed(2)}R</td>
              <td class="num ${pnlCls(s.cum_net_pnl)}">${fmtInr(s.cum_net_pnl, true)}</td>
              <td><span class="pill ${sigTone}">${esc(s.signal)}</span></td>
            </tr>`;
          })
          .join("")
      : '<tr><td colspan="7" class="empty-cell">No closed trades in the past 24 hours.</td></tr>';

    const hotW = t2.hot_window;
    const coldW = t2.cold_window;
    const winStrip = `<div class="qd-verdict-strip">
      <div><span class="qd-sec-lbl" style="margin:0 8px 0 0">Hot 4h Window:</span><strong class="pos">${hotW ? `${esc(hotW.window)} · ${fmtInr(hotW.net_pnl, true)} (${hotW.trades}t)` : "None yet"}</strong></div>
      <div><span class="qd-sec-lbl" style="margin:0 8px 0 0">Cold 4h Window:</span><strong class="neg">${coldW ? `${esc(coldW.window)} · ${fmtInr(coldW.net_pnl, true)} (${coldW.trades}t)` : "None yet"}</strong></div>
    </div>`;

    const ef = t3.execution_forensics || {};
    const gf = t3.gate_forensics || {};
    const sd = t3.serial_dynamics || {};
    const oa = t3.ops_audit || {};

    const gateReasonList = (gf.top_reasons || []).length
      ? (gf.top_reasons || []).map((r) => `<li>${esc(r.reason)}: <strong>${Number(r.count || 0)}</strong> (${Number(r.share_pct || 0).toFixed(1)}%)</li>`).join("")
      : "<li>Zero gate blocks recorded in past 24 hours.</li>";

    const recentBlocksHtml = (gf.recent_blocks || []).length
      ? `<div class="table-wrap" style="margin-top:10px"><table class="data-table"><thead><tr><th>Time (IST)</th><th>Instrument</th><th>Strategy</th><th>Side</th><th class="num">Ref Price</th><th>Reason</th></tr></thead><tbody>${(gf.recent_blocks || []).map((b) => `<tr><td>${esc(b.time_ist)}</td><td><strong>${esc(b.underlying)}</strong></td><td>${esc(b.strategy_label || "")}</td><td>${esc(b.side || "—")}</td><td class="num">${b.ref_price ? "$" + fmtPx(b.ref_price) : "—"}</td><td><span class="pill pill-amber" title="${esc(b.reason)}">${esc(b.reason_label || b.reason)}</span></td></tr>`).join("")}</tbody></table></div>`
      : "";

    const opsSampleHtml = (oa.samples || []).length
      ? `<pre class="log-box">${esc((oa.samples || []).join("\n"))}</pre>`
      : "<div>No error or warning lines in stderr log.</div>";

    const slPct = Number(t1.sl_headroom_pct != null ? t1.sl_headroom_pct : 100);
    const slTone = slPct >= 75 ? "pos" : slPct >= 40 ? "warn" : "neg";
    const feePct = Number(t1.fee_pct_gross || 0);
    const feeTone = feePct >= 50 ? "neg" : feePct >= 30 ? "warn" : "";
    const poolDelta = Number(t1.pool_delta_pct || 0);

    body.innerHTML = `
      <section id="qdSecVerdict" class="qd-hero ${heroTone}">
        <div class="qd-hero-top">
          <h2 class="qd-headline">${esc(t1.headline || "24-Hour Crypto v2 Desk Brief")}</h2>
          <div class="qd-hero-badges">
            <span class="pill ${opsTone}">${esc(ops.badge || "Ops: System Clean")}</span>
            <span class="pill pill-blue">${esc(t1.freeze_status || "₹50k Shared Pool")}</span>
            <span class="pill pill-muted">${esc(d.read_time || "2 min read")}</span>
          </div>
        </div>
        <div class="qd-survival-grid">
          <div class="qd-surv-stat">
            <div class="qd-surv-lbl">24h Net P&amp;L</div>
            <div class="qd-surv-val ${pnlTone}">${fmtInr(t1.net_pnl_inr || 0, true)}</div>
            <div class="qd-surv-sub">${Number(t1.net_r || 0) >= 0 ? "+" : ""}${Number(t1.net_r || 0).toFixed(2)}R &middot; PF ${Number(t1.profit_factor || 0).toFixed(2)} &middot; ${Number(t1.trades_count || 0)}t</div>
          </div>
          <div class="qd-surv-stat">
            <div class="qd-surv-lbl">Shared Pool Equity</div>
            <div class="qd-surv-val">${fmtInr(t1.rolling_capital_inr || 50000)}</div>
            <div class="qd-surv-sub ${pnlCls(poolDelta)}">${poolDelta >= 0 ? "+" : ""}${poolDelta.toFixed(2)}% vs ₹50k base</div>
          </div>
          <div class="qd-surv-stat">
            <div class="qd-surv-lbl">Daily SL Cushion</div>
            <div class="qd-surv-val ${slTone}">${fmtInr(t1.sl_headroom_inr || 5000)}</div>
            <div class="qd-surv-sub">${slPct.toFixed(1)}% of ${fmtInr(t1.daily_sl_cap_inr || 5000)} left</div>
          </div>
          <div class="qd-surv-stat">
            <div class="qd-surv-lbl">Delta Fees + 18% GST</div>
            <div class="qd-surv-val ${feeTone}">${fmtInr(t1.charges_inr || 0)}</div>
            <div class="qd-surv-sub">${feePct.toFixed(1)}% of gross (${fmtInr(t1.gross_pnl_inr || 0, true)})</div>
          </div>
        </div>
        <div class="qd-one-big">
          <div class="qd-sec-lbl">The 30-Second Read</div>
          <p>${esc(t1.one_big_thing || "")}</p>
        </div>
      </section>

      <section id="qdSecActions">
        <div class="qd-sec-lbl">Your Next-24h Solo-Trader Action Plan</div>
        <div class="qd-action-grid">${actionCardsHtml}</div>
      </section>

      <section id="qdSecSpotlight" class="qd-spotlight-grid">
        ${renderSpotlightCard("best", t2.best_trade)}
        ${renderSpotlightCard("worst", t2.worst_trade)}
      </section>

      <section id="qdSecAttribution" class="qd-split-2">
        <div class="qd-sc-card">
          <div class="qd-sec-lbl">Futures vs. Options Split (24h)</div>
          <div class="table-wrap">
            <table class="data-table">
              <thead><tr><th>Book</th><th class="num">Trades</th><th class="num">Win%</th><th class="num">Fees</th><th class="num">Net P&amp;L</th></tr></thead>
              <tbody>${typeRows}</tbody>
            </table>
          </div>
        </div>
        <div class="qd-sc-card">
          <div class="qd-sec-lbl">Exit-Reason Efficiency (24h)</div>
          <div class="table-wrap">
            <table class="data-table">
              <thead><tr><th>Exit</th><th class="num">Trades</th><th class="num">Avg Hold</th><th class="num">Net P&amp;L</th></tr></thead>
              <tbody>${exitRows}</tbody>
            </table>
          </div>
        </div>
      </section>

      <div class="qd-scorecard">
        <div class="qd-sc-card">
          <div class="qd-sec-lbl">Verdict &amp; 24h Risk Curve</div>
          <div class="qd-sc-row"><span>Net P&amp;L / R</span><strong class="${pnlTone}">${esc((sc.verdict || {}).net_pnl || "₹0")} (${esc((sc.verdict || {}).net_r || "0.00R")})</strong></div>
          <div class="qd-sc-row"><span>Win Rate / PF</span><strong>${esc((sc.verdict || {}).win_rate || "0%")} · PF ${esc((sc.verdict || {}).pf || "0.00")}</strong></div>
          <div class="qd-sc-row"><span>Delta Fees + 18% GST</span><strong>${esc((sc.verdict || {}).fees || "₹0")}</strong></div>
          <div class="qd-sc-row"><span>8h Funding / Max DD</span><strong>${esc((sc.verdict || {}).funding || "₹0")} · ${esc((sc.verdict || {}).max_dd || "₹0")}</strong></div>
          <div class="qd-sc-row"><span>Peak Giveback</span><strong>${esc((sc.verdict || {}).giveback || "₹0")}</strong></div>
        </div>
        <div class="qd-sc-card">
          <div class="qd-sec-lbl">Live-Slippage Stress Test</div>
          <div class="qd-sc-row"><span>Breakeven Slippage</span><strong>${esc((sc.stress_test || {}).breakeven || "₹0/t")}</strong></div>
          <div class="qd-sc-row"><span>At -0.05R/t Adverse</span><strong>${esc((sc.stress_test || {}).at_005r || "₹0")}</strong></div>
          <div class="qd-sc-row"><span>At -0.10R/t Adverse</span><strong>${esc((sc.stress_test || {}).at_010r || "₹0")}</strong></div>
          <div class="qd-sc-row"><span>Expectancy / Downside Dev</span><strong>${esc((sc.stress_test || {}).expectancy || "₹0/t")} · ${esc((sc.stress_test || {}).downside_dev || "₹0/t")}</strong></div>
        </div>
        <div class="qd-sc-card">
          <div class="qd-sec-lbl">Top Engine vs. Top Leak</div>
          <div class="qd-sc-row"><span>Top Engine (24h)</span><strong class="pos">${esc((sc.engine_vs_leak || {}).top_engine || "None")}</strong></div>
          <div class="qd-sc-row"><span>Engine Cumulative</span><strong>${esc((sc.engine_vs_leak || {}).top_engine_cum || "—")}</strong></div>
          <div class="qd-sc-row"><span>Top Leak (24h)</span><strong class="neg">${esc((sc.engine_vs_leak || {}).top_leak || "None")}</strong></div>
          <div class="qd-sc-row"><span>Leak Cumulative</span><strong>${esc((sc.engine_vs_leak || {}).top_leak_cum || "—")}</strong></div>
        </div>
        <div class="qd-sc-card">
          <div class="qd-sec-lbl">Hold Asymmetry, Worst Tail &amp; Open Book</div>
          <div class="qd-sc-row"><span>Median Hold (Win vs Loss)</span><strong>${esc((sc.tail_and_book || {}).hold_asymmetry || "0m vs 0m")}</strong></div>
          <div class="qd-sc-row"><span>Worst Single Trade</span><strong class="neg">${esc((sc.tail_and_book || {}).worst_tail || "₹0")}</strong></div>
          <div class="qd-sc-row"><span>Open Book MTM</span><strong>${esc((sc.tail_and_book || {}).open_book || "0 open")}</strong></div>
          <div class="qd-sc-row"><span>Open Risk-at-Stop</span><strong>${esc((sc.tail_and_book || {}).open_risk || "₹0")}</strong></div>
        </div>
      </div>

      <div class="qd-sc-card">
        <div class="qd-sec-lbl">P&amp;L Attribution Waterfall (Past 24h)</div>
        <div class="table-wrap">
          <table class="data-table">
            <thead><tr><th>Stage</th><th class="num">Amount (INR)</th><th>Context</th></tr></thead>
            <tbody>${wfRows}</tbody>
          </table>
        </div>
      </div>

      <div class="qd-sc-card">
        <div class="qd-sec-lbl">Strategy &times; Instrument Attribution (Past 24h)</div>
        <div class="table-wrap">
          <table class="data-table">
            <thead><tr><th>Strategy</th><th class="num">Trades</th><th class="num">Win %</th><th class="num">24h Net</th><th class="num">24h R</th><th class="num">Cumulative</th><th>Signal</th></tr></thead>
            <tbody>${stratRows}</tbody>
          </table>
        </div>
      </div>

      ${winStrip}
      ${simDetails}

      <section id="qdSecForensics" class="qd-forensics-wrap">
        <div class="qd-sec-lbl">Tier 3 · On-Demand Deep Forensics</div>
        <details class="qd-details"${state.forensicsExpanded ? " open" : ""}>
          <summary><span class="qd-det-title">Execution &amp; Fee GST Forensics</span><span class="qd-det-preview">${esc(ef.preview || "")}</span></summary>
          <div class="qd-det-body">
            <div>Avg L2 Slippage: <strong>${Number(ef.avg_slippage_bps || 0).toFixed(1)} bps</strong> (Max ${Number(ef.max_slippage_bps || 0).toFixed(1)} bps) · Avg Fee/Trade: <strong>${fmtInr(ef.fee_per_trade_inr || 0)}</strong></div>
            <div>Base Delta Fees: <strong>${fmtInr(ef.base_fees_inr || 0)}</strong> + 18% GST: <strong>${fmtInr(ef.gst_fees_inr || 0)}</strong> = <strong>${fmtInr(ef.total_charges_inr || 0)}</strong> · 8h Funding: <strong>${fmtInr(ef.total_funding_inr || 0, true)}</strong> · Fee-Flipped: <strong>${Number(ef.fee_flipped_count || 0)}</strong></div>
          </div>
        </details>
        <details class="qd-details"${state.forensicsExpanded ? " open" : ""}>
          <summary><span class="qd-det-title">Filter Gate Funnel &amp; Risk Block Logbook</span><span class="qd-det-preview">${esc(gf.preview || "")}</span></summary>
          <div class="qd-det-body">
            <div>Evaluated: <strong>${Number(gf.total_signals || 0)}</strong> · Passed: <strong class="pos">${Number(gf.passed || 0)}</strong> · Blocked: <strong class="neg">${Number(gf.blocked || 0)}</strong> (${Number(gf.block_rate_pct || 0).toFixed(1)}%)</div>
            <ul class="qd-list">${gateReasonList}</ul>
            ${recentBlocksHtml}
          </div>
        </details>
        <details class="qd-details"${state.forensicsExpanded ? " open" : ""}>
          <summary><span class="qd-det-title">Serial Dynamics Forensics</span><span class="qd-det-preview">${esc(sd.preview || "")}</span></summary>
          <div class="qd-det-body">
            <div>First Entries: <strong>${fmtInr((sd.first_entry || {}).net_pnl || 0, true)}</strong> (${Number((sd.first_entry || {}).trades || 0)}t) · Repeat Entries: <strong>${fmtInr((sd.repeat_entry || {}).net_pnl || 0, true)}</strong> (${Number((sd.repeat_entry || {}).trades || 0)}t)</div>
            <div>Post-Win Trades: <strong>${fmtInr((sd.post_win || {}).net_pnl || 0, true)}</strong> (${Number((sd.post_win || {}).trades || 0)}t) · Post-Loss Trades: <strong>${fmtInr((sd.post_loss || {}).net_pnl || 0, true)}</strong> (${Number((sd.post_loss || {}).trades || 0)}t)</div>
          </div>
        </details>
        <details class="qd-details"${state.forensicsExpanded ? " open" : ""}>
          <summary><span class="qd-det-title">Operational Health Audit</span><span class="qd-det-preview">${esc(oa.preview || "")}</span></summary>
          <div class="qd-det-body">
            <div>State: <strong>${esc(oa.badge || "Ops: System Clean")}</strong> · Runtime Errors: <strong>${Number(oa.error_count || 0)}</strong> · WS Warnings: <strong>${Number(oa.warning_count || 0)}</strong> · Open Positions: <strong>${Number(oa.open_positions_count || 0)}</strong> (MTM ${fmtInr(oa.open_unrealized_inr || 0, true)})</div>
            ${opsSampleHtml}
          </div>
        </details>
      </section>
    `;
  }

  function populateDigestArchiveSelect(archive, selectedId) {
    state.digestArchive = archive || [];
    const sel = $("digestSelect");
    if (!state.digestArchive.length) {
      sel.innerHTML = '<option value="">No archived digests</option>';
      return;
    }
    sel.innerHTML = state.digestArchive
      .map((a) => `<option value="${esc(a.digest_id)}" ${a.digest_id === selectedId ? "selected" : ""}>${esc(a.generated_ist)} (${fmtInr(a.net_pnl_inr, true)})</option>`)
      .join("");
  }

  async function openDigestModal(digestId = "") {
    $("digestBackdrop").classList.remove("hidden");
    $("digestPopupCard").classList.add("hidden");
    $("digestModalBody").innerHTML = '<div class="empty-cell">Loading 24h EOD Quant Digest...</div>';
    try {
      if (digestId) {
        const data = await fetch(`/api/digest/${encodeURIComponent(digestId)}`).then((r) => r.json());
        renderDigestModal(data.digest || null);
        if (data.digest && data.digest.digest_id) markDigestSeen(data.digest.digest_id, data.digest.utc_day || "");
      } else {
        const data = await fetch("/api/digest/latest").then((r) => r.json());
        const latest = data.latest || null;
        populateDigestArchiveSelect(data.archive || [], latest ? latest.digest_id : "");
        renderDigestModal(latest);
        if (latest && latest.digest_id) markDigestSeen(latest.digest_id, latest.utc_day || "");
      }
    } catch (err) {
      $("digestModalBody").innerHTML = `<div class="empty-cell">Unable to load digest: ${esc(err.message)}</div>`;
    }
  }

  function closeDigestModal() {
    $("digestBackdrop").classList.add("hidden");
  }

  async function generateFreshDigest() {
    const btn = $("btnDigestGenerate");
    btn.disabled = true;
    btn.textContent = "Generating...";
    try {
      const res = await apiPost("/api/digest/generate", {});
      const d = res.digest || null;
      populateDigestArchiveSelect(res.archive || [], d ? d.digest_id : "");
      renderDigestModal(d);
      if (d && d.digest_id) markDigestSeen(d.digest_id, d.utc_day || "");
      showToast("Fresh 24h EOD Quant Digest generated");
    } catch (err) {
      showToast(`Digest error: ${err.message}`);
    } finally {
      btn.disabled = false;
      btn.textContent = "Refresh 24h";
    }
  }

  // =========================================================================
  // FEED DISCONNECTION ALERT POPUP & BACKGROUND WEB AUDIO CHIMES
  // =========================================================================
  function showFeedPopup(title, body) {
    const pop = $("feedAlertPopup");
    if (!pop || state.feedAlertDismissed) return;
    if ($("feedAlertTitle")) $("feedAlertTitle").textContent = title;
    if ($("feedAlertBody")) $("feedAlertBody").textContent = body;
    pop.classList.remove("hidden");
  }

  function updateFeedAlertPopup(feed) {
    const pop = $("feedAlertPopup");
    if (!pop) return;
    const heartbeat = Number(feed.engine_heartbeat_ms || 0);
    const processed = Number(feed.last_processed_ms || 0);
    if (heartbeat && Date.now() - heartbeat > 15000) {
      showFeedPopup("Engine heartbeat delayed", "The dashboard is responding, but engine updates are overdue.");
      return;
    }
    if (feed.connected && processed && feed.last_data_ts_ms - processed > 30000) {
      showFeedPopup("Tick processing stalled", "Market data is arriving but the engine has stopped processing ticks.");
      return;
    }
    if (feed.cancel_only?.length === 11 && Date.now() - feed.status_checked_ms <= 120000 && feed.ws_connected) {
      pop.classList.add("hidden");
      return;
    }
    const fMode = feed && (feed.mode || (feed.connected ? "ws" : "standby"));
    const isLive = Boolean(feed && feed.connected && fMode !== "standby");
    const lastDataMs = Number((feed && feed.last_data_ts_ms) || 0);
    const staleSec = lastDataMs > 0 ? Math.max(0, Math.round((Date.now() - lastDataMs) / 1000)) : 0;
    const isStale = lastDataMs > 0 && staleSec >= 45;

    if (isLive && !isStale) {
      state.feedDownSinceMs = 0;
      state.feedAlertDismissed = false;
      pop.classList.add("hidden");
      return;
    }

    const nowTs = Date.now();
    if (!state.feedDownSinceMs) state.feedDownSinceMs = nowTs;
    // Wait briefly (4s) before popping up so brief reconnects/restarts do not flicker.
    if (nowTs - state.feedDownSinceMs < 4000) return;

    const title = isStale ? "Market Feed Stale" : "Market Feed Disconnected";
    const detail = isStale
      ? `No fresh Delta ticks received for ${staleSec}s (mode: ${fMode || "unknown"}).`
      : "Live Delta market feed is currently offline or waiting to connect.";
    showFeedPopup(title, detail);
  }

  function ensureAudioCtx() {
    if (!state.audioCtx) {
      const AC = window.AudioContext || window.webkitAudioContext;
      if (!AC) return null;
      state.audioCtx = new AC();
    }
    if (state.audioCtx.state === "suspended") {
      state.audioCtx.resume().catch(() => {});
    }
    return state.audioCtx;
  }

  function playChime(kind) {
    if (!state.soundEnabled) return;
    try {
      const ctx = ensureAudioCtx();
      if (!ctx || ctx.state !== "running") return;
      const now = ctx.currentTime;
      const playTone = (freq, startOffset, duration, peakGain = 0.055, type = "sine") => {
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.type = type;
        osc.frequency.setValueAtTime(freq, now + startOffset);
        gain.gain.setValueAtTime(0.0001, now + startOffset);
        gain.gain.linearRampToValueAtTime(peakGain, now + startOffset + 0.025);
        gain.gain.exponentialRampToValueAtTime(0.0001, now + startOffset + duration);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start(now + startOffset);
        osc.stop(now + startOffset + duration + 0.03);
      };
      if (kind === "open") {
        // Soft ascending two-note chime
        playTone(523.25, 0.0, 0.28, 0.05, "sine");
        playTone(659.25, 0.14, 0.34, 0.055, "sine");
      } else if (kind === "win") {
        // Warm major chord ping
        playTone(523.25, 0.0, 0.48, 0.04, "triangle");
        playTone(659.25, 0.04, 0.48, 0.035, "sine");
        playTone(783.99, 0.08, 0.52, 0.04, "sine");
      } else if (kind === "alert") {
        // Low, gentle double-pulse alert
        playTone(220.0, 0.0, 0.22, 0.06, "sine");
        playTone(196.0, 0.28, 0.30, 0.06, "sine");
      }
    } catch (_e) {}
  }

  function checkChimeTriggers(snap) {
    const posCnt = (snap.positions || []).length;
    const kpis = snap.kpis || {};
    const risk = snap.risk || {};
    const wins = Number(kpis.day_wins || 0);
    const losses = Number(kpis.day_losses || 0);
    const slUsedPct = Number(risk.daily_sl_used_pct || 0);
    const slHigh = slUsedPct > 75;

    const prev = state.prevChimeState;
    state.prevChimeState = { posCnt, wins, losses, slHigh };
    if (!prev) return;

    if (posCnt > prev.posCnt) {
      playChime("open");
    } else if (wins > prev.wins) {
      playChime("win");
    } else if (losses > prev.losses || (slHigh && !prev.slHigh)) {
      playChime("alert");
    }
  }



  function renderLiveTab(snap) {
    const risk = snap.risk || {};
    const kpis = snap.kpis || {};
    const cl = snap.cluster_exposure || {};
    const market = snap.market || {};
    const pausedSet = new Set(risk.paused_underlyings || []);

    const initCap = Number(risk.initial_capital || 0);
    const rollCap = Number(risk.rolling_capital ?? initCap);
    const usableCap = Number(risk.usable_capital ?? 0);
    const openCnt = Number(kpis.open_positions_count ?? (snap.positions || []).length);
    const openUnreal = Number(risk.unrealized_pnl || 0);
    const retPct = Number(risk.return_pct || 0);
    const usablePct = Number(risk.usable_pct || 0);

    $("kpiCapital").textContent = fmtInr(rollCap);
    $("kpiCapitalSub").textContent = `Usable (${usablePct.toFixed(1)}%): ${fmtInr(usableCap)} · Settled vs ${fmtInr(initCap)}: ${retPct >= 0 ? "+" : ""}${retPct.toFixed(1)}%`;

    const realPnl = Number(risk.daily_realized_pnl || 0);
    const dayPnl = Number(risk.daily_total_pnl || 0);
    const dayWins = Number(kpis.day_wins || 0);
    const dayLosses = Number(kpis.day_losses || 0);
    const dayClosed = dayWins + dayLosses;
    const dayWr = Number(kpis.day_win_rate_pct || 0).toFixed(0);
    $("kpiTodayPnl").textContent = fmtInr(dayPnl, true);
    $("kpiTodayPnl").className = "hero-pnl-val " + pnlCls(dayPnl);
    if (openCnt > 0 || Math.abs(openUnreal) >= 0.01) {
      $("kpiTodaySub").textContent = `Settled ${fmtInr(realPnl, true)} + Open gross ${fmtInr(openUnreal, true)} · ${dayWr}% WR`;
    } else {
      $("kpiTodaySub").textContent = `${dayClosed} closed · ${dayWins}W / ${dayLosses}L (${dayWr}% WR)`;
    }
    $("kpiTodayCard").className = "card hero-glass-primary " + (dayPnl > 0 ? "accent-green" : dayPnl < 0 ? "accent-red" : "accent-blue");

    const dbt = kpis.day_by_type || {};
    const futRec = dbt.FUTURES || { trades: 0, wins: 0, losses: 0, realized_pnl: 0, unrealized_pnl: 0, open_count: 0 };
    const optRec = dbt.OPTIONS || { trades: 0, wins: 0, losses: 0, realized_pnl: 0, unrealized_pnl: 0, open_count: 0 };
    const futNet = !optRec.trades && !optRec.open_count && !optRec.realized_pnl ? dayPnl : Number(futRec.realized_pnl || 0) + Number(futRec.unrealized_pnl || 0);
    const optNet = Number(optRec.realized_pnl || 0) + Number(optRec.unrealized_pnl || 0);
    const maxEngAbs = Math.max(Math.abs(futNet), Math.abs(optNet), 1);
    const renderEngineCell = (prefix, rec, netVal) => {
      const pEl = $(`${prefix}Pnl`);
      const bEl = $(`${prefix}Bar`);
      const sEl = $(`${prefix}Sub`);
      if (pEl) {
        pEl.textContent = fmtInr(netVal, true);
        pEl.className = "hero-engine-val " + pnlCls(netVal);
      }
      if (bEl) {
        const pct = Math.abs(netVal) > 0.01 ? Math.max(8, Math.min(100, Math.round((Math.abs(netVal) / maxEngAbs) * 100))) : 0;
        bEl.style.width = `${pct}%`;
        bEl.className = "hero-engine-fill " + (netVal > 0 ? "pos" : netVal < 0 ? "neg" : "");
      }
      if (sEl) {
        const tc = Number(rec.trades || 0);
        const w = Number(rec.wins || 0);
        const l = Number(rec.losses || 0);
        const oc = Number(rec.open_count || 0);
        sEl.textContent = `${tc} closed (${w}W/${l}L) · ${oc} open`;
      }
    };
    renderEngineCell("heroFut", futRec, futNet);
    renderEngineCell("heroOpt", optRec, optNet);

    if ($("kpiRealizedLbl")) $("kpiRealizedLbl").textContent = `Closed Net (${dayClosed}t)`;
    $("kpiRealized").textContent = fmtInr(realPnl, true);
    $("kpiRealized").className = pnlCls(realPnl);
    const hasDayFees = kpis.day_charges_inr !== undefined || kpis.day_funding_inr !== undefined;
    const dayFees = hasDayFees
      ? Number(kpis.day_charges_inr || 0) + Number(kpis.day_funding_inr || 0)
      : Number(kpis.total_charges_inr || 0) + Number(kpis.total_funding_inr || 0);
    if ($("kpiDayFees")) {
      $("kpiDayFees").textContent = fmtInr(dayFees);
      $("kpiDayFees").className = dayFees > 0 ? "neg" : dayFees < 0 ? "pos" : "muted";
    }
    const maxDd = Number(kpis.day_max_dd || 0);
    $("kpiTodayDd").textContent = fmtInr(maxDd);
    $("kpiTodayDd").className = maxDd < 0 ? "neg" : "muted";

    const usedMargin = Number(risk.used_margin || 0);
    const utilPct = Number(risk.util_pct || 0);
    $("kpiMargin").textContent = fmtInr(usedMargin);
    $("kpiUtilPct").textContent = `${utilPct.toFixed(1)}%`;
    const marks = snap.gate_funnel?.blocked_marks_24h || {};
    $("kpiMarginSub").textContent = [
      `Idle ${fmtInr(risk.idle_margin ?? 0)}`,
      `Exposure ${fmtInr(risk.total_notional_inr || 0)} (${Number(risk.effective_leverage || 0).toFixed(2)}×)`,
      risk.paper_allocation_trial ? "Paper sizing trial" : "",
      marks.blocked ? `24h · ${marks.blocked} tracked blocks` : "",
      marks.observed ? `${marks.favorable}/${marks.observed} favorable at 15m (gross)` : ""
    ].filter(Boolean).join(" · ");
    const mAlert = risk.margin_alert || { level: "ok", message: "" };
    setCardAlert("alertMargin", mAlert.level === "ok" ? "" : mAlert.level, mAlert.message || "");

    $("kpiOpenCount").textContent = `${openCnt} Open`;
    $("kpiOpenCount").className = "rail-count-pill" + (openCnt > 0 ? " active" : "");
    $("kpiOpenPnl").textContent = fmtInr(openUnreal, true);
    $("kpiOpenPnl").className = "rail-pnl-big " + pnlCls(openUnreal);
    const uc = kpis.universe_counts || {};
    const paperCntU = Number(uc.paper_strats || 0);
    const shadowCntU = Number(uc.shadow_strats || 0);
    const paperFutU = Number(uc.paper_fut || 0);
    const paperOptU = Number(uc.paper_opt || 0);
    if ($("kpiOpenSub")) $("kpiOpenSub").textContent = `${paperCntU} paper · ${paperFutU} Fut (Dyn Isolated) + ${paperOptU} Opt (+${shadowCntU} shadow)`;
    if ($("btnLtypeAll")) $("btnLtypeAll").textContent = `All Paper (${paperCntU})`;
    if ($("btnLtypeFut")) $("btnLtypeFut").textContent = `Futures (${paperFutU})`;
    if ($("btnLtypeOpt")) $("btnLtypeOpt").textContent = `Options (${paperOptU})`;
    if ($("btnLgroupAll") && uc.total != null) $("btnLgroupAll").textContent = `All (${uc.total})`;
    if ($("btnLgroupCrypto") && uc.crypto != null) $("btnLgroupCrypto").textContent = `Crypto (${uc.crypto})`;
    if ($("btnLgroupRwa") && uc.rwa != null) $("btnLgroupRwa").textContent = `Metals & RWA (${uc.rwa})`;
    if ($("btnTgroupAll") && uc.total != null) $("btnTgroupAll").textContent = `All (${uc.total})`;
    if ($("btnTgroupCrypto") && uc.crypto != null) $("btnTgroupCrypto").textContent = `Crypto (${uc.crypto})`;
    if ($("btnTgroupRwa") && uc.rwa != null) $("btnTgroupRwa").textContent = `Metals & RWA (${uc.rwa})`;
    if ($("btnBookShadow") && uc.shadow_strats != null) $("btnBookShadow").textContent = `Shadow (${shadowCntU}S)`;
    const openCardEl = $("kpiOpenPnl").closest(".rail-card");
    if (openCardEl) {
      openCardEl.className = "card rail-card " + (openCnt === 0 ? "accent-blue" : openUnreal < 0 ? "accent-red" : "accent-green");
    }

    const remBuf = Number(risk.daily_sl_remaining_inr ?? 0);
    const usedPct = Number(risk.daily_sl_used_pct ?? 0);
    const openRisk = Number(risk.open_risk_at_stop_inr || 0);
    const openRiskCap = Number(risk.open_risk_cap_inr || 0);
    const openRiskPct = Number(risk.open_risk_pct ?? risk.open_risk_util_pct ?? 0);
    $("kpiLossBuf").textContent = fmtInr(remBuf);
    $("kpiLossBuf").className = "rail-val " + (usedPct > 70 ? "neg" : usedPct > 35 ? "warn" : "pos");
    $("kpiLossBufSub").textContent = openRiskCap > 0
      ? `${usedPct.toFixed(0)}% SL used · Open risk ${openRiskPct.toFixed(0)}%: ${fmtInr(openRisk)} / ${fmtInr(openRiskCap)}`
      : `${usedPct.toFixed(0)}% SL used · Open risk: ${fmtInr(openRisk)} (10% Daily SL only)`;
    const slCardEl = $("kpiLossBuf").closest(".rail-card");
    if (slCardEl) {
      slCardEl.className = "card rail-card " + (usedPct >= 75 ? "accent-red" : usedPct >= 35 ? "accent-amber" : "accent-green");
    }
    const slFillEl = $("slRiskFill");
    if (slFillEl) {
      const meterPct = Number(risk.meter_pct ?? 0);
      slFillEl.style.width = `${meterPct.toFixed(1)}%`;
      slFillEl.className = "sl-progress-fill " + (meterPct >= 75 ? "tone-red" : meterPct >= 45 ? "tone-amber" : "tone-green");
    }
    if (usedPct >= 75) setCardAlert("alertDailySl", "red", `SL buffer critical (${usedPct.toFixed(0)}% used)`);
    else if (usedPct >= 45) setCardAlert("alertDailySl", "amber", `Drawdown watch (${usedPct.toFixed(0)}% used)`);
    else setCardAlert("alertDailySl", "", "");

    // Desk Pulse & Streak (#kpiCorr DOM ID preserved — backend canonical kpis.desk_streak)
    const ft = snap.funding_telemetry || {};
    const ds = kpis.desk_streak || { label: "Even (0)", tone: "", last_closed_ts_ms: 0, streak_lock_count: 0 };
    const lockCnt = Number(ds.streak_lock_count || 0);
    const fundCountdown = ft.countdown_label ? `Fund ${ft.countdown_label}` : `Next ${ft.next_settlement_utc || "--"}`;
    const kpiCorrEl = $("kpiCorr");
    if (kpiCorrEl) {
      kpiCorrEl.textContent = `${ds.label || "Even (0)"} · ${fundCountdown}`;
      kpiCorrEl.className = "rail-val " + (ds.tone || "");
    }
    const pulseSubEl = $("kpiPulseSub");
    if (pulseSubEl) {
      let lastAgo = "No closed trades yet";
      if (ds.last_closed_ts_ms) {
        const diffMin = Math.max(0, Math.round((Date.now() - Number(ds.last_closed_ts_ms)) / 60000));
        lastAgo = diffMin < 1 ? "Just now" : diffMin < 60 ? `${diffMin}m ago` : `${Math.floor(diffMin / 60)}h ${diffMin % 60}m ago`;
      }
      pulseSubEl.textContent = `Last closed: ${lastAgo} · ${lockCnt ? `${lockCnt} streak-locked` : "0 streak locks"}`;
    }

    const openReward = Number(risk.open_reward_at_target_inr || 0);
    const effLev = Number(risk.effective_leverage || 0);
    const portRr = Number(risk.portfolio_rr || 0);
    if ($("capBarMarginVal")) $("capBarMarginVal").textContent = `${fmtInr(usedMargin)} / ${fmtInr(usableCap)} (${utilPct.toFixed(1)}%)`;
    if ($("capBarMarginFill")) $("capBarMarginFill").style.width = `${Math.min(100, Math.max(0, utilPct))}%`;
    if ($("capBarLeverageVal")) $("capBarLeverageVal").textContent = `${effLev.toFixed(2)}x`;
    if ($("capBarOpenRiskVal")) {
      $("capBarOpenRiskVal").textContent = openRiskCap > 0
        ? `${fmtInr(openRisk)} / ${fmtInr(openRiskCap)}`
        : `${fmtInr(openRisk)} (No Cap)`;
    }
    if ($("capBarOpenRiskPill")) {
      if (openRiskCap > 0) {
        $("capBarOpenRiskPill").textContent = `${openRiskPct.toFixed(0)}%`;
        $("capBarOpenRiskPill").className = "pill " + (openRiskPct >= 85 ? "pill-red" : openRiskPct >= 60 ? "pill-amber" : "pill-green");
      } else {
        $("capBarOpenRiskPill").textContent = "SL Only";
        $("capBarOpenRiskPill").className = "pill pill-muted";
      }
    }
    if ($("capBarOpenRewardVal")) $("capBarOpenRewardVal").textContent = fmtInr(openReward, true);
    if ($("capBarPortfolioRr")) $("capBarPortfolioRr").textContent = portRr > 0 ? `${portRr.toFixed(2)} : 1` : "—";

    // Upgrade 2: Funding Rate Crowding & Next 8h Settlement Strip (inside collapsible Telemetry Details)
    if ($("fundingCountdownPill")) $("fundingCountdownPill").textContent = `Next ${ft.next_settlement_utc || "--:-- UTC"} (${ft.countdown_label || "--"})`;
    const proj = Number(ft.projected_net_inr || 0);
    if ($("fundingProjectedPill")) {
      $("fundingProjectedPill").textContent = `Projected: ${fmtInr(proj, true)}`;
      $("fundingProjectedPill").className = "pill " + (proj > 0 ? "pill-green" : proj < 0 ? "pill-amber" : "pill-muted");
    }
    if ($("fundingStripItems")) $("fundingStripItems").innerHTML = (ft.instruments || [])
      .map((it) => {
        const cls = it.crowding === "LONG_CROWDED" ? "crowded-long" : it.crowding === "SHORT_CROWDED" ? "crowded-short" : "";
        const tag = it.crowding === "LONG_CROWDED" ? "LONG CROWD" : it.crowding === "SHORT_CROWDED" ? "SHORT CROWD" : "";
        return `<span class="funding-chip ${cls}"><strong>${esc(it.underlying)}</strong><span>${Number(it.funding_pct || 0).toFixed(4)}%</span><span class="muted">(${Number(it.annualized_apr_pct || 0).toFixed(1)}% APR)</span>${tag ? `<span class="pill ${it.crowding === "LONG_CROWDED" ? "pill-red" : "pill-green"}">${tag}</span>` : ""}</span>`;
      })
      .join("");

    // Upgrade 5: Options ATM & 2h Expiry Roll Strip
    const opts = snap.options_telemetry || [];
    if ($("telemetrySummaryMeta")) {
      $("telemetrySummaryMeta").textContent = `Next ${ft.next_settlement_utc || "--:-- UTC"} (${ft.countdown_label || "--"}) · ${opts.length} opt chains`;
    }
    if ($("optionsRollGrid")) $("optionsRollGrid").innerHTML = opts
      .map((o) => {
        const hCut = o.hours_to_roll_cutoff;
        const rollBadge = hCut == null
          ? '<span class="pill pill-muted">Syncing expiry</span>'
          : hCut <= 2.0
            ? `<span class="pill pill-amber">Roll cutoff ${hCut.toFixed(1)}h</span>`
            : `<span class="pill pill-green">Roll in ${hCut.toFixed(1)}h</span>`;
        return `
          <div class="opt-roll-box">
            <div class="opt-roll-top">
              <strong>${esc(o.underlying)} ATM ${o.strike ? "$" + fmtPx(o.strike) : ""}</strong>
              ${rollBadge}
            </div>
            <div class="opt-roll-legs">
              <div class="opt-leg"><span title="${esc(o.ce_symbol)}">CE · ${esc(o.ce_symbol)}</span><strong>${o.ce_mark != null ? "$" + fmtPx(o.ce_mark) : "—"}</strong></div>
              <div class="opt-leg"><span title="${esc(o.pe_symbol)}">PE · ${esc(o.pe_symbol)}</span><strong>${o.pe_mark != null ? "$" + fmtPx(o.pe_mark) : "—"}</strong></div>
            </div>
          </div>`;
      })
      .join("");


    // 11 Instrument Lane Cards -> "Hot Setup Radar"
    const byUnd = (snap.attribution && snap.attribution.by_underlying) || [];
    const strats = snap.strategies || [];
    const allPos = snap.positions || [];
    const scannerAll = snap.scanner || [];
    const visibleUnd = byUnd.filter((u) => state.liveGroup === "ALL" || u.group === state.liveGroup);

    $("laneCardsGrid").innerHTML = visibleUnd
      .map((u) => {
        const m = market[u.underlying] || {};
        const isPaused = pausedSet.has(u.underlying);
        const myAllStrats = strats.filter(
          (s) => s.underlying === u.underlying && (state.liveType === "ALL" || s.instrument_type === state.liveType)
        );
        const myStrats = myAllStrats.filter((s) => String(s.lifecycle_state || "PAPER").toUpperCase() !== "SHADOW");
        const myShadowCnt = myAllStrats.length - myStrats.length;
        const totalTrades = Number(u.trades || 0);
        const wins = Number(u.wins || 0);
        const losses = Number(u.losses ?? 0);
        const net = Number(u.total_net_inr ?? u.net_pnl ?? 0);
        const wr = Number(u.win_rate_pct ?? 0).toFixed(0);
        const fnd = m.funding_rate != null ? `${(Number(m.funding_rate) * 100).toFixed(4)}%` : "—";

        const posOnU = allPos.filter((p) => p.underlying === u.underlying);
        const openByStrat = new Map();
        posOnU.forEach((p) => {
          openByStrat.set(p.strategy_id, (openByStrat.get(p.strategy_id) || 0) + Number(p.unrealized_pnl || 0));
        });
        const myScan = scannerAll.filter((r) => r.underlying === u.underlying);
        const isOffSession =
          posOnU.length === 0 &&
          myScan.length > 0 &&
          myScan.every((r) => r.status === "OFF_SESSION");
        const armedScan = myScan.find(
          (r) =>
            r.status === "SCANNING" &&
            r.lifecycle_state !== "SHADOW" &&
            !/warm/i.test(r.state_note || "") &&
            (Number(r.bars || 0) >= 5 || r.regime_1h === "BULL" || r.regime_1h === "BEAR")
        );
        const anyScan = myScan.find((r) => r.status === "SCANNING" && r.lifecycle_state !== "SHADOW");

        let radarStateCls = isOffSession ? "off-session" : "calm";
        let badgeCls = isOffSession ? "off-session-lbl" : "calm-lbl";
        let badgeText = isOffSession ? "OFF SESSION · Closed" : isPaused ? "PAUSED · Entries halted" : "IDLE · Watching bars";
        let badgeRightHtml = "";
        let liveInLoss = false;
        const heldRows = posOnU.map(p => {
          const isCondorProxy = p.strategy_id.includes("iron_condor");
          const phase = p.partial_taken ? "Runner" : p.trail_active ? "Trailing" : "Open";
          const stopRisk = p.stop_risk_inr == null ? "—" : fmtInr(p.stop_risk_inr);
          return `<section class="position-detail">
            <div><strong>${esc(p.side)} × ${Number(p.qty)} · ${isCondorProxy ? "Single leg" : esc(p.instrument_type)}</strong>
            <span>${phase} · ${fmtHold(p.opened_ts_ms)}</span></div>
            <div><span>Entry → last</span><strong>${fmtPx(p.entry_price)} → ${fmtPx(p.last_price)}</strong></div>
            <div><span>Stop / target</span><strong>${p.stop_price ? fmtPx(p.stop_price) : "—"} / ${p.target_price ? fmtPx(p.target_price) : "—"}</strong></div>
            <div><span>Margin / stop risk</span><strong>${fmtInr(p.margin_used_inr)} / ${stopRisk}</strong></div>
            <div title="Open P&L less remaining entry fees plus funding. Exit costs excluded."><span>After fees & funding*</span>
              <strong class="${pnlCls(p.pnl_before_exit_inr)}">${fmtInr(p.pnl_before_exit_inr, true)}</strong></div>
            <small>*Before exit costs · ${esc(p.strategy_id)}</small>
          </section>`;
        }).join("");
        const hasLivePos = posOnU.length > 0 || myScan.some((r) => r.status === "IN_POSITION");
        if (hasLivePos) {
          if (posOnU.length > 0) {
            const allLong = posOnU.every((p) => p.side === "BUY");
            const allShort = posOnU.every((p) => p.side === "SELL");
            const dirTxt = allLong ? "IN LONG" : allShort ? "IN SHORT" : `IN ${posOnU.length} LIVE`;
            const openPnl = Number(u.open_pnl_inr ?? 0);
            const rVal = Number(u.portfolio_r_multiple ?? 0);
            liveInLoss = openPnl < 0;
            radarStateCls = liveInLoss ? "hot-inpos-loss" : "hot-inpos";
            badgeCls = liveInLoss ? "inpos-loss" : "inpos";
            badgeText = `${dirTxt} · ${rVal >= 0 ? "+" : ""}${rVal.toFixed(2)}R`;
            badgeRightHtml = `<span class="lane-badge-pnl ${openPnl >= 0 ? "pos" : "neg"}" title="Live open trades unrealized P&L for ${esc(u.underlying)}">Open ${fmtInr(openPnl, true)}</span>`;
          } else {
            liveInLoss = net < 0;
            radarStateCls = liveInLoss ? "hot-inpos-loss" : "hot-inpos";
            badgeCls = liveInLoss ? "inpos-loss" : "inpos";
            badgeText = "IN POSITION · Live";
          }
        } else if (!isOffSession && !isPaused && armedScan) {
          radarStateCls = "hot-scanning";
          badgeCls = "scanning";
          const tfTxt = fmtTf(armedScan.timeframe_min || 15);
          const regTxt = armedScan.regime_1h && armedScan.regime_1h !== "—" ? armedScan.regime_1h : "Active";
          const noteTxt = armedScan.state_note && !/warm/i.test(armedScan.state_note) ? ` · ${armedScan.state_note}` : "";
          badgeText = `SCANNING · ${tfTxt} ${regTxt}${noteTxt}`;
        } else if (!isOffSession && !isPaused && anyScan) {
          badgeText = `${fmtTf(anyScan.timeframe_min || 15)} · ${anyScan.state_note || "Warming up"}`;
        } else if (!isOffSession && myScan.some((r) => r.status === "STREAK_LOCK")) {
          badgeText = "STREAK LOCK · Cooldown";
        } else if (isOffSession || myScan.some((r) => r.status === "OFF_SESSION")) {
          badgeText = "OFF SESSION · Closed";
        }

        const tickFresh = m.ts_ms && Date.now() - m.ts_ms < 15000;
        const bookFresh = m.book_ts_ms && Date.now() - m.book_ts_ms < 15000;
        if (!hasLivePos && !isPaused && !myStrats.some(s => s.enabled)) {
          badgeText = "No enabled paper strategies";
        }
        const pillsHtml = myStrats
          .map((s) => {
            const shortName = s.strategy_id.replace(`${u.underlying.toLowerCase()}_`, "").replace("_sh_", "_trial_").replace(/_/g, " ");
            const tagCls = s.instrument_type === "OPTIONS" ? "opt" : "fut";
            const isLive = openByStrat.has(s.strategy_id);
            const liveStratPnl = isLive ? Number(openByStrat.get(s.strategy_id) || 0) : 0;
            const livePillCls = liveStratPnl < 0 ? "on live-loss" : "on live";
            const pillStateCls = isLive ? livePillCls : s.enabled ? "on idle" : "off";
            const stateHint = isLive ? `PAPER OPEN (${fmtInr(liveStratPnl, true)})` : s.enabled ? "STANDBY" : "OFF";
            const pr = s.params || {};
            const ordTag = pr.order_type === "MAKER" ? " · MKR" : "";
            const szTag = pr.size_mult && Number(pr.size_mult) !== 1 ? ` · ${Number(pr.size_mult).toFixed(1)}x` : "";
            return `<button type="button" class="strat-pill ${pillStateCls}" data-toggle-strat="${esc(s.strategy_id)}" title="Click to toggle ${esc(s.strategy_id)} (${stateHint}${ordTag}${szTag})">
              <span class="strat-pill-main"><span class="strat-dot"></span><span class="strat-pill-name">${esc(shortName)}</span></span>
              <span class="type-tag ${tagCls}">${s.instrument_type === "OPTIONS" ? "OPT" : "FUT"}</span>
            </button>`;
          })
          .join("") + (myShadowCnt > 0 && myStrats.length === 0 ? `<span class="pill pill-muted">${myShadowCnt} shadow only</span>` : myShadowCnt > 0 ? `<span class="pill pill-muted" title="${myShadowCnt} SHADOW cartridges monitored in shadow_desk.db">+${myShadowCnt}S</span>` : "");

        const cardAccentCls = isOffSession
          ? ""
          : isPaused
            ? "accent-amber"
            : hasLivePos
              ? (liveInLoss ? "accent-red" : "accent-green")
              : armedScan
                ? "accent-blue"
                : net > 0
                  ? "accent-green"
                  : net < 0
                    ? "accent-red"
                    : "";

        return `
          <div class="card lane-card ${radarStateCls} ${cardAccentCls}" data-und="${esc(u.underlying)}">
            <div class="lane-status-badge ${badgeCls}" title="${esc(badgeText)}"><span class="lane-status-main">${esc(badgeText)}</span>${badgeRightHtml}</div>
            <div class="lane-top">
              <div>
                <div class="lane-name">${esc(u.underlying)}</div>
                <div class="lane-cap-note">${u.group === "RWA_METALS" ? "Metals & RWA" : "Crypto Perp"}${u.options_enabled ? " + Options" : ""}</div>
              </div>
              <div style="display:flex;gap:6px;align-items:center">
                <button type="button" class="pill ${isPaused ? "pill-amber" : "pill-muted"}" style="cursor:pointer" data-pause-und="${esc(u.underlying)}" title="${isPaused ? "Resume entries on " + esc(u.underlying) : "Pause new entries on " + esc(u.underlying)}">${isPaused ? "Paused" : "Pause"}</button>
                <span class="pill ${u.open_positions > 0 ? (liveInLoss ? "pill-red" : "pill-green") : "pill-muted"}">${u.open_positions} open</span>
              </div>
            </div>
            <div class="lane-spark-row">
              <span class="lane-spot-chip">${m.ltp ? fmtPx(m.ltp) : "—"}${tickFresh ? "" : " · stale"}</span>
              <div class="lane-spark-wrap"><canvas data-spark="${esc(u.underlying)}"></canvas></div>
            </div>
            ${bookFresh ? `<div class="lane-cap-note">Bid ${fmtPx(m.bid)} × ${m.bid_qty} · Ask ${fmtPx(m.ask)} × ${m.ask_qty} (5-level depth)</div>` : ""}
            <div class="lane-pnl-row">
              <div class="lane-pnl ${pnlCls(net)}">${fmtInr(net, true)}</div>
              <div class="lane-cap-note">Fund ${fnd}</div>
            </div>
            <div class="lane-meta-grid">
              <div class="lane-meta-item" title="Win rate: ${wr}%"><span>Trades · W / L</span><strong>${totalTrades} · <span class="wl-win">${wins}W</span> / <span class="wl-loss">${losses}L</span></strong></div>
              <div class="lane-meta-item"><span>Fees + Funding</span><strong>${fmtInr((u.charges || 0) + (u.funding_paid || 0))}</strong></div>
            </div>
            ${heldRows}
            <div class="strat-strip">${pillsHtml}</div>
          </div>`;
      })
      .join("");

    if (window.DeskCharts) {
      document.querySelectorAll("canvas[data-spark]").forEach((cv) => {
        const u = cv.getAttribute("data-spark");
        const pts = ((market[u] || {}).sparkline) || [];
        const key = `${pts.length}:${pts[0] ?? ""}:${pts[pts.length - 1] ?? ""}`;
        if (state.sparkCache[u] !== key || !cv.width) {
          state.sparkCache[u] = key;
          window.DeskCharts.drawSparkline(cv, pts);
        }
      });
    }

    // Open Positions (with R / MFE column)
    const pos = (snap.positions || []).filter((p) => {
      const grp = isRwa(p.underlying) ? "RWA_METALS" : "CRYPTO";
      if (state.liveGroup !== "ALL" && grp !== state.liveGroup) return false;
      if (state.liveType !== "ALL" && (p.instrument_type || "FUTURES") !== state.liveType) return false;
      return true;
    });
    $("openPosBadge").textContent = `${pos.length} open`;
    $("openPosBody").innerHTML = pos.length
      ? pos
          .map((p) => {
            const rVal = Number(p.r_multiple || 0);
            const mfeVal = Number(p.mfe_pct || 0);
            const isBuy = String(p.side || "BUY").toUpperCase() === "BUY";
            const isOpt = String(p.instrument_type || "FUTURES").toUpperCase() === "OPTIONS";
            const typeShort = isOpt ? "OPT" : "FUT";
            const dirWord = isBuy ? "LONG" : "SHORT";
            const qty = Number(p.qty || 0);
            const notional = Number(p.notional_inr || 0);
            const levX = Number(p.leverage_x || 1);
            const marginUsed = Number(p.margin_used_inr || 0);
            const levLabel = isOpt ? (isBuy ? "Premium" : "Est. collateral") : `${levX.toFixed(1)}x Margin`;
            return `
          <tr data-pid="${esc(p.position_id)}">
            <td><strong>${esc(p.instrument_key)}</strong><div class="sub-cell"><span class="side-pill ${isBuy ? "side-pill-long" : "side-pill-short"}">${typeShort} · ${dirWord}</span> · ×${qty}</div></td>
            <td>${esc(p.underlying)}</td>
            <td>${esc(p.strategy_id)}<div class="sub-cell">${p.partial_taken ? "Runner · " : ""}${p.trail_active ? "Trailing" : "Initial management"}</div></td>
            <td class="num"><strong>${fmtInr(marginUsed)}</strong><div class="sub-cell">${levLabel} · ${fmtInr(notional)} notional</div>
            <div class="sub-cell">Stop risk ${p.stop_risk_inr == null ? "—" : fmtInr(p.stop_risk_inr)}</div></td>
            <td>${buildPriceRail(p)}</td>
            <td class="num"><span class="${pnlCls(rVal)}">${rVal >= 0 ? "+" : ""}${rVal.toFixed(2)}R</span><div class="sub-cell">MFE ${mfeVal.toFixed(2)}%</div></td>
            <td class="num ${pnlCls(p.funding_accrued)}">${fmtInr(p.funding_accrued, true)}</td>
            <td class="num">${fmtHold(p.opened_ts_ms)}</td>
            <td class="num ${pnlCls(p.unrealized_pnl)}"><strong>${fmtInr(p.unrealized_pnl, true)}</strong>
            <div class="sub-cell" title="Includes entry charges and accrued funding. Excludes exit fees and slippage.">Before exit ${fmtInr(p.pnl_before_exit_inr, true)}</div>
            <div class="sub-cell">Entry fees ${fmtInr(p.entry_charges)} · ${Number(p.entry_slippage_bps || 0).toFixed(1)} bps slip</div></td>
            <td class="num"><button class="btn btn-sm btn-danger-subtle btn-close-pos" data-pid="${esc(p.position_id)}" type="button">Exit</button></td>
          </tr>`;
          })
          .join("")
      : '<tr><td colspan="10" class="empty-cell">No open positions right now.</td></tr>';

    // Market Radar (L2 Microstructure) + wide-spread radar alert
    let maxSpread = 0;
    let wideSym = "";
    visibleUnd.forEach((u) => {
      const sp = Number(((market[u.underlying] || {}).spread_bps) || 0);
      if (sp > maxSpread) {
        maxSpread = sp;
        wideSym = u.underlying;
      }
    });
    if (maxSpread >= 40) setCardAlert("alertRadar", "red", `Wide spread: ${wideSym} ${maxSpread.toFixed(1)} bps`);
    else if (maxSpread >= 25) setCardAlert("alertRadar", "amber", `Spread watch: ${wideSym} ${maxSpread.toFixed(1)} bps`);
    else setCardAlert("alertRadar", "", "");

    $("radarCountPill").textContent = `${visibleUnd.length} instruments`;
    $("radarIndexGrid").innerHTML = visibleUnd
      .map((u) => {
        const m = market[u.underlying] || {};
        const ltp = Number(m.ltp || 0);
        const flash = "";
        if (ltp > 0) state.prevPrices[u.underlying] = ltp;
        const bq = Number(m.bid_qty || 0);
        const aq = Number(m.ask_qty || 0);
        const hasDepth = bq > 0 || aq > 0;
        const bidPct = Number(m.bid_depth_pct ?? 50);
        const depthText = hasDepth ? `${bq} / ${aq}` : "—";
        const basisTone = m.basis_tone || pnlCls(m.basis_bps);
        return `
          <div class="radar-index-box">
            <div class="radar-index-head">
              <div class="radar-index-title">${esc(u.underlying)} <span class="type-tag ${u.options_enabled ? "opt" : "fut"}">${u.options_enabled ? "FUT+OPT" : "FUT"}</span></div>
              <div class="radar-spot-wrap"><span class="radar-spot-lbl">LTP</span><span class="radar-spot-val ${flash}">${fmtPx(ltp)}</span></div>
            </div>
            <table class="radar-mini-table">
              <tbody>
                <tr><td>Bid / Ask</td><td class="num">${fmtPx(m.bid)} / ${fmtPx(m.ask)}</td></tr>
                <tr><td>Spread</td><td class="num">${Number(m.spread_bps || 0).toFixed(1)} bps</td></tr>
                <tr><td>Basis (Mark-Spot)</td><td class="num ${basisTone}">${Number(m.basis_bps || 0) >= 0 ? "+" : ""}${Number(m.basis_bps || 0).toFixed(1)} bps</td></tr>
                <tr><td>L2 Depth</td><td class="num"><div class="depth-cell"><span>${depthText}</span><div class="depth-bar"><div class="depth-bid-seg" style="width:${bidPct}%"></div><div class="depth-ask-seg" style="width:${100 - bidPct}%"></div></div></div></td></tr>
                <tr><td>8h Funding</td><td class="num">${m.funding_rate != null ? (Number(m.funding_rate) * 100).toFixed(4) + "%" : "—"}</td></tr>
              </tbody>
            </table>
          </div>`;
      })
      .join("");
  }

  function filterTrades(trades, opts = {}, snap = null) {
    const now = Date.now();
    const todayUtc = (snap && snap.utc_day) || (state.latest && state.latest.utc_day) || new Date().toISOString().slice(0, 10);
    const ignoreUndStrat = Boolean(opts && opts.ignoreUndStrat);
    return (trades || []).filter((t) => {
      const closedMs = Number(t.closed_ts_ms || 0);
      const dayIso = new Date(closedMs).toISOString().slice(0, 10);
      if (state.tradeDayFilter && dayIso !== state.tradeDayFilter) return false;
      if (state.tradeRange === "TODAY" && dayIso !== todayUtc) return false;
      if (state.tradeRange === "7D" && now - closedMs > 7 * 86400_000) return false;
      if (state.tradeRange === "30D" && now - closedMs > 30 * 86400_000) return false;
      const grp = ["XAUT", "SLVON", "CRUDE"].includes((t.underlying || "").toUpperCase()) ? "RWA_METALS" : "CRYPTO";
      if (state.tradeGroup !== "ALL" && grp !== state.tradeGroup) return false;
      if (state.tradeType !== "ALL" && (t.instrument_type || "FUTURES") !== state.tradeType) return false;
      if (!ignoreUndStrat) {
        if (state.tradeUnderlying !== "ALL" && t.underlying !== state.tradeUnderlying) return false;
        if (state.tradeStrategy !== "ALL" && t.strategy_id !== state.tradeStrategy) return false;
      }
      if (state.tradeQuickView === "WIN" && Number(t.net_pnl) <= 0) return false;
      if (state.tradeQuickView === "BIG_WIN" && Number(t.net_pnl) < 500) return false;
      if (state.tradeQuickView === "LOSS" && Number(t.net_pnl) >= 0) return false;
      if (state.tradeQuickView === "HIGH_SLIP" && Number(t.slippage_bps || 0) <= 20) return false;
      return true;
    });
  }

  function renderTradesTab(snap) {
    const paperTrades = snap.trades || [];
    const shadowTrades = snap.shadow_trades || [];
    const shadowPos = snap.shadow_positions || [];
    const isShadowMode = state.tradeBookMode === "SHADOW";
    const sourceTrades = isShadowMode ? shadowTrades : paperTrades;
    const filtered = filterTrades(sourceTrades, {}, snap);
    const summaryKey = [
      state.tradeBookMode, state.tradeRange, state.tradeGroup, state.tradeType,
      state.tradeQuickView, state.tradeUnderlying, state.tradeStrategy, state.tradeDayFilter,
      snap.kpis?.total_trades_all_time ?? paperTrades.length,
    ].join("|");
    if (state.tradeSummaryKey !== summaryKey && !state.tradeSummaryLoading) {
      state.tradeSummaryKey = summaryKey;
      state.tradeSummaryLoading = true;
      const qs = new URLSearchParams({
        book: state.tradeBookMode,
        range: state.tradeRange,
        group: state.tradeGroup,
        type: state.tradeType,
        qview: state.tradeQuickView || "",
        underlying: state.tradeUnderlying,
        strategy: state.tradeStrategy,
        day: state.tradeDayFilter || "",
      });
      fetch(`/api/trades/summary?${qs.toString()}`, { cache: "no-store" })
        .then((r) => (r.ok ? r.json() : null))
        .then((data) => {
          state.tradeSummaryLoading = false;
          if (data) {
            state.tradeSummary = data;
            if (state.latest) renderTradesTab(state.latest);
          }
        })
        .catch(() => { state.tradeSummaryLoading = false; });
    }

    const totalAllCount = Number(snap.kpis?.total_trades_all_time ?? paperTrades.length);
    if ($("btnAllTrades")) {
      $("btnAllTrades").textContent = `All Trades (${totalAllCount})`;
      const isAllPaperActive =
        !isShadowMode &&
        state.tradeRange === "ALL" &&
        state.tradeGroup === "ALL" &&
        state.tradeType === "ALL" &&
        state.tradeUnderlying === "ALL" &&
        state.tradeStrategy === "ALL" &&
        !state.tradeQuickView &&
        !state.tradeDayFilter;
      $("btnAllTrades").classList.toggle("active", isAllPaperActive);
    }

    const sum = state.tradeSummary || {};
    const net = Number(sum.net_pnl ?? snap.risk?.cumulative_realized_pnl ?? 0);
    const fees = Number(sum.charges ?? snap.kpis?.total_charges_inr ?? 0);
    const totCnt = Number(sum.trades_count ?? totalAllCount);
    const wins = Number(sum.wins ?? 0);
    const wr = Number(sum.win_rate_pct ?? snap.kpis?.win_rate_pct ?? 0).toFixed(1);
    const avgSlip = Number(sum.avg_slip_bps ?? 0).toFixed(1);
    const rangeLabel = state.tradeRange === "TODAY" ? "Today UTC" : state.tradeRange === "7D" ? "7D" : state.tradeRange === "30D" ? "30D" : "Overall";

    $("journalSummaryGrid").innerHTML = `
      <div class="card kpi-card clickable-kpi ${net >= 0 ? "accent-green" : "accent-red"}" data-kpi-jump="all" title="Click to open trade rows below"><div class="kpi-label">${isShadowMode ? "Shadow Net P&amp;L" : "All / Filtered Net P&amp;L"}</div><div class="kpi-value ${pnlCls(net)}">${fmtInr(net, true)}</div><div class="kpi-sub">${rangeLabel} · ${totCnt} trades &darr;</div></div>
      <div class="card kpi-card clickable-kpi accent-blue" data-kpi-jump="win" title="Click to filter Winners &amp; view trade rows"><div class="kpi-label">Win Rate</div><div class="kpi-value">${wr}%</div><div class="kpi-sub"><span class="pos">${wins}W</span> / <span class="neg">${Math.max(0, totCnt - wins)}L</span>${state.tradeQuickView === "WIN" ? " · Winners" : ""}</div></div>
      <div class="card kpi-card clickable-kpi accent-amber" data-kpi-jump="rows" title="Click to scroll to trade rows"><div class="kpi-label">Delta Fees + 18% GST</div><div class="kpi-value">${fmtInr(fees)}</div><div class="kpi-sub">${isShadowMode ? "Simulated shadow charges" : "All-in realized charges"}</div></div>
      <div class="card kpi-card clickable-kpi" data-kpi-jump="slip" title="Click to filter Slip &gt;20bps &amp; view trade rows"><div class="kpi-label">Avg L2 Slippage</div><div class="kpi-value">${avgSlip} bps</div><div class="kpi-sub">${esc(state.tradeDayFilter ? "Day: " + state.tradeDayFilter : (state.tradeStrategy !== "ALL" ? state.tradeStrategy : state.tradeUnderlying !== "ALL" ? state.tradeUnderlying : (state.tradeQuickView || `${rangeLabel} · ${state.tradeType === "ALL" ? "All types" : state.tradeType}`)))}</div></div>
    `;

    // 2-Step Clean Drill-Down: Step 1 Instruments -> Step 2 Strategies -> Step 3 Trades (canonical backend maps)
    const allStrats = snap.strategies || [];
    const rawByUnd = (snap.attribution && snap.attribution.by_underlying) || [];
    const undStatsMap = sum.by_underlying || Object.fromEntries(rawByUnd.map((r) => [r.underlying, r]));
    const stratStatsMap = sum.by_strategy || Object.fromEntries(((snap.attribution && snap.attribution.by_strategy) || []).map((r) => [r.strategy_id, r]));

    const visibleUnds = rawByUnd.filter((u) => state.tradeGroup === "ALL" || u.group === state.tradeGroup);
    const activeStratObj = state.tradeStrategy !== "ALL" ? allStrats.find((s) => s.strategy_id === state.tradeStrategy) : null;
    const drillUnd = state.tradeUnderlying !== "ALL"
      ? state.tradeUnderlying
      : (activeStratObj ? activeStratObj.underlying : "");

    const hasAnyPerfFilter = Boolean(drillUnd || state.tradeStrategy !== "ALL");
    if ($("btnPerfClear")) $("btnPerfClear").classList.toggle("hidden", !hasAnyPerfFilter);
    if ($("perfMatrixSub")) {
      $("perfMatrixSub").textContent = state.tradeStrategy !== "ALL"
        ? `Filtered: ${state.tradeStrategy} (${rangeLabel}) · Click another strategy or Clear`
        : drillUnd
          ? `Showing ${drillUnd} strategies (${rangeLabel}) · Click a strategy to filter trades`
          : `Showing ${rangeLabel} · Click any instrument card to inspect strategies`;
    }

    const renderInstCardHtml = (u) => {
      const myStrats = allStrats.filter((s) => s.underlying === u.underlying);
      const paperCnt = myStrats.filter((s) => String(s.lifecycle_state || "").toUpperCase() !== "SHADOW").length;
      const shCnt = myStrats.length - paperCnt;
      const uStat = undStatsMap[u.underlying] || { trades: 0, wins: 0, net_pnl: 0 };
      const totT = Number(uStat.trades || 0);
      const w = Number(uStat.wins || 0);
      const l = Number(uStat.losses ?? Math.max(0, totT - w));
      const wrPct = Number(uStat.win_rate_pct ?? 0);
      const pnlVal = Number(uStat.net_pnl || 0);
      const isActive = drillUnd === u.underlying;
      const toneCls = pnlVal > 0 ? "pnl-pos" : pnlVal < 0 ? "pnl-neg" : "";
      const countLabel = shCnt > 0 ? `${paperCnt}P · ${shCnt}S` : `${paperCnt}P`;
      return `
        <div class="inst-card ${toneCls} ${isActive ? "inst-card-active" : ""}" data-filter-und="${esc(u.underlying)}" title="Click to view ${esc(u.underlying)} strategies &amp; filter trades">
          <div class="inst-card-top">
            <span class="inst-sym">${esc(u.underlying)}</span>
            <span class="inst-top-badges">
              <span class="pill pill-muted">${countLabel}</span>
              <span class="type-tag ${u.options_enabled ? "opt" : "fut"}">${u.options_enabled ? "FUT+OPT" : "FUT"}</span>
            </span>
          </div>
          <div class="inst-pnl ${pnlCls(pnlVal)}">${fmtInr(pnlVal, true)}</div>
          <div class="inst-meta">
            <span>${totT} · <span class="wl-win">${w}W</span> / <span class="wl-loss">${l}L</span></span>
            <span>${wrPct}% W ${isActive ? "▾" : "▸"}</span>
          </div>
        </div>`;
    };

    const cryptoUnds = visibleUnds.filter((u) => u.group !== "RWA_METALS");
    const rwaUnds = visibleUnds.filter((u) => u.group === "RWA_METALS");
    let matrixHtml = "";
    if (cryptoUnds.length) {
      if (state.tradeGroup === "ALL" && rwaUnds.length) {
        matrixHtml += `<div class="perf-group-label">Crypto (${cryptoUnds.length})</div>`;
      }
      matrixHtml += `<div class="perf-index-columns-4">${cryptoUnds.map(renderInstCardHtml).join("")}</div>`;
    }
    if (rwaUnds.length) {
      if (state.tradeGroup === "ALL" && cryptoUnds.length) {
        matrixHtml += `<div class="perf-group-label">Metals &amp; RWA (${rwaUnds.length})</div>`;
      }
      matrixHtml += `<div class="perf-index-columns-3">${rwaUnds.map(renderInstCardHtml).join("")}</div>`;
    }
    $("indexStrategyMatrix").innerHTML = matrixHtml;

    const drillPanel = $("strategyDrilldownPanel");
    if (drillPanel) {
      if (!drillUnd) {
        drillPanel.classList.add("hidden");
        drillPanel.innerHTML = "";
      } else {
        const undStrats = allStrats.filter((s) => {
          if (s.underlying !== drillUnd) return false;
          if (state.tradeType !== "ALL" && (s.instrument_type || "FUTURES") !== state.tradeType) return false;
          return true;
        });
        const cardsHtml = undStrats
          .map((s) => {
            const isShadow = String(s.lifecycle_state || "").toUpperCase() === "SHADOW";
            const tel = s.telemetry || {};
            const sp = isShadow
              ? { trades: Number(tel.trades || 0), wins: Number(tel.wins || 0), net_pnl: Number(tel.net_pnl || 0), open: Number(tel.open_positions || 0) }
              : (stratStatsMap[s.strategy_id] || { trades: 0, wins: 0, net_pnl: 0, open: 0 });
            const stTrades = Number(sp.trades || 0);
            const stWins = Number(sp.wins || 0);
            const stLosses = Math.max(0, stTrades - stWins);
            const stWr = stTrades ? Math.round((stWins / stTrades) * 100) : 0;
            const stNet = Number(sp.net_pnl || 0);
            const sActive = state.tradeStrategy === s.strategy_id ? "inst-card-active" : "";
            const toneCls = stNet > 0 ? "pnl-pos" : stNet < 0 ? "pnl-neg" : "";
            const displayName = s.strategy_id
              .replace(`${drillUnd.toLowerCase()}_`, "")
              .replace(/_sh_/g, " · SH ")
              .replace(/_/g, " ");
            return `
              <div class="inst-card strat-drill-card ${toneCls} ${sActive}" data-filter-strat="${esc(s.strategy_id)}" data-strat-life="${isShadow ? "SHADOW" : "PAPER"}" title="${esc(s.strategy_id)} — click to view its trades">
                <div class="inst-card-top">
                  <span class="inst-sym">${esc(displayName)}</span>
                  <span class="inst-top-badges">
                    <span class="pill ${isShadow ? "pill-amber" : "pill-muted"}">${isShadow ? "SHADOW" : "PAPER"}</span>
                    <span class="type-tag ${s.instrument_type === "OPTIONS" ? "opt" : "fut"}">${s.instrument_type === "OPTIONS" ? "OPT" : "FUT"}</span>
                  </span>
                </div>
                <div class="inst-pnl ${pnlCls(stNet)}">${fmtInr(stNet, true)}</div>
                <div class="inst-meta">
                  <span>${stTrades} · <span class="wl-win">${stWins}W</span> / <span class="wl-loss">${stLosses}L</span></span>
                  <span>${sp.open > 0 ? `${sp.open} open · ` : ""}${stWr}% W</span>
                </div>
              </div>`;
          })
          .join("");
        drillPanel.innerHTML = `
          <div class="strat-drill-head">
            <div class="strat-drill-title">
              <span>Strategies on ${esc(drillUnd)}</span>
              <button type="button" class="pill ${state.tradeStrategy === "ALL" ? "pill-blue" : "pill-muted"}" style="cursor:pointer" data-drill-all="${esc(drillUnd)}">All ${esc(drillUnd)} (${undStrats.length})</button>
            </div>
            <button type="button" class="btn btn-sm btn-ghost" data-drill-close="1">Close</button>
          </div>
          <div class="strat-drill-grid">${cardsHtml || '<div class="empty-cell">No strategies match the current type filter.</div>'}</div>`;
        drillPanel.classList.remove("hidden");
      }
    }

    if ($("journalLedgerTitle")) {
      $("journalLedgerTitle").textContent = isShadowMode
        ? "Shadow Trades (Isolated A/B Variants · shadow_desk.db)"
        : "Paper Trades (Unified Buy & Sell Ledger)";
    }
    if ($("tradeBookModePills")) {
      const shStratCount = allStrats.filter((s) => String(s.lifecycle_state || "").toUpperCase() === "SHADOW").length;
      const btns = $("tradeBookModePills").querySelectorAll(".seg-btn");
      if (btns[0]) {
        btns[0].textContent = `Paper Trades (${paperTrades.length})`;
        btns[0].classList.toggle("active", !isShadowMode);
      }
      if (btns[1]) {
        btns[1].textContent = `Shadow (${shStratCount}S · ${shadowTrades.length}t)`;
        btns[1].classList.toggle("active", isShadowMode);
      }
    }
    const cmStrip = $("checkmateMlStrip");
    cmStrip.classList.toggle("hidden", !isShadowMode);
    if (isShadowMode && !cmStrip.firstElementChild) {
      const jump = document.createElement("button");
      jump.type = "button";
      jump.className = "btn btn-sm btn-ghost";
      jump.textContent = "Checkmate ML · Predictions and results →";
      jump.onclick = () => switchTab("checkmate");
      cmStrip.append(jump);
    }
    const shStrip = $("shadowOpenStrip");
    if (shStrip) {
      if (!isShadowMode) {
        shStrip.classList.add("hidden");
        shStrip.innerHTML = "";
      } else {
        const shStrats = allStrats.filter((s) => String(s.lifecycle_state || "").toUpperCase() === "SHADOW");
        const scanMap = {};
        (snap.scanner || []).forEach((r) => { scanMap[r.strategy_id] = r; });
        const shPosByStrat = {};
        shadowPos.forEach((p) => { shPosByStrat[p.strategy_id] = p; });
        const shCardsHtml = shStrats
          .map((s) => {
            const tel = s.telemetry || {};
            const sc = scanMap[s.strategy_id] || {};
            const livePos = shPosByStrat[s.strategy_id];
            const shT = Number(tel.trades || 0);
            const shW = Number(tel.wins || 0);
            const shL = Math.max(0, shT - shW);
            const shNet = Number(tel.net_pnl || 0);
            const shName = s.strategy_id.replace(/_sh_/g, " · SH ").replace(/_/g, " ");
            const isSel = state.tradeStrategy === s.strategy_id ? "inst-card-active" : "";
            const statusText = livePos
              ? `${livePos.side} · ${fmtInr(livePos.unrealized_pnl || 0, true)}`
              : (sc.state_note || "Monitoring (isolated DB)");
            return `
              <div class="inst-card strat-drill-card ${shNet > 0 ? "pnl-pos" : shNet < 0 ? "pnl-neg" : ""} ${isSel}" data-filter-shadow="${esc(s.strategy_id)}" data-shadow-und="${esc(s.underlying)}" title="${esc(s.strategy_id)}">
                <div class="inst-card-top">
                  <span class="inst-sym">${esc(shName)}</span>
                  <span class="inst-top-badges">
                    <span class="pill ${livePos ? "pill-green" : "pill-amber"}">${livePos ? "OPEN" : "WATCHING"}</span>
                    <span class="type-tag ${s.instrument_type === "OPTIONS" ? "opt" : "fut"}">${s.instrument_type === "OPTIONS" ? "OPT" : "FUT"}</span>
                  </span>
                </div>
                <div class="inst-pnl ${pnlCls(shNet)}">${fmtInr(shNet, true)}</div>
                <div class="inst-meta">
                  <span>${shT} · <span class="wl-win">${shW}W</span> / <span class="wl-loss">${shL}L</span></span>
                  <span>vs ${esc(s.parent_strategy_id || "parent")}</span>
                </div>
                <div class="sub-cell" style="margin-top:4px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${esc(statusText)}</div>
              </div>`;
          })
          .join("");
        shStrip.innerHTML = `
          <div class="shadow-strip-head">
            <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
              <span class="pill pill-amber">${shStrats.length}S Shadow A/B Lab</span>
              <span class="muted">${shadowPos.length} open · Isolated in shadow_desk.db (0 impact on Paper pool)</span>
            </div>
            ${state.tradeStrategy !== "ALL" ? '<button type="button" class="btn btn-sm btn-ghost" data-shadow-all="1">All Shadow</button>' : ""}
          </div>
          <div class="shadow-variant-grid">${shCardsHtml || '<div class="empty-cell">No Shadow strategies enabled.</div>'}</div>`;
        shStrip.classList.remove("hidden");
      }
    }

    $("journalCountPill").textContent = `${filtered.length} ${isShadowMode ? "shadow " : ""}trades`;
    const body = $("journalBody");
    body._trades = filtered;
    body.innerHTML = filtered.length
      ? filtered
          .slice(0, 500)
          .map((t, idx) => {
            const fundVal = Number(t.funding_paid || 0);
            const fundSub = Math.abs(fundVal) >= 0.01 ? `<div class="sub-cell">Fund ${fmtInr(fundVal)}</div>` : "";
            const rVal = Number(t.r_multiple || 0);
            const rSub = Math.abs(rVal) >= 0.001 ? `<div class="sub-cell ${pnlCls(rVal)}">${rVal >= 0 ? "+" : ""}${rVal.toFixed(2)}R</div>` : "";
            return `
          <tr class="clickable" data-tidx="${idx}">
            <td>${esc(fmtTradeSpanIst(t.opened_ts_ms, t.closed_ts_ms))}</td>
            <td><strong>${esc(t.instrument_key)}</strong> · ${esc(t.side)} ×${Number(t.qty || 0)}</td>
            <td>${esc(t.underlying)} <span class="type-tag ${t.instrument_type === "OPTIONS" ? "opt" : "fut"}">${t.instrument_type === "OPTIONS" ? "OPT" : "FUT"}</span></td>
            <td>${esc(t.strategy_id)}</td>
            <td class="num">$${fmtPx(t.entry_price)} → $${fmtPx(t.exit_price)}</td>
            <td class="num">${fmtHold(t.opened_ts_ms, t.closed_ts_ms)}</td>
            <td class="num ${pnlCls(t.gross_pnl)}">${fmtInr(t.gross_pnl, true)}</td>
            <td class="num">${fmtInr(t.charges)}${fundSub}</td>
            <td class="num">${Number(t.slippage_bps || 0).toFixed(1)} bps</td>
            <td class="num ${pnlCls(t.net_pnl)}"><strong>${fmtInr(t.net_pnl, true)}</strong>${rSub}</td>
            <td><span class="pill pill-muted">${esc(t.exit_reason)}</span></td>
          </tr>`;
          })
          .join("")
      : `<tr><td colspan="11" class="empty-cell">${isShadowMode ? "No closed Shadow trades recorded yet for this filter." : "No closed trades match this filter."}</td></tr>`;

    renderSavedViews();
  }

  function renderSavedViews() {
    const strip = $("savedViewsStrip");
    if (!state.savedViews.length) {
      strip.classList.add("hidden");
      return;
    }
    strip.classList.remove("hidden");
    strip.innerHTML = state.savedViews
      .map(
        (v, i) => `<span class="saved-view-chip" data-sv="${i}">${esc(v.name)}<span class="saved-view-del" data-svdel="${i}">×</span></span>`
      )
      .join("");
  }

  function renderMirrorTab(snap) {
    const mirror = snap.mirror || {};
    const risk = snap.risk || {};
    const bal = Number(mirror.wallet_balance_inr || 0);
    const pool = Number(risk.rolling_capital || 0);

    const paperOnly = Boolean(mirror.paper_only);
    $("mirrorStatusPill").textContent = paperOnly
      ? "PAPER-ONLY LOCKED"
      : mirror.paused
        ? "PAUSED BY DEFAULT"
        : "LIVE MIRROR ACTIVE";
    $("mirrorStatusPill").className = "pill " + (paperOnly || mirror.paused ? "pill-amber" : "pill-red");
    $("mirrorControlBar").className = "card upstox-ctrl-bar " + (paperOnly || mirror.paused ? "accent-amber" : "accent-red");
    $("btnToggleDeltaMirror").disabled = paperOnly;
    $("btnExitAllDelta").disabled = paperOnly;
    $("btnToggleDeltaMirror").textContent = paperOnly
      ? "Locked (Paper Only)"
      : mirror.paused
        ? "Resume Delta Mirror"
        : "Pause Delta Mirror";
    $("mirrorSyncNote").textContent = paperOnly
      ? (mirror.last_error
          ? `Paper-only locked · Sync warning: ${mirror.last_error}`
          : "Paper-only mode active: live order execution is locked off. Wallet sync is read-only.")
      : mirror.last_error || "Mirrors paper entries and exits via HMAC-SHA256 REST v2 when resumed.";

    $("deltaAvailMargin").textContent = fmtInr(bal);
    $("deltaKeyStatus").textContent = mirror.configured ? "API Keys: Configured (.env)" : "API Keys: Not Configured (.env)";
    if ($("deltaLastSyncSub")) {
      $("deltaLastSyncSub").textContent = mirror.last_sync_ts_ms
        ? `Last synced: ${fmtTimeIst(mirror.last_sync_ts_ms)} IST`
        : "Waiting for initial sync...";
    }
    $("deltaUsableCap").textContent = fmtInr(bal * 0.95);
    $("deltaDailySl").textContent = fmtInr(bal * 0.10);
    $("deltaScaleRatio").textContent = mirror.scale_ratio_label || "—";

    const openPos = mirror.open_positions || [];
    $("deltaOpenPill").textContent = `${openPos.length} open`;
    $("deltaOpenBody").innerHTML = openPos.length
      ? openPos
          .map(
            (p) => `
          <tr>
            <td><strong>${esc(p.instrument_key || "—")}</strong></td>
            <td>${esc(p.underlying || "—")}</td>
            <td>${esc(p.instrument_type || "FUTURES")}</td>
            <td>${esc(p.strategy_id || "—")}</td>
            <td>${esc(p.side || "—")}</td>
            <td class="num">${Number(p.qty || 0)}</td>
            <td class="num">${fmtPx(p.avg_price)}</td>
            <td class="num ${pnlCls(p.unrealized_pnl)}">${fmtInr(p.unrealized_pnl, true)}</td>
          </tr>`
          )
          .join("")
      : '<tr><td colspan="8" class="empty-cell">No open Delta mirrored positions (paper-only mode active).</td></tr>';

    const orders = mirror.recent_orders || [];
    $("deltaOrdersPill").textContent = `${orders.length} orders`;
    $("badgeMirror").textContent = String(orders.length);
    $("badgeMirror").classList.toggle("hidden", orders.length === 0);
    $("deltaOrdersBody").innerHTML = orders.length
      ? orders
          .map(
            (o) => `
          <tr>
            <td>${fmtTimeIst(o.ts_ms)}</td>
            <td>${esc(o.broker_order_id || "—")}</td>
            <td>${esc(o.instrument_key)}</td>
            <td>${esc(o.instrument_type)}</td>
            <td>${esc(o.strategy_id)}</td>
            <td>${esc(o.side)}</td>
            <td class="num">${Number(o.qty || 0)} (${Number(o.scale_factor || 1).toFixed(2)}x)</td>
            <td><span class="pill pill-muted">${esc(o.status)}</span></td>
            <td>${esc(o.message || "—")}</td>
          </tr>`
          )
          .join("")
      : '<tr><td colspan="9" class="empty-cell">No Delta mirror orders recorded yet. Mirror is paused by default.</td></tr>';
  }

  function renderGateFunnel(gf) {
    if (!gf) return;
    $("gateSummaryPill").textContent = `${gf.total_signals || 0} signals · ${Number(gf.block_rate_pct || 0).toFixed(1)}% blocked`;
    const choked = Number(gf.choked_instruments || 0);
    $("ghostSummaryPill").textContent = choked ? `${choked} choked (>70%)` : "0 choked";
    $("ghostSummaryPill").className = "pill " + (choked ? "pill-red" : "pill-green");

    const byUnd = gf.by_underlying || [];
    $("gateIndexGrid").innerHTML = byUnd
      .map((u) => {
        const passPct = Number(u.pass_pct ?? 0);
        const blkPct = u.total ? 100 - passPct : 0;
        return `
          <div class="gate-idx-card ${u.choked ? "choked" : ""}">
            <div style="display:flex;justify-content:space-between;align-items:center">
              <strong>${esc(u.underlying)}</strong>
              <span class="pill ${u.choked ? "pill-red" : "pill-muted"}">${u.choked ? "CHOKED" : `${u.block_rate_pct}% blk`}</span>
            </div>
            <div class="gate-bar-track">
              <div class="gate-bar-pass" style="width:${passPct}%"></div>
              <div class="gate-bar-block" style="width:${blkPct}%"></div>
            </div>
            <div class="inst-meta"><span>Pass: ${u.passed}</span><span>Block: ${u.blocked}</span></div>
          </div>`;
      })
      .join("");

    const reasons = gf.by_reason || [];
    $("gateReasonsBars").innerHTML = reasons.length
      ? reasons
          .slice(0, 8)
          .map((r) => {
            const pct = Number(r.bar_pct ?? 0);
            return `<div class="attr-row">
              <div class="attr-row-head"><span>${esc(r.reason)}</span><strong>${r.count} (${r.share_pct}%)</strong></div>
              <div class="attr-track"><div class="attr-fill neg-bg" style="width:${pct}%"></div></div>
            </div>`;
          })
          .join("")
      : '<div class="empty-cell">No risk blocks recorded in this window.</div>';

    const strats = gf.by_strategy || [];
    $("gateStrategyBody").innerHTML = strats.length
      ? strats
          .slice(0, 12)
          .map(
            (s) => `
          <tr>
            <td><strong>${esc(s.strategy_id)}</strong></td>
            <td class="num pos">${s.passed}</td>
            <td class="num ${s.blocked ? "neg" : "muted"}">${s.blocked}</td>
            <td class="num ${s.choked ? "neg" : ""}">${s.block_rate_pct}%</td>
            <td><span class="pill pill-muted">${esc(s.top_reason)}</span></td>
          </tr>`
          )
          .join("")
      : '<tr><td colspan="5" class="empty-cell">No gate evaluations recorded yet.</td></tr>';

    const logRows = gf.block_log || [];
    const logCntEl = $("riskBlockLogCount");
    if (logCntEl) logCntEl.textContent = `${logRows.length} entries`;
    const logBody = $("riskBlockLogBody");
    if (logBody) {
      logBody.innerHTML = logRows.length
        ? logRows
            .map(
              (b) => `
            <tr>
              <td>${esc(b.time_ist)}<div class="sub-cell">${esc(b.date_utc || "")}</div></td>
              <td><strong>${esc(b.underlying)}</strong> <span class="type-tag ${b.instrument_type === "OPTIONS" ? "opt" : "fut"}">${b.instrument_type === "OPTIONS" ? "OPT" : "FUT"}</span></td>
              <td title="${esc(b.strategy_id)}">${esc(b.strategy_label || b.strategy_id)}</td>
              <td>${esc(b.side || "—")}</td>
              <td class="num">${b.ref_price ? "$" + fmtPx(b.ref_price) : "—"}</td>
              <td class="num">${b.spread_bps ? Number(b.spread_bps).toFixed(1) + " bps" : "—"}</td>
              <td><span class="pill pill-amber" title="${esc(b.reason)}">${esc(b.reason_label || b.reason)}</span></td>
            </tr>`
            )
            .join("")
        : '<tr><td colspan="7" class="empty-cell">No risk blocks logged in this window.</td></tr>';
    }
  }

  function renderPaperResearch(snap) {
    const r = snap.paper_research;
    if (!r?.as_of_ms || !$("researchStatus")) return;
    const age = Math.max(0, Math.floor((snap.ts_ms - r.as_of_ms) / 1000));
    const errors = Number(snap.feed?.research_errors || 0);
    $("researchStatus").textContent = (age > 180 ? "Stale · " : "") + age + "s ago" +
      (errors ? " · " + errors + " research errors" : "");
    $("researchStatus").className = "pill " + (age > 180 || errors ? "pill-amber" : "pill-muted");
    const root = $("researchSummary");
    if (root.dataset.report === String(r.as_of_ms)) return;
    const counts = obj => Object.entries(obj || {}).map(([key,n]) => key.replaceAll("_"," ") + " × " + n).join(" · ");
    const total = Object.values(r.blocked).reduce((a,b) => a+b,0);
    root.textContent = total + " paper blocks · " + r.started + " simulations started · " + r.skipped + " skipped · " +
      r.open_rejected + " open across all days · Results below use exit time";
    $("rejectedRows").innerHTML = r.simulated.map(x =>
      `<tr><td>${esc(x.reason)}</td><td>${x.wins} / ${x.n}</td><td class="${x.net >= 0 ? "pos":"neg"}">${fmtInr(x.net,true)}</td>
       <td>${fmtInr(x.mean_margin)}</td><td>${x.mfe}% / ${x.mae}%</td><td>${esc(counts(x.exits))}</td></tr>`
    ).join("") || '<tr><td colspan="6">No completed simulations in this window.</td></tr>';
    $("optionAudit").textContent = r.option_pass + " passed · " + (counts(r.option_blocks) || "No recorded blocks");
    const f = r.follow_through;
    $("exitAudit").textContent = (f.n ? f.favorable + "/" + f.n + " continued in favor after 15m · " + f.mean_bps +
      " bps average signed move" : "Awaiting 15-minute exit observations") + "\n" +
      r.giveback.map(x => x.reason + " · " + x.points + " pp mean giveback over " + x.n + " final exits with positive MFE").join("\n");
    $("strategyReview").textContent = (r.reviews.map(x => x.ledger + " · " + x.strategy + " · " + x.action).join("\n") ||
      "Collecting evidence for strategy reviews.") +
      "\nReviews are advisory. Paper futures size falls 20% after 25+ trades in a trend if both halves lost money.";
    $("regimeRows").innerHTML = r.regimes.map(x =>
      `<tr><td>${esc(x.strategy)}</td><td>${esc(x.trend)}</td><td>${x.n}</td><td>${fmtInr(x.net,true)}</td>
        <td>${snap.risk?.paper_allocation_trial && x.strategy.includes("_fut_") ? x.factor+"×" : "—"}</td></tr>`
    ).join("") || '<tr><td colspan="5">Awaiting completed positions.</td></tr>';
    root.dataset.report = String(r.as_of_ms);
  }

  function renderStrategyActivity(snap) {
    const root = $("strategyActivity");
    if (!root) return;
    const rows = (snap.scanner || []).filter(r => r.instrument_type === "FUTURES" && r.status !== "DISABLED");
    if (!rows.some(r => r.evaluations)) {
      root.textContent = "Waiting for the updated desk process to supply evaluation counts.";
      return;
    }
    const flow = snap.feed?.trade_prints_rejected ? "Trade prints rejected · Flow features limited" : "Trade prints · No rejection reported";
    const key = JSON.stringify([flow,rows]);
    if (key === root.activityKey) return;
    root.activityKey = key;
    const blocks = ["PAPER","SHADOW"].map(book => {
      const group = rows.filter(r => r.lifecycle_state === book);
      const totals = group.reduce((a,r) => [a[0]+r.evaluations[1],a[1]+r.gate_counts[0],a[2]+r.gate_counts[1]], [0,0,0]);
      return `<h4>${book} · ${totals[0]} signals · ${totals[1]} approved · ${totals[2]} blocked</h4>
        <div style="overflow:auto;max-height:320px"><table><thead><tr><th>Strategy</th><th>Bars</th><th>Signals</th>
        <th>Approved / blocked</th><th>Latest scan</th><th>Last gate</th><th>Extra shadow trials · approved / blocked</th></tr></thead>
        <tbody>${group.map(r => {
          const [bars, signals, ts] = r.evaluations;
          const t = r.last_trial;
          return `<tr><td>${esc(r.strategy_id)}<div class="sub-cell">${r.timeframe_min}m · ${ts ? fmtTimeIst(ts)+" IST bar open" : "Awaiting first bar"}</div></td>
            <td>${bars}</td><td>${signals}</td><td>${r.gate_counts.join(" / ")}</td>
            <td>${esc(r.state_note)}</td><td>${esc(r.last_gate)}</td>
            <td>${t ? r.trial_counts.join(" / ")+'<div class="sub-cell">'+esc(t.trial)+" → "+esc(t.reason)+"</div>" : "—"}</td></tr>`;
        }).join("")}</tbody></table></div>`;
    });
    const scroll = [...root.querySelectorAll("div[style]")].map(el => [el.scrollTop, el.scrollLeft]);
    root.innerHTML = `<div class="sub-cell">Since startup or strategy reload · Warmup excluded · Extra trials counted separately · ${flow}</div>${blocks.join("")}`;
    root.querySelectorAll("div[style]").forEach((el,i) => {
      if (scroll[i]) [el.scrollTop, el.scrollLeft] = scroll[i];
    });
  }

  function renderAnalyticsTab(snap) {
    renderStrategyActivity(snap);
    renderPaperResearch(snap);
    const attr = snap.attribution || {};
    const diagRows = attr.instrument_diagnostics || [];
    const counts = attr.diagnostics_summary_counts || { WORKING: 0, HARMING: 0, WATCH: 0, BLOCKED: 0, IDLE: 0 };
    if ($("instDiagSummaryPills")) {
      $("instDiagSummaryPills").innerHTML = `
        <span class="pill pill-green">Working: ${counts.WORKING}</span>
        <span class="pill pill-red">Harming: ${counts.HARMING}</span>
        <span class="pill pill-amber">Watch: ${counts.WATCH}</span>
        <span class="pill pill-amber">Blocked: ${counts.BLOCKED}</span>
        <span class="pill pill-muted">Weekend/Idle: ${counts.IDLE}</span>`;
    }
    if ($("instDiagCards")) {
      const statusMeta = {
        WORKING: { cls: "status-working", pill: "pill-green", label: "WORKING" },
        HARMING: { cls: "status-harming", pill: "pill-red", label: "HARMING" },
        WATCH: { cls: "status-watch", pill: "pill-amber", label: "WATCH" },
        BLOCKED: { cls: "status-blocked", pill: "pill-amber", label: "BLOCKED" },
        IDLE_WEEKEND: { cls: "status-idle", pill: "pill-muted", label: "WEEKEND" },
        IDLE: { cls: "status-idle", pill: "pill-muted", label: "IDLE" },
      };
      $("instDiagCards").innerHTML = diagRows
        .map((d) => {
          const sm = statusMeta[d.status] || statusMeta.IDLE;
          const totalPnl = Number(d.net_pnl || 0) + Number(d.unrealized_pnl || 0);
          const worstOrBlk =
            d.top_loss_exit && d.top_loss_exit !== "—"
              ? `${d.top_loss_exit} (${fmtInr(d.top_loss_exit_pnl, true)})`
              : d.top_block_reason && d.top_block_reason !== "—"
                ? `${d.top_block_reason} (${d.blocks}x)`
                : "None";
          return `
            <div class="diag-card ${sm.cls}" data-diag-und="${esc(d.underlying)}" title="Click to inspect ${esc(d.underlying)} strategies &amp; trades">
              <div class="diag-card-head">
                <div>
                  <span class="diag-sym">${esc(d.underlying)}</span>
                  <span class="type-tag ${d.options_enabled ? "opt" : "fut"}">${d.options_enabled ? "FUT+OPT" : "FUT"}</span>
                </div>
                <span class="pill ${sm.pill}">${esc(sm.label)}</span>
              </div>
              <div class="diag-metrics-row">
                <div class="diag-metric"><span>Net + MTM</span><strong class="${pnlCls(totalPnl)}">${fmtInr(totalPnl, true)}</strong></div>
                <div class="diag-metric"><span>Closed / Open</span><strong>${Number(d.closed_trades || 0)}t · ${Number(d.open_positions || 0)} open</strong></div>
                <div class="diag-metric"><span>Win% / PF</span><strong>${Number(d.win_rate_pct || 0).toFixed(0)}% · ${Number(d.profit_factor || 0).toFixed(2)}</strong></div>
                <div class="diag-metric"><span>Fee Drag / Slip</span><strong>${Number(d.fee_drag_pct || 0).toFixed(0)}% · ${Number(d.avg_slip_bps || 0).toFixed(1)}bps</strong></div>
              </div>
              <div class="diag-verdict"><strong>${d.top_loss_exit && d.top_loss_exit !== "—" ? "Worst Exit" : "Gate / Note"}:</strong> ${esc(worstOrBlk)}<br/>${esc(d.diagnosis || "")}</div>
            </div>`;
        })
        .join("");
    }

    // 4h x Weekday Heatmap
    const days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
    const blocks = [0, 4, 8, 12, 16, 20];
    const hwMap = {};
    (attr.hour_weekday || []).forEach((h) => {
      hwMap[`${h.weekday}_${h.block}`] = h;
    });
    $("hourWeekdayHeatmap").innerHTML = `
      <table class="hm-table">
        <thead><tr><th>UTC</th>${days.map((d) => `<th>${d}</th>`).join("")}</tr></thead>
        <tbody>
          ${blocks
            .map(
              (b) => `<tr><td class="hm-hr">${String(b).padStart(2, "0")}-${String(b + 4).padStart(2, "0")}</td>${days
                .map((_, wd) => {
                  const cell = hwMap[`${wd}_${b}`];
                  const val = cell ? Number(cell.net_pnl) : 0;
                  const cnt = cell ? cell.trades : 0;
                  const bg = cnt === 0 ? "" : val > 0 ? "rgba(62,207,142,0.16)" : "rgba(241,106,106,0.16)";
                  return `<td class="hm-cell" style="background:${bg}"><div class="hm-cell-val ${pnlCls(val)}">${cnt ? fmtInr(val, true) : "—"}</div><div class="hm-cell-cnt">${cnt ? cnt + "t" : ""}</div></td>`;
                })
                .join("")}</tr>`
            )
            .join("")}
        </tbody>
      </table>`;

    // Daily Calendar
    const cal = attr.daily_calendar || [];
    $("dailyCalendarHeatmap").innerHTML = cal.length
      ? cal
          .map(
            (c) => `
          <div class="cal-tile" data-cal-day="${esc(c.date)}">
            <div class="cal-date">${esc(c.date.slice(5))}</div>
            <div class="cal-pnl ${pnlCls(c.net_pnl)}">${fmtInr(c.net_pnl, true)}</div>
            <div class="cal-meta">${c.trades}t · ${Number(c.win_rate_pct ?? 0)}%W</div>
          </div>`
          )
          .join("")
      : '<div class="empty-cell">Daily UTC tiles populate after first closed trade.</div>';

    // Exit Attribution Bars
    const exits = attr.by_exit || [];
    const maxExit = Math.max(1, ...exits.map((e) => Math.abs(Number(e.net_pnl || 0))));
    $("exitAttrBars").innerHTML = exits.length
      ? exits
          .map((e) => {
            const pct = Math.min(100, Math.round((Math.abs(e.net_pnl) / maxExit) * 100));
            return `<div class="attr-row">
              <div class="attr-row-head"><span>${esc(e.reason)} (${e.trades}t)</span><strong class="${pnlCls(e.net_pnl)}">${fmtInr(e.net_pnl, true)}</strong></div>
              <div class="attr-track"><div class="attr-fill ${e.net_pnl >= 0 ? "pos-bg" : "neg-bg"}" style="width:${pct}%"></div></div>
            </div>`;
          })
          .join("")
      : '<div class="empty-cell">No exit attribution data yet.</div>';

    // Slippage Distribution
    const sd = attr.slippage_dist || {};
    const sdKeys = ["<=5", "5-15", "15-30", ">30"];
    const maxSd = Math.max(1, ...sdKeys.map((k) => Number(sd[k] || 0)));
    $("slippageDistBars").innerHTML = sdKeys
      .map((k) => {
        const cnt = Number(sd[k] || 0);
        const pct = Math.round((cnt / maxSd) * 100);
        return `<div class="attr-row">
          <div class="attr-row-head"><span>${esc(k)} bps</span><strong>${cnt} fills</strong></div>
          <div class="attr-track"><div class="attr-fill blue-bg" style="width:${pct}%"></div></div>
        </div>`;
      })
      .join("");

    // Filter Gate Funnel
    renderGateFunnel(state.gateRange === "ALL" ? (snap.gate_funnel || {}) : (state.gateData || snap.gate_funnel || {}));

    // Funding Crowding & Perp Basis Table (Analytics)
    const ft = snap.funding_telemetry || {};
    $("analyticsFundingCountdown").textContent = `Next ${ft.next_settlement_utc || "--:-- UTC"} (${ft.countdown_label || "--"}) · Projected: ${fmtInr(ft.projected_net_inr || 0, true)}`;
    const fInsts = ft.instruments || [];
    $("analyticsFundingBody").innerHTML = fInsts.length
      ? fInsts
          .map((it) => {
            const cCls = it.crowding === "LONG_CROWDED" ? "pill-red" : it.crowding === "SHORT_CROWDED" ? "pill-green" : "pill-muted";
            return `<tr>
              <td><strong>${esc(it.underlying)}</strong></td>
              <td class="num">${Number(it.funding_pct || 0).toFixed(4)}%</td>
              <td class="num ${pnlCls(it.annualized_apr_pct)}">${Number(it.annualized_apr_pct || 0).toFixed(1)}%</td>
              <td class="num ${pnlCls(it.basis_bps)}">${Number(it.basis_bps || 0) >= 0 ? "+" : ""}${Number(it.basis_bps || 0).toFixed(1)} bps</td>
              <td><span class="pill ${cCls}">${esc(it.crowding)}</span></td>
            </tr>`;
          })
          .join("")
      : '<tr><td colspan="5" class="empty-cell">No live funding rates received yet.</td></tr>';



    // Enriched Edge Explorer (canonical SQLite-backed /api/analytics/edge, zero client math)
    let rows = attr[state.edgeDim] || [];
    if (state.edgeInstrument !== "ALL") {
      if (state.edgeDim === "by_strategy") {
        rows = rows.filter((r) => r.underlying === state.edgeInstrument);
      } else {
        const edgeKey = `${state.edgeDim}|${state.edgeInstrument}|${snap.kpis?.total_trades_all_time ?? 0}`;
        if (state.edgeCacheKey !== edgeKey && !state.edgeLoading) {
          state.edgeCacheKey = edgeKey;
          state.edgeLoading = true;
          fetch(`/api/analytics/edge?dim=${encodeURIComponent(state.edgeDim)}&underlying=${encodeURIComponent(state.edgeInstrument)}`, { cache: "no-store" })
            .then((r) => (r.ok ? r.json() : null))
            .then((data) => {
              state.edgeLoading = false;
              if (data && Array.isArray(data.rows)) {
                state.edgeRows = data.rows;
                if (state.latest) renderAnalyticsTab(state.latest);
              }
            })
            .catch(() => { state.edgeLoading = false; });
        }
        rows = state.edgeRows || [];
      }
    }
    $("edgeBody").innerHTML = rows.length
      ? rows
          .map((r) => {
            const lbl = r.strategy_id || r.instrument_type || r.reason || r.hour || "—";
            const wr = Number(r.win_rate_pct ?? (r.trades ? (r.wins / r.trades) * 100 : 0)).toFixed(1);
            const mp = r.model_prediction;
            let mpCell = '<td class="num muted">—</td>';
            if (mp && typeof mp === "object") {
              const bTag = mp.current_bias === "BULL" ? "↑" : mp.current_bias === "BEAR" ? "↓" : mp.current_bias === "NEUTRAL" ? "•" : "";
              const srcLbl = mp.source === "strategy_paired" ? "paired" : (mp.underlying || "model");
              if (Number(mp.settled || 0) > 0 && mp.net_win_rate_pct != null) {
                const expVal = Number(mp.net_expectancy_pct || 0);
                const simVal = Number(mp.sim_net_pnl_inr || 0);
                const rawLbl = mp.raw_36h_accuracy != null ? ` · Raw ${Number(mp.raw_36h_accuracy).toFixed(0)}%` : "";
                mpCell = `<td class="num"><span class="${pnlCls(expVal)}">${bTag ? bTag + " " : ""}${Number(mp.net_win_rate_pct).toFixed(0)}% W (${expVal >= 0 ? "+" : ""}${expVal.toFixed(2)}%)</span><div class="sub-cell">Sim ${fmtInr(simVal, true)} · ${mp.settled} ep (${esc(srcLbl)})${rawLbl}</div></td>`;
              } else if (Number(mp.pending || 0) > 0) {
                mpCell = `<td class="num"><span class="muted">${bTag ? bTag + " " : ""}${mp.pending} pending</span><div class="sub-cell">${esc(srcLbl)} · awaiting settle</div></td>`;
              } else {
                mpCell = `<td class="num muted">${bTag || "—"}<div class="sub-cell">0 calls (${esc(srcLbl)})</div></td>`;
              }
            }
            return `<tr>
              <td><strong>${esc(lbl)}</strong></td>
              <td class="num">${r.trades}</td>
              <td class="num">${Number(r.share_pct || 0).toFixed(1)}%</td>
              <td class="num">${wr}%</td>
              <td class="num">${Number(r.profit_factor || 0).toFixed(2)}</td>
              <td class="num ${pnlCls(r.expectancy)}">${fmtInr(r.expectancy || 0, true)}</td>
              <td class="num">${Number(r.avg_slip_bps || 0).toFixed(1)}</td>
              ${mpCell}
              <td class="num ${pnlCls(r.net_pnl)}"><strong>${fmtInr(r.net_pnl, true)}</strong></td>
            </tr>`;
          })
          .join("")
      : '<tr><td colspan="9" class="empty-cell">No closed trades to slice yet.</td></tr>';

    // Strategy Cartridges & ExitPlans (moved to Analytics)
    const strats = snap.strategies || [];
    const shadowCnt = strats.filter((s) => String(s.lifecycle_state || "").toUpperCase() === "SHADOW").length;
    const shadowOpenCnt = Number(snap.shadow_open_count || 0);
    if ($("cartridgeCountPill")) $("cartridgeCountPill").textContent = `${strats.length} cartridges`;
    if ($("shadowCountPill")) $("shadowCountPill").textContent = shadowOpenCnt > 0 ? `${shadowCnt} shadow · ${shadowOpenCnt} open` : `${shadowCnt} shadow`;
    if ($("exitPlanBody")) {
      const sortedStrats = [...strats].sort((a, b) => {
        const aSh = String(a.lifecycle_state || "").toUpperCase() === "SHADOW" ? 1 : 0;
        const bSh = String(b.lifecycle_state || "").toUpperCase() === "SHADOW" ? 1 : 0;
        return aSh - bSh || String(a.strategy_id || "").localeCompare(String(b.strategy_id || ""));
      });
      $("exitPlanBody").innerHTML = sortedStrats
        .map((s) => {
          const ep = s.exit_plan || {};
          const pr = s.params || {};
          const tel = s.telemetry || {};
          const isShadow = String(s.lifecycle_state || "").toUpperCase() === "SHADOW";
          const shOpen = Number(tel.open_positions || 0);
          const stateCls = isShadow ? "pill-blue" : (s.enabled ? "pill-green" : "pill-amber");
          const stateLabel = isShadow ? (shOpen > 0 ? `SHADOW · ${shOpen} open` : "SHADOW") : (s.runtime_state || s.lifecycle_state);
          const tfMin = pr.timeframe_sec ? Math.round(Number(pr.timeframe_sec) / 60) : (Array.isArray(s.timeframes_sec) && s.timeframes_sec[0] ? Math.round(Number(s.timeframes_sec[0]) / 60) : 0);
          const metaBits = [];
          if (tfMin) metaBits.push(fmtTf(tfMin));
          if (pr.allowed_directions && pr.allowed_directions !== "BOTH") metaBits.push(pr.allowed_directions);
          if (pr.order_type) metaBits.push(pr.order_type);
          if (pr.size_mult && Number(pr.size_mult) !== 1) metaBits.push(`${Number(pr.size_mult).toFixed(1)}x`);
          if (pr.btc_gate && pr.btc_gate !== "AUTO") metaBits.push(pr.btc_gate);
          if (pr.allow_weekends === 0) metaBits.push("NO_WKND");
          const variantBits = [];
          if (ep.auto_be_r != null && Number(ep.auto_be_r) > 0) variantBits.push(`BE ${Number(ep.auto_be_r).toFixed(1)}R`);
          if (pr.max_ext_atr != null) variantBits.push(Number(pr.max_ext_atr) === 0 ? "ATR Cap OFF" : `Cap ${pr.max_ext_atr} ATR`);
          if (pr.max_impulse_atr_mult != null) variantBits.push(Number(pr.max_impulse_atr_mult) === 0 ? "ATR Cap OFF" : `Cap ${pr.max_impulse_atr_mult} ATR`);
          const subPerf = isShadow
            ? (shOpen > 0 ? `MTM ${fmtInr(tel.unrealized_pnl || 0, true)}${variantBits.length ? " · " + variantBits.join(" · ") : ""}` : (variantBits.join(" · ") || "Isolated shadow_desk.db"))
            : `${tel.passed || 0}P / ${tel.blocked || 0}B`;
          const metaLine = metaBits.length ? `<div class="sub-cell">${esc(metaBits.join(" · "))}</div>` : "";
          return `<tr>
            <td><strong>${esc(s.strategy_id)}</strong>${metaLine}${s.parent_strategy_id ? `<div class="sub-cell">vs ${esc(s.parent_strategy_id)}</div>` : ""}</td>
            <td>${esc(s.underlying)}</td>
            <td><span class="type-tag ${s.instrument_type === "OPTIONS" ? "opt" : "fut"}">${esc(s.instrument_type)}</span></td>
            <td>${esc(s.risk_group || "—")}</td>
            <td><span class="pill ${stateCls}">${esc(stateLabel)}</span></td>
            <td><span>${tel.trades || 0}t · <strong class="${pnlCls(tel.net_pnl)}">${fmtInr(tel.net_pnl || 0, true)}</strong></span><div class="sub-cell">${esc(subPerf)}</div></td>
            <td class="num">${ep.sl_pct ? (ep.sl_pct * 100).toFixed(1) + "%" : "—"}</td>
            <td class="num">${ep.target_pct ? (ep.target_pct * 100).toFixed(1) + "%" : "—"}</td>
            <td class="num">${ep.trail_activate_pct ? (ep.trail_activate_pct * 100).toFixed(1) + "% / " + (ep.trail_step_pct * 100).toFixed(1) + "%" : "—"}</td>
            <td class="num">${ep.max_hold_min || "—"}m</td>
            <td class="num">${ep.max_spread_bps || "—"} bps</td>
          </tr>`;
        })
        .join("");
    }
  }

  function renderSettingsTab(snap) {
    const pol = snap.policy || {};
    if ($("policyGrid")) {
      $("policyGrid").innerHTML = Object.entries(pol)
        .map(([k, v]) => `<div class="kv-item"><span>${esc(k.replace(/_/g, " "))}</span><strong>${esc(v)}</strong></div>`)
        .join("");
    }

    const fees = snap.fee_schedules || {};
    if ($("feeScheduleGrid")) {
      $("feeScheduleGrid").innerHTML = Object.entries(fees)
        .map(([k, v]) => `<div class="kv-item"><span>${esc(k.replace(/_/g, " "))}</span><strong>${esc(v)}</strong></div>`)
        .join("");
    }

    const ml = snap.ml_status || {};
    if ($("mlVerdictPill")) {
      const tone = ml.verdict_tone === "green" ? "pill-green" : ml.verdict_tone === "red" ? "pill-red" : ml.verdict_tone === "blue" ? "pill-blue" : "pill-amber";
      $("mlVerdictPill").textContent = ml.verdict_label || "Cold Start";
      $("mlVerdictPill").className = `pill ${tone}`;
    }
    if ($("mlStatusGrid")) {
      const kv = ml.summary_kv || {};
      $("mlStatusGrid").innerHTML = Object.entries(kv)
        .map(([k, v]) => `<div class="kv-item"><span>${esc(k.replace(/_/g, " "))}</span><strong>${esc(v)}</strong></div>`)
        .join("");
    }
    if ($("mlSymbolWrap") && $("mlSymbolBody")) {
      const rows = ml.per_symbol || [];
      if (!rows.length) {
        $("mlSymbolWrap").classList.add("hidden");
        $("mlSymbolBody").innerHTML = "";
      } else {
        $("mlSymbolWrap").classList.remove("hidden");
        $("mlSymbolBody").innerHTML = rows
          .map((r) => {
            const mb = r.model_brier != null ? Number(r.model_brier).toFixed(4) : "—";
            const bb = r.beta44_brier != null ? Number(r.beta44_brier).toFixed(4) : "—";
            const edge = r.brier_edge != null ? `${Number(r.brier_edge) >= 0 ? "+" : ""}${Number(r.brier_edge).toFixed(4)}` : "—";
            const stCls = r.beats_baseline ? "pill-green" : r.samples_seen < 12 ? "pill-amber" : "pill-muted";
            const stLbl = r.beats_baseline ? "Beating Base" : r.samples_seen < 12 ? "Warming" : "Calibrating";
            return `<tr>
              <td><strong>${esc(r.symbol)}</strong></td>
              <td class="num">${Number(r.samples_seen || 0)}</td>
              <td class="num">${mb}</td>
              <td class="num">${bb}</td>
              <td class="num ${pnlCls(r.brier_edge)}">${edge}</td>
              <td><span class="pill ${stCls}">${stLbl}</span></td>
            </tr>`;
          })
          .join("");
      }
    }
  }

  async function loadLogs() {
    const box = $("deskLogsBox");
    if (!box) return;
    try {
      const data = await fetch("/api/logs?lines=120").then((r) => r.json());
      const errLines = data.err_lines || [];
      const outLines = data.out_lines || [];
      const combined = [
        ...(errLines.length ? [`=== ${data.err_file || "stderr"} (last ${errLines.length}) ===`, ...errLines] : []),
        ...(outLines.length ? [`=== ${data.out_file || "stdout"} (last ${outLines.length}) ===`, ...outLines] : []),
      ];
      $("logsMetaPill").textContent = `${errLines.length} err · ${outLines.length} out lines`;
      box.textContent = combined.length ? combined.join("\n") : "No desk log entries found yet.";
    } catch (err) {
      box.textContent = `Unable to load logs: ${err.message}`;
    }
  }


  function render(snap) {
    if (Array.isArray(snap && snap.rwa_underlyings) && snap.rwa_underlyings.length) {
      RWA_SET.clear();
      snap.rwa_underlyings.forEach((u) => RWA_SET.add(String(u).toUpperCase()));
    }
    state.latest = snap;
    checkChimeTriggers(snap);
    if (document.hidden) return;
    renderTopbar(snap);
    if (state.activeTab === "live") renderLiveTab(snap);
    else if (state.activeTab === "trades") renderTradesTab(snap);
    else if (state.activeTab === "mirror") renderMirrorTab(snap);
    else if (state.activeTab === "analytics") renderAnalyticsTab(snap);
    else if (state.activeTab === "checkmate") window.renderCheckmate($("checkmatePanel"), snap.checkmate_ml_v6 || {});
    else if (state.activeTab === "settings") renderSettingsTab(snap);
  }

  // =========================================================================
  // EVENT BINDINGS
  // =========================================================================
  let restartPending = false;
  function promptRestartDesk() {
    if (restartPending) return showToast("Waiting for desk restart");
    openSafetyModal({
      badge: "Restart Desk",
      title: "Restart Crypto v2 Desk?",
      sub: "Cleanly restarts the server via LaunchAgent KeepAlive and loads the latest code automatically. Position monitoring pauses until the desk reconnects.",
      facts: [
        { label: "Open Positions", value: String((state.latest && state.latest.positions || []).length) },
        { label: "Reload Mode", value: "LaunchAgent KeepAlive (auto-reload)" },
      ],
      confirmText: "Restart Now",
      onConfirm: async () => {
        const prevBootId = state.bootId || (state.latest && state.latest.boot_id) || "";
        if (!prevBootId) throw new Error("Waiting for desk connection");
        if (restartPending) return;
        restartPending = true;
        try {
          await apiPost("/api/control/restart", {}, false);
          showToast("Restarting desk... waiting for new process");
        } catch (err) {
          if (!(err instanceof TypeError)) {
            restartPending = false;
            throw err;
          }
          showToast("Connection interrupted. Checking restart status...");
        }
        const deadline = Date.now() + 45000;
        const pollReconnect = async () => {
          try {
            const r = await fetch("/api/boot", { cache: "no-store", signal: AbortSignal.timeout(3000) });
            if (r.ok) {
              const data = await r.json().catch(() => ({}));
              if (data.status === "ok" && data.boot_id && data.boot_id !== prevBootId) {
                syncBootIdOrReload(data.boot_id);
                return;
              }
            }
          } catch (_e) {}
          if (Date.now() < deadline) setTimeout(pollReconnect, 800);
          else {
            restartPending = false;
            showToast("Restart unconfirmed after 45s. Check the desk logs.");
          }
        };
        setTimeout(pollReconnect, 1500);
      },
    });
  }

  function bindEvents() {
    document.querySelectorAll(".tab-btn").forEach((b) =>
      b.addEventListener("click", (e) => {
        if (e.target && (e.target.closest("#badgeShadow") || e.target.closest("#badgeLive"))) return;
        if (b.dataset.tab === "trades") {
          state.tradeBookMode = "PAPER";
          try { sessionStorage.setItem("crypto_v2_trade_book", "PAPER"); } catch (_err) {}
        }
        switchTab(b.dataset.tab);
      })
    );
    const openPaperPositionsView = (e) => {
      e.stopPropagation();
      e.preventDefault();
      switchTab("live");
      setTimeout(() => {
        const el = $("openPosCard") || $("openPosBody");
        if (el) el.scrollIntoView({ behavior: "smooth", block: "start" });
      }, 50);
    };
    on("badgeLive", "click", openPaperPositionsView);
    on("badgeLive", "keydown", (e) => {
      if (e.key === "Enter" || e.key === " ") openPaperPositionsView(e);
    });
    const openShadowTradesView = (e) => {
      e.stopPropagation();
      e.preventDefault();
      state.tradeBookMode = "SHADOW";
      try { sessionStorage.setItem("crypto_v2_trade_book", "SHADOW"); } catch (_err) {}
      state.tradeUnderlying = "ALL";
      state.tradeStrategy = "ALL";
      switchTab("trades");
      window.scrollTo({ top: 0, behavior: "smooth" });
    };
    on("badgeShadow", "click", openShadowTradesView);
    on("badgeShadow", "keydown", (e) => {
      if (e.key === "Enter" || e.key === " ") openShadowTradesView(e);
    });

    on("btnRestartDesk", "click", promptRestartDesk);
    on("btnTopbarRestart", "click", promptRestartDesk);

    on("btnDensityToggle", "click", () => {
      const c = document.body.classList.toggle("compact-mode");
      $("btnDensityToggle").textContent = c ? "Comfortable" : "Compact";
      try { localStorage.setItem("crypto_v2_density", c ? "compact" : "comfortable"); } catch (_e) {}
    });

    on("btnFeedAlertDismiss", "click", () => {
      state.feedAlertDismissed = true;
      if ($("feedAlertPopup")) $("feedAlertPopup").classList.add("hidden");
    });
    on("btnFeedAlertRestart", "click", promptRestartDesk);

    // Silently unlock background Web Audio on first user interaction (no topbar sound button needed).
    const unlockBgAudio = () => {
      if (state.soundEnabled) ensureAudioCtx();
    };
    document.addEventListener("pointerdown", unlockBgAudio, { once: true, passive: true });
    document.addEventListener("keydown", unlockBgAudio, { once: true, passive: true });



    $("btnCmdPalette").addEventListener("click", openCmdPalette);
    $("cmdBackdrop").addEventListener("click", (e) => { if (e.target === $("cmdBackdrop")) closeCmdPalette(); });
    $("cmdInput").addEventListener("input", (e) => renderCmdResults(e.target.value));
    $("cmdResults").addEventListener("click", (e) => {
      const row = e.target.closest(".cmd-item");
      if (!row) return;
      const it = ($("cmdResults")._items || [])[Number(row.dataset.cidx)];
      closeCmdPalette();
      if (it && it.run) it.run();
    });

    document.addEventListener("keydown", (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        openCmdPalette();
      } else if (e.key === "Escape") {
        closeCmdPalette();
        closeTradeDrawer();
        closeSafetyModal();
        closeDigestModal();
      }
    });

    $("btnOpenDigest").addEventListener("click", () => openDigestModal());
    $("riskBlockChip").addEventListener("click", acknowledgeRiskBlocksAndJump);
    $("btnDigestPopupOpen").addEventListener("click", () => openDigestModal());
    $("btnDigestPopupDismiss").addEventListener("click", () => {
      const meta = state.latest && state.latest.latest_digest ? state.latest.latest_digest : {};
      markDigestSeen(meta.digest_id || "", meta.utc_day || "");
    });
    $("btnDigestClose").addEventListener("click", closeDigestModal);
    $("btnDigestCloseX").addEventListener("click", closeDigestModal);
    $("digestBackdrop").addEventListener("click", (e) => { if (e.target === $("digestBackdrop")) closeDigestModal(); });
    $("digestSelect").addEventListener("change", (e) => { if (e.target.value) openDigestModal(e.target.value); });
    $("btnDigestGenerate").addEventListener("click", generateFreshDigest);
    $("btnDigestCopyMd").addEventListener("click", async () => {
      const md = state.currentDigest && state.currentDigest.markdown ? state.currentDigest.markdown : "";
      if (!md) { showToast("No digest markdown loaded"); return; }
      try {
        await navigator.clipboard.writeText(md);
        showToast("Copied 24h digest Markdown to clipboard");
      } catch (_e) {
        showToast("Clipboard unavailable in this browser context");
      }
    });
    $("btnDigestToggleForensics").addEventListener("click", () => {
      state.forensicsExpanded = !state.forensicsExpanded;
      $("btnDigestToggleForensics").textContent = state.forensicsExpanded ? "Collapse Forensics" : "Expand Forensics";
      $("digestModalBody").querySelectorAll("details.qd-details").forEach((el) => {
        el.open = state.forensicsExpanded;
      });
    });
    $("digestJumpNav").addEventListener("click", (e) => {
      const btn = e.target.closest("[data-jump]");
      if (!btn) return;
      const targetId = btn.dataset.jump;
      $("digestJumpNav").querySelectorAll(".digest-jump-btn").forEach((b) => b.classList.toggle("active", b === btn));
      if (targetId === "qdSecForensics") {
        state.forensicsExpanded = true;
        $("btnDigestToggleForensics").textContent = "Collapse Forensics";
        $("digestModalBody").querySelectorAll("details.qd-details").forEach((el) => { el.open = true; });
      }
      const el = $(targetId);
      if (el) el.scrollIntoView({ behavior: "smooth", block: "start" });
    });

    $("btnCloseDrawer").addEventListener("click", closeTradeDrawer);
    $("drawerBackdrop").addEventListener("click", closeTradeDrawer);
    $("btnSafetyClose").addEventListener("click", closeSafetyModal);
    $("btnSafetyCancel").addEventListener("click", closeSafetyModal);
    $("btnSafetyConfirm").addEventListener("click", async () => {
      const fn = state.pendingSafetyAction;
      closeSafetyModal();
      if (fn) {
        try { await fn(); } catch (err) { showToast(`Error: ${err.message}`); }
      }
    });

    on("btnPauseDesk", "click", () => {
      const halted = Boolean(state.latest && state.latest.risk && state.latest.risk.halted);
      openSafetyModal({
        badge: halted ? "Resume Desk" : "Pause Desk",
        title: halted ? "Resume 24/7 Desk?" : "Pause Desk Entries?",
        sub: halted ? "Re-enables new entries across active strategies." : "Blocks new entries immediately while keeping stop-losses active.",
        facts: [
          { label: "Open Positions", value: String((state.latest && state.latest.positions || []).length) },
          { label: "UTC Day P&L", value: fmtInr(state.latest && state.latest.risk ? state.latest.risk.daily_total_pnl : 0, true) },
        ],
        confirmText: halted ? "Resume" : "Pause Desk",
        onConfirm: async () => {
          await apiPost("/api/control/halt", { halted: !halted });
          showToast(halted ? "Desk resumed" : "Desk paused");
        },
      });
    });

    $("btnFlattenAll").addEventListener("click", () => {
      openSafetyModal({
        badge: "Emergency Flatten",
        title: "Flatten All Open Positions?",
        sub: "Closes all open paper positions immediately.",
        facts: [
          { label: "Open Positions", value: String((state.latest && state.latest.positions || []).length) },
          {
            label: "Delta (Live)",
            value: (state.latest && state.latest.mirror && state.latest.mirror.paper_only)
              ? "LOCKED (Paper Only)"
              : (state.latest && state.latest.mirror && !state.latest.mirror.paused) ? "LIVE" : "PAUSED",
          },
        ],
        confirmText: "Flatten All",
        onConfirm: async () => {
          const r = await apiPost("/api/control/flatten", {});
          showToast(`Flattened ${r.closed || 0} positions`);
        },
      });
    });

    // Per-instrument Pause/Resume + clickable strategy toggle pills on 11 Instrument Lane Cards (gated via openSafetyModal)
    $("laneCardsGrid").addEventListener("click", (e) => {
      const pauseBtn = e.target.closest("[data-pause-und]");
      if (pauseBtn) {
        if (pauseBtn.disabled) return;
        const u = pauseBtn.getAttribute("data-pause-und");
        const pausedSet = new Set((state.latest?.risk?.paused_underlyings) || []);
        const isPaused = pausedSet.has(u);
        const openOnU = (state.latest?.positions || []).filter((p) => p.underlying === u).length;
        openSafetyModal({
          badge: isPaused ? "Resume Instrument" : "Pause Instrument",
          title: `${isPaused ? "Resume" : "Pause"} ${u} Entries?`,
          sub: isPaused
            ? `Re-enables automated new entries on ${u} immediately.`
            : `Blocks new entries on ${u}. Existing open positions remain managed by their exit plans.`,
          facts: [
            { label: "Instrument", value: u },
            { label: "Open Positions", value: String(openOnU) },
          ],
          confirmText: isPaused ? `Resume ${u}` : `Pause ${u}`,
          onConfirm: async () => {
            pauseBtn.disabled = true;
            try {
              const r = await apiPost(`/api/instrument/${encodeURIComponent(u)}/pause`, {});
              showToast(`${u}: ${r.paused ? "PAUSED (new entries blocked)" : "RESUMED"}`);
            } finally {
              pauseBtn.disabled = false;
            }
          },
        });
        return;
      }
      const pill = e.target.closest("[data-toggle-strat]");
      if (pill) {
        if (pill.disabled) return;
        const sid = pill.getAttribute("data-toggle-strat");
        pill.disabled = true;
        (async () => {
          try {
            const r = await apiPost(`/api/strategies/${encodeURIComponent(sid)}/toggle`, {});
            showToast(`${sid}: ${r.enabled ? "ENABLED" : "DISABLED"}`);
            const snap = await fetch("/api/state", { cache: "no-store" }).then((x) => (x.ok ? x.json() : null)).catch(() => null);
            if (snap) render(snap);
          } catch (err) {
            showToast(`Toggle blocked: ${err.message}`);
          } finally {
            pill.disabled = false;
          }
        })();
        return;
      }
      const laneCard = e.target.closest(".lane-card[data-und]");
      if (laneCard) {
        const u = laneCard.getAttribute("data-und");
        state.tradeBookMode = "PAPER";
        state.tradeUnderlying = u;
        state.tradeStrategy = "ALL";
        switchTab("trades");
        window.scrollTo({ top: 0, behavior: "smooth" });
      }
    });

    $("openPosBody").addEventListener("click", (e) => {
      const btn = e.target.closest(".btn-close-pos");
      if (!btn) return;
      const pid = btn.getAttribute("data-pid");
      openSafetyModal({
        badge: "Exit Position",
        title: "Close Single Open Position?",
        sub: `Exits position ${pid} immediately at live market price.`,
        facts: [{ label: "Position ID", value: pid }],
        confirmText: "Exit Now",
        onConfirm: async () => {
          await apiPost(`/api/positions/${encodeURIComponent(pid)}/close`, {});
          showToast(`Closed ${pid}`);
        },
      });
    });

    // Live desk filters
    $("liveGroupPills").addEventListener("click", (e) => {
      const b = e.target.closest(".seg-btn");
      if (!b) return;
      state.liveGroup = b.dataset.lgroup;
      $("liveGroupPills").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.latest) renderLiveTab(state.latest);
    });
    $("liveTypePills").addEventListener("click", (e) => {
      const b = e.target.closest(".seg-btn");
      if (!b) return;
      state.liveType = b.dataset.ltype;
      $("liveTypePills").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.latest) renderLiveTab(state.latest);
    });

    // Paper trades filters
    $("tradeRangePills").addEventListener("click", (e) => {
      const b = e.target.closest(".seg-btn");
      if (!b) return;
      state.tradeRange = b.dataset.range;
      state.tradeDayFilter = "";
      $("tradeRangePills").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.latest) renderTradesTab(state.latest);
    });
    $("tradeGroupPills").addEventListener("click", (e) => {
      const b = e.target.closest(".seg-btn");
      if (!b) return;
      state.tradeGroup = b.dataset.tgroup;
      $("tradeGroupPills").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.latest) renderTradesTab(state.latest);
    });
    $("tradeTypePills").addEventListener("click", (e) => {
      const b = e.target.closest(".seg-btn");
      if (!b) return;
      state.tradeType = b.dataset.ttype;
      $("tradeTypePills").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.latest) renderTradesTab(state.latest);
    });
    $("tradeQuickViews").addEventListener("click", (e) => {
      const b = e.target.closest("[data-qview]");
      if (!b) return;
      state.tradeQuickView = state.tradeQuickView === b.dataset.qview ? "" : b.dataset.qview;
      $("tradeQuickViews").querySelectorAll("[data-qview]").forEach((x) => x.classList.toggle("active", x.dataset.qview === state.tradeQuickView));
      if (state.latest) renderTradesTab(state.latest);
    });
    const syncTradeFilterPills = () => {
      $("tradeRangePills").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x.dataset.range === state.tradeRange));
      $("tradeGroupPills").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x.dataset.tgroup === state.tradeGroup));
      $("tradeTypePills").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x.dataset.ttype === state.tradeType));
      $("tradeQuickViews").querySelectorAll("[data-qview]").forEach((x) => x.classList.toggle("active", x.dataset.qview === state.tradeQuickView));
    };
    const scrollToTradeRows = () => {
      setTimeout(() => {
        const el = $("journalLedgerCard") || $("journalBody");
        if (el) el.scrollIntoView({ behavior: "smooth", block: "start" });
      }, 30);
    };
    on("heroEngineSplit", "click", (e) => {
      const btn = e.target.closest("[data-hero-engine]");
      if (!btn) return;
      state.tradeBookMode = "PAPER";
      try { sessionStorage.setItem("crypto_v2_trade_book", "PAPER"); } catch (_err) {}
      state.tradeRange = "TODAY";
      state.tradeGroup = "ALL";
      state.tradeType = btn.dataset.heroEngine || "ALL";
      state.tradeUnderlying = "ALL";
      state.tradeStrategy = "ALL";
      state.tradeQuickView = "";
      state.tradeDayFilter = "";
      syncTradeFilterPills();
      switchTab("trades");
      window.scrollTo({ top: 0, behavior: "smooth" });
    });
    on("btnAllTrades", "click", () => {
      state.tradeBookMode = "PAPER";
      try { sessionStorage.setItem("crypto_v2_trade_book", "PAPER"); } catch (_err) {}
      state.tradeRange = "ALL";
      state.tradeGroup = "ALL";
      state.tradeType = "ALL";
      state.tradeUnderlying = "ALL";
      state.tradeStrategy = "ALL";
      state.tradeQuickView = "";
      state.tradeDayFilter = "";
      syncTradeFilterPills();
      if (state.latest) renderTradesTab(state.latest);
      scrollToTradeRows();
    });
    on("journalSummaryGrid", "click", (e) => {
      const kpiCard = e.target.closest("[data-kpi-jump]");
      if (!kpiCard) return;
      const act = kpiCard.dataset.kpiJump;
      if (act === "all") {
        state.tradeUnderlying = "ALL";
        state.tradeStrategy = "ALL";
        state.tradeQuickView = "";
        state.tradeDayFilter = "";
      } else if (act === "win") {
        state.tradeQuickView = state.tradeQuickView === "WIN" ? "" : "WIN";
      } else if (act === "slip") {
        state.tradeQuickView = state.tradeQuickView === "HIGH_SLIP" ? "" : "HIGH_SLIP";
      }
      syncTradeFilterPills();
      if (state.latest) renderTradesTab(state.latest);
      scrollToTradeRows();
    });
    $("btnResetTrades").addEventListener("click", () => {
      state.tradeBookMode = "PAPER";
      try { sessionStorage.setItem("crypto_v2_trade_book", "PAPER"); } catch (_err) {}
      state.tradeRange = "ALL";
      state.tradeGroup = "ALL";
      state.tradeType = "ALL";
      state.tradeUnderlying = "ALL";
      state.tradeStrategy = "ALL";
      state.tradeQuickView = "";
      state.tradeDayFilter = "";
      syncTradeFilterPills();
      if (state.latest) renderTradesTab(state.latest);
    });
    on("btnPerfClear", "click", () => {
      state.tradeUnderlying = "ALL";
      state.tradeStrategy = "ALL";
      if (state.latest) renderTradesTab(state.latest);
    });
    on("tradeBookModePills", "click", (e) => {
      const b = e.target.closest(".seg-btn");
      if (!b || !b.dataset.book) return;
      state.tradeBookMode = b.dataset.book;
      try { sessionStorage.setItem("crypto_v2_trade_book", state.tradeBookMode); } catch (_err) {}
      state.tradeStrategy = "ALL";
      if (state.latest) renderTradesTab(state.latest);
    });
    on("shadowOpenStrip", "click", (e) => {
      if (e.target.closest("[data-shadow-all]")) {
        state.tradeStrategy = "ALL";
        if (state.latest) renderTradesTab(state.latest);
        return;
      }
      const card = e.target.closest("[data-filter-shadow]");
      if (!card) return;
      const sid = card.dataset.filterShadow;
      state.tradeStrategy = state.tradeStrategy === sid ? "ALL" : sid;
      if (state.latest) renderTradesTab(state.latest);
    });
    $("btnSaveView").addEventListener("click", () => {
      const name = `${state.tradeGroup}/${state.tradeType}/${state.tradeRange}${state.tradeQuickView ? "/" + state.tradeQuickView : ""}`;
      state.savedViews.push({
        name,
        range: state.tradeRange,
        group: state.tradeGroup,
        type: state.tradeType,
        qv: state.tradeQuickView,
      });
      try { localStorage.setItem("crypto_v2_saved_views", JSON.stringify(state.savedViews)); } catch (_e) {}
      renderSavedViews();
      showToast(`Saved view: ${name}`);
    });
    $("savedViewsStrip").addEventListener("click", (e) => {
      const del = e.target.closest("[data-svdel]");
      if (del) {
        state.savedViews.splice(Number(del.dataset.svdel), 1);
        try { localStorage.setItem("crypto_v2_saved_views", JSON.stringify(state.savedViews)); } catch (_e) {}
        renderSavedViews();
        return;
      }
      const chip = e.target.closest("[data-sv]");
      if (chip) {
        const v = state.savedViews[Number(chip.dataset.sv)];
        if (v) {
          state.tradeRange = v.range;
          state.tradeGroup = v.group;
          state.tradeType = v.type;
          state.tradeQuickView = v.qv;
          syncTradeFilterPills();
          if (state.latest) renderTradesTab(state.latest);
        }
      }
    });
    $("indexStrategyMatrix").addEventListener("click", (e) => {
      const card = e.target.closest("[data-filter-und]");
      if (!card) return;
      const u = card.dataset.filterUnd;
      state.tradeUnderlying = state.tradeUnderlying === u ? "ALL" : u;
      state.tradeStrategy = "ALL";
      if (state.latest) renderTradesTab(state.latest);
    });
    on("strategyDrilldownPanel", "click", (e) => {
      const closeBtn = e.target.closest("[data-drill-close]");
      if (closeBtn) {
        state.tradeUnderlying = "ALL";
        state.tradeStrategy = "ALL";
        if (state.latest) renderTradesTab(state.latest);
        return;
      }
      const allUndBtn = e.target.closest("[data-drill-all]");
      if (allUndBtn) {
        state.tradeUnderlying = allUndBtn.dataset.drillAll;
        state.tradeStrategy = "ALL";
        if (state.latest) renderTradesTab(state.latest);
        return;
      }
      const sCard = e.target.closest("[data-filter-strat]");
      if (!sCard) return;
      const sid = sCard.dataset.filterStrat;
      const life = sCard.dataset.stratLife || "PAPER";
      if (state.tradeStrategy === sid) {
        state.tradeStrategy = "ALL";
      } else {
        state.tradeStrategy = sid;
        state.tradeBookMode = life === "SHADOW" ? "SHADOW" : "PAPER";
      }
      if (state.latest) renderTradesTab(state.latest);
    });
    $("journalBody").addEventListener("click", (e) => {
      const row = e.target.closest("tr[data-tidx]");
      if (!row) return;
      const tr = ($("journalBody")._trades || [])[Number(row.dataset.tidx)];
      if (tr) openTradeDrawer(tr);
    });

    // Mirror controls
    $("btnSyncDeltaFunds").addEventListener("click", async () => {
      const btn = $("btnSyncDeltaFunds");
      if (btn.disabled) return;
      btn.disabled = true;
      try {
        const r = await apiPost("/api/mirror/sync-wallet", {});
        showToast(r.error ? `Sync: ${r.error}` : `Wallet synced: ${fmtInr(r.wallet_balance_inr)}`);
      } catch (err) {
        showToast(`Error: ${err.message}`);
      } finally {
        btn.disabled = false;
      }
    });
    $("btnToggleDeltaMirror").addEventListener("click", () => {
      const paused = Boolean(!state.latest || !state.latest.mirror || state.latest.mirror.paused);
      openSafetyModal({
        badge: paused ? "Enable Live Orders" : "Pause Live Mirror",
        title: paused ? "Resume Delta Live Mirror?" : "Pause Delta Live Mirror?",
        sub: paused ? "Submits real orders to Delta Exchange India using your .env API keys." : "Stops live mirroring immediately; 24/7 paper desk continues.",
        facts: [{ label: "Current State", value: paused ? "PAUSED" : "LIVE" }],
        confirmText: paused ? "Resume Mirror" : "Pause Mirror",
        onConfirm: async () => {
          await apiPost("/api/mirror/toggle", { paused: !paused });
          showToast(paused ? "Delta Mirror resumed" : "Delta Mirror paused");
        },
      });
    });
    $("btnExitAllDelta").addEventListener("click", () => {
      openSafetyModal({
        badge: "Delta Close All",
        title: "Close All Open Delta Positions?",
        sub: "Calls Delta Exchange India POST /v2/positions/close_all and flattens paper positions.",
        facts: [{ label: "Action", value: "POST /v2/positions/close_all" }],
        confirmText: "Close All Now",
        onConfirm: async () => {
          await apiPost("/api/control/flatten", {});
          showToast("Close-all command sent");
        },
      });
    });

    // Analytics filters
    $("gateRangeFilter").addEventListener("click", async (e) => {
      const b = e.target.closest(".seg-btn");
      if (!b) return;
      state.gateRange = b.dataset.grange;
      $("gateRangeFilter").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      const data = await fetch(`/api/gate-funnel?range=${encodeURIComponent(state.gateRange)}`).then((r) => r.json()).catch(() => null);
      if (data) {
        state.gateData = data;
        renderGateFunnel(data);
      }
    });
    $("edgeDimTabs").addEventListener("click", (e) => {
      const b = e.target.closest(".seg-btn");
      if (!b) return;
      state.edgeDim = b.dataset.dim;
      $("edgeDimTabs").querySelectorAll(".seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.latest) renderAnalyticsTab(state.latest);
    });
    $("edgeInstrumentFilter").addEventListener("change", (e) => {
      state.edgeInstrument = e.target.value;
      if (state.latest) renderAnalyticsTab(state.latest);
    });
    on("instDiagCards", "click", (e) => {
      const dc = e.target.closest("[data-diag-und]");
      if (!dc) return;
      state.tradeBookMode = "PAPER";
      state.tradeUnderlying = dc.dataset.diagUnd;
      state.tradeStrategy = "ALL";
      switchTab("trades");
      window.scrollTo({ top: 0, behavior: "smooth" });
    });
    $("dailyCalendarHeatmap").addEventListener("click", (e) => {
      const tile = e.target.closest("[data-cal-day]");
      if (!tile) return;
      state.tradeBookMode = "PAPER";
      state.tradeDayFilter = tile.dataset.calDay;
      switchTab("trades");
      showToast(`Filtered Trade to ${state.tradeDayFilter}`);
    });

    // Analytics / Settings: Reconcile Plugins & Desk Logs
    on("btnReconcilePlugins", "click", async () => {
      const btn = $("btnReconcilePlugins");
      if (btn && btn.disabled) return;
      if (btn) btn.disabled = true;
      try {
        const r = await apiPost("/api/plugins/reconcile", {});
        showToast(`Reconciled: ${(r.loaded || []).length} loaded · ${(r.reloaded || []).length} reloaded`);
      } catch (err) {
        showToast(`Reconcile error: ${err.message}`);
      } finally {
        if (btn) btn.disabled = false;
      }
    });
    on("btnRefreshLogs", "click", async () => {
      await loadLogs();
      showToast("Logs refreshed");
    });
  }

  async function init() {
    try {
      if (localStorage.getItem("crypto_v2_density") === "compact") {
        document.body.classList.add("compact-mode");
        if ($("btnDensityToggle")) $("btnDensityToggle").textContent = "Comfortable";
      }
      const savedBook = sessionStorage.getItem("crypto_v2_trade_book");
      if (savedBook === "SHADOW" || savedBook === "PAPER") state.tradeBookMode = savedBook;
    } catch (_e) {}

    bindEvents();
    try {
      const savedTab = location.hash === "#checkmate" ? "checkmate" : sessionStorage.getItem("crypto_v2_active_tab");
      if (savedTab && document.getElementById(`tab-${savedTab}`)) switchTab(savedTab);
    } catch (_e) {}
    if (location.hash === "#checkmate") switchTab("checkmate");
    window.addEventListener("hashchange", () => { if (location.hash === "#checkmate") switchTab("checkmate"); });
    await refreshCsrfToken();
    try {
      const pBoot = sessionStorage.getItem("crypto_v2_pending_restart_boot") || "";
      const pFiles = sessionStorage.getItem("crypto_v2_pending_restart_files") || "";
      if (pBoot && state.bootId && pBoot === state.bootId && $("codeChangeBanner")) {
        $("codeChangeText").textContent = `Code updated on disk (${pFiles || "desk files"}) — restart desk to apply changes.`;
        $("codeChangeBanner").classList.remove("hidden");
      } else if (pBoot && state.bootId && pBoot !== state.bootId) {
        sessionStorage.removeItem("crypto_v2_pending_restart_boot");
        sessionStorage.removeItem("crypto_v2_pending_restart_files");
      }
    } catch (_e) {}

    const acceptSnapshot = (snap) => {
      if (!snap || !snap.ts_ms || Date.now() - snap.ts_ms > 15000) return false;
      if (state.latest?.boot_id === snap.boot_id) {
        if (snap.snapshot_seq != null && state.latest?.snapshot_seq != null && snap.snapshot_seq < state.latest.snapshot_seq) return false;
        if (state.latest?.ts_ms > snap.ts_ms) return false;
      }
      render(snap);
      return true;
    };
    const pullState = async () => {
      const snap = await fetch("/api/state", { cache: "no-store", signal: AbortSignal.timeout(8000) }).then((r) => (r.ok ? r.json() : null)).catch(() => null);
      return acceptSnapshot(snap) ? snap : null;
    };
    await pullState().catch((err) => console.error("Dashboard snapshot failed", err));

    let es = null;
    let backoffMs = 1500;
    let reconnectTimer = null;
    let lastStreamMs = Date.now();

    const disconnectStream = () => {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
      if (es) { try { es.close(); } catch (_e) {} es = null; }
    };
    const connectStream = () => {
      if (document.hidden) return;
      reconnectTimer = null;
      if (es) { try { es.close(); } catch (_e) {} }
      es = new EventSource("/api/stream");
      es.onopen = () => {
        backoffMs = 1500;
        refreshCsrfToken();
      };
      es.onmessage = (ev) => {
        try { if (acceptSnapshot(JSON.parse(ev.data))) lastStreamMs = Date.now(); } catch (err) { console.error("Dashboard render failed", err); }
      };
      es.onerror = () => {
        try { es.close(); } catch (_e) {}
        es = null;
        if (document.hidden) return;
        if (Date.now() - lastStreamMs >= 8000) {
          showFeedPopup("Desk Stream Disconnected", "Lost connection to live backend stream. Trying to reconnect...");
        }
        clearTimeout(reconnectTimer);
        reconnectTimer = setTimeout(connectStream, backoffMs);
        backoffMs = Math.min(8000, Math.round(backoffMs * 1.6));
      };
    };
    document.addEventListener("visibilitychange", () => {
      if (document.hidden) {
        disconnectStream();
      } else {
        lastStreamMs = Date.now();
        connectStream();
        pullState().catch(() => null);
      }
    });
    if (!document.hidden) connectStream();

    // Resilient fallback poll if SSE stalls for > 10s (paused when tab is hidden)
    setInterval(async () => {
      if (document.hidden) return;
      if (Date.now() - lastStreamMs > 10000) {
        if (!reconnectTimer && !es) connectStream();
        const snap = await pullState().catch(err => { console.error("Desk recovery failed", err); return null; });
        if (!snap) {
          showFeedPopup("Desk Stream Unreachable", "Live feed and backend status updates stopped responding.");
        }
      }
    }, 10000);
  }

  init();
})();
