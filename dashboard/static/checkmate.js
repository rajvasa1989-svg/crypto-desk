(() => {
  "use strict";
  const symbols = ["ETH", "SOL", "XRP", "DOGE", "LTC", "ZEC", "AAVE"];
  const esc = x => String(x ?? "—").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
  const num = (x, digits = 0, signed = false) => Number.isFinite(x)
    ? (signed && x > 0 ? "+" : "") + x.toFixed(digits).replace("-", "−") : "—";
  const time = ms => ms ? new Date(ms).toLocaleString("en-GB", {
    timeZone:"Asia/Kolkata", day:"2-digit", month:"short", hour:"2-digit", minute:"2-digit", hourCycle:"h23"
  }) + " IST" : "—";
  const bias = b => ({BULL:"↑ Up",BEAR:"↓ Down",NEUTRAL:"No call"})[b] || "—";
  const tone = n => n > 0 ? "cm-up" : n < 0 ? "cm-down" : "";
  const pct = (n, digits = 1) => Number.isFinite(n) ? num(n, digits) + "%" : "—";
  const signedPct = (n, digits = 2) => Number.isFinite(n) ? num(n, digits, true) + "%" : "—";
  const inr = (n, signed = true) => Number.isFinite(n)
    ? (n < 0 ? "−₹" : (signed && n > 0 ? "+₹" : "₹")) + Math.abs(n).toLocaleString("en-IN", { maximumFractionDigits: 0 })
    : "—";
  const book = k => ({PAPER:"Paper",SHADOW:"Shadow",UNKNOWN:"Unlabelled"})[k] || "Unlabelled";
  const metric = (label, value, detail, cls = "") => `<div class="cm-metric"><span>${label}</span><strong class="${cls}">${value}</strong><small>${detail}</small></div>`;
  const table = (head,body) => `<div class="cm-scroll"><table><thead><tr>${head.map(h=>`<th>${h}</th>`).join("")}</tr></thead><tbody>${body}</tbody></table></div>`;
  const result = k => ({right:"Raw hit", wrong:"Raw miss", pending:"Waiting", missing:"Price missing", flat:"Unchanged"})[k] || "—";
  const pathLabel = p => ({
    TARGET_WIN: "Target hit",
    STOPPED_OUT_LOSS: "Stopped out",
    TIMEOUT_WIN: "Timeout net win",
    TIMEOUT_LOSS: "Timeout net loss",
    PENDING: "Waiting",
    MISSING: "Price missing",
  })[p] || "—";

  function evalCell(ev, dir) {
    if (!ev || !ev.status) return `<span>${bias(dir)}</span><small>—</small>`;
    if (ev.status === "pending" || ev.status === "missing") {
      return `<span>${bias(dir)}</span><small>${pathLabel(ev.path_outcome)}</small>`;
    }
    const cls = ev.net_win ? "cm-up" : "cm-down";
    const recTag = ev.stopped_then_recovered ? " · recov. @36h" : "";
    return `<span class="${cls}">${bias(dir)} · ${signedPct(ev.net_return_pct, 2)}</span><small>${pathLabel(ev.path_outcome)}${recTag}</small>`;
  }

  function record(label, s = {}) {
    const epCount = s.episode_count || 0;
    const rawCount = s.raw_signal_count || s.calls || 0;
    const epStr = epCount ? `${s.settled_episodes || 0}/${epCount}` + (rawCount > epCount ? ` (${rawCount} raw)` : "") : "0";
    const stopStr = `${s.stopped_out_count || 0}` + (s.stopped_then_recovered_count ? ` (${s.stopped_then_recovered_count} recov.)` : "");
    return `<tr>
      <th>${label}</th>
      <td>${epStr}</td>
      <td><b class="${tone((s.unique_episode_accuracy ?? 50) - 50)}">${pct(s.unique_episode_accuracy)}</b></td>
      <td>${pct(s.per_strategy_signal_accuracy)}</td>
      <td class="${tone(s.net_expectancy_pct)}">${signedPct(s.net_expectancy_pct, 2)}</td>
      <td class="${tone(s.sim_net_pnl_inr)}">${inr(s.sim_net_pnl_inr)}</td>
      <td>${stopStr}</td>
      <td>${pct(s.raw_36h_direction_accuracy)}</td>
    </tr>`;
  }

  const headings = [
    "Prediction source",
    "Episodes (settled)",
    "Unique Ep. Net Win %",
    "Per-Signal Net Win %",
    "Net Expectancy",
    "If Traded (₹5k)",
    "Stopped Out",
    "Raw 36h (Legacy)",
  ];

  function compare(groups) {
    const keys = ["PAPER","SHADOW",...(groups.UNKNOWN?["UNKNOWN"]:[])];
    return keys.map(k => {
      const g = groups[k] || {}, m = g.paired_model || {}, d = g.paired_desk || {};
      const a = g.net_model_wins || 0, b = g.net_desk_wins || 0;
      const ra = g.model_wins || 0, rb = g.desk_wins || 0;
      const lead = a === b ? "Tied net" : (a > b ? "Checkmate" : "Our code") + " leads net by " + Math.abs(a - b);
      const summary = !m.calls
        ? "Waiting for both sides to make a call"
        : !a && !b && !ra && !rb
          ? "No disagreement settled yet"
          : `${lead} (Net: Checkmate ${a} vs Desk ${b} · Raw 36h: ${ra} vs ${rb})`;
      return `<div class="cm-head"><h4>${book(k)} signals</h4><span>${summary}</span></div>
        ${table(headings,
          record("Checkmate · same signals", m) +
          record("Our code · same signals", d) +
          record("Our code · all eligible", g.desk)
        )}`;
    }).join("");
  }

  function horizonsSection(horizons) {
    const order = [
      ["1h", "1 Hour"],
      ["4h", "4 Hours"],
      ["12h", "12 Hours"],
      ["36h", "36 Hours (Full Window)"],
      ["actual_exit", "Actual Trade Exit (Paired)"],
    ];
    const body = order.map(([k, label]) => {
      const h = horizons?.[k] || {};
      const stopStr = k === "actual_exit"
        ? "—"
        : `${h.stopped_out_count || 0}` + (h.stopped_then_recovered_count ? ` (${h.stopped_then_recovered_count} recov.)` : "");
      return `<tr>
        <th>${label}</th>
        <td>${h.settled_episodes || 0}/${h.episode_count || 0}</td>
        <td><b>${pct(h.net_after_cost_win_rate)}</b></td>
        <td class="${tone(h.net_expectancy_pct)}">${signedPct(h.net_expectancy_pct, 2)}</td>
        <td class="${tone(h.sim_net_pnl_inr)}">${inr(h.sim_net_pnl_inr)}</td>
        <td>${stopStr}</td>
        <td>${pct(h.raw_36h_direction_accuracy)}</td>
      </tr>`;
    }).join("");
    return `<section>
      <div class="cm-head"><h3>Multi-Horizon Alignment (Net of Delta India Costs)</h3><span>1h · 4h · 12h · 36h · Actual Trade Exit</span></div>
      <p class="cm-summary">Evaluates deduplicated episodes across practical crypto holding horizons using intrabar 1m Triple-Barrier paths and Delta India fees + 18% GST + slippage + 8h funding.</p>
      ${table(["Horizon", "Settled / Ep.", "Net Win %", "Net Expectancy", "If Traded (₹5k)", "Stopped Out", "Raw Dir (Legacy)"], body)}
    </section>`;
  }

  const strategyName = id => ({
    sol_fut_basis_snapback_1h:"SOL · Price gap reversal (1 hour)",
    sol_fut_cx_eth_btc_mom_1h:"SOL · Bitcoin and Ethereum momentum (1 hour)"
  })[id] || (id||"").replaceAll("_"," ").replace(" fut "," futures ");

  function historyRows(rows, solo = false) {
    if (!rows.length) return `<p class="cm-empty">${solo?"No independent up or down forecasts recorded yet.":"No matching strategy signals recorded yet."}</p>`;
    const cols = [
      "Coin & time",
      ...(solo ? [] : ["Strategy", "Our code (Net)"]),
      "Checkmate (Net)",
      "Costs & Raw 36h",
      "Episode",
      "Due",
    ];
    return table(cols, rows.map(r => {
      const ev = r.model_eval || r.desk_eval || {};
      const costStr = Number.isFinite(ev.total_cost_pct)
        ? `Cost ${num(ev.total_cost_pct, 2)}% (${ev.funding_slots || 0}f)`
        : "—";
      const rawMove = Number.isFinite(r.move)
        ? `<span class="${tone(r.move)}">Raw ${num(r.move, 2, true)}%</span><small>${costStr}</small>`
        : `<small>${r.excluded ? "Excluded" : result(r.desk || r.model)}</small>`;
      const reason = r.excluded ? "No valid model comparison" : r.ml_bias === "NEUTRAL" ? "Desk only" : r.ml_bias === r.desk_direction ? "Agree" : "Disagree";
      const epTag = r.episode_id
        ? (r.is_episode_lead ? `Lead` : `Overlap`) + `<small>×${r.concurrent_overlaps || 1} (w=${num(r.uniqueness_weight, 2)})</small>`
        : "—";
      return `<tr>
        <th>${esc(r.underlying)}<small>${time(r.ts_ms)}</small></th>
        ${solo ? "" : `<td title="${esc(r.strategy_id)}">${esc(strategyName(r.strategy_id))}<small>${book(r.book)} · ${reason}</small></td><td>${evalCell(r.desk_eval, r.desk_direction)}</td>`}
        <td>${r.excluded ? "—" : evalCell(r.model_eval, r.ml_bias)}</td>
        <td>${rawMove}</td>
        <td>${epTag}</td>
        <td>${time(r.due)}</td>
      </tr>`;
    }).join(""));
  }

  window.renderCheckmate = (root, data) => {
    const key = JSON.stringify(data);
    if (root.cmKey === key) return;
    const filter = root.querySelector("select")?.value || "ALL";
    const opened = new Set([...root.querySelectorAll("details[open]")].map(d => d.id));
    const live = data.worker === "V6_LIVE_WEIGHTS" && data.batch?.bar_close_ms;
    const batch = (data.batch?.bar_close_ms ? data.batch : data.saved_batch) || {};
    const sc = data.scorecard || {}, solo = sc.standalone || {}, groups = sc.groups || {};
    const hist = data.validation || {}, past = hist.overall || {}, scores = batch.scores || {};
    const cm = sc.cost_model || {};
    const n = b => Object.values(scores).filter(x => x[1] === b).length;
    const c = data.counts || {}, pairs = (c.CONFIRM || 0) + (c.DISAGREE || 0);
    const rows = sc.recent || data.recent || [];
    const label = data.offline ? "Saved report" : live ? "Updating automatically" : data.worker === "V6_WORKER_FAILED" ? "Update failed" : "Awaiting new predictions";
    const counts = Object.keys(scores).length;
    const callCount = n("BULL") + n("BEAR");
    const snapshot = !live || data.offline;

    root.innerHTML = `<div class="cm-title"><div><div class="cm-label">Tradable Edge Review · Path-Aware Triple-Barrier &amp; Delta India Costs</div>
      <h2>Checkmate ML</h2><p>Net-of-cost tradable edge of Checkmate predictions vs our strategies (with legacy Raw 36h kept for continuity).</p></div>
      <div class="cm-status"><span class="${live && !data.offline ? "cm-up" : ""}">● &nbsp;${label}</span>Observation only · No orders</div></div>
      <div class="cm-grid">
        ${metric(
          "Net Path-Aware Episode Win %",
          pct(solo.net_after_cost_win_rate),
          `Exp ${signedPct(solo.net_expectancy_pct, 2)} · ${solo.settled_episodes || 0}/${solo.episode_count || 0} ep · Raw 36h: ${pct(solo.raw_36h_direction_accuracy)}`,
          tone((solo.net_expectancy_pct ?? 0))
        )}
        ${metric(
          "If Model Traded (₹5k/call)",
          inr(solo.sim_net_pnl_inr),
          `${solo.stopped_out_count || 0} stopped (${solo.stopped_then_recovered_count || 0} recov. @36h) · Avg cost ${pct(solo.avg_cost_pct, 2)}`,
          tone(solo.sim_net_pnl_inr)
        )}
        ${metric(
          snapshot ? "Saved predictions" : "Current predictions",
          counts ? callCount + " of " + counts + " calls" : "Waiting",
          n("BULL") + " up · " + n("BEAR") + " down · " + n("NEUTRAL") + " no call"
        )}
        ${metric(
          "Agreement / Past OOS",
          pairs ? pct(100 * c.CONFIRM / pairs) : pct(past.directional_pct),
          pairs ? `${c.CONFIRM}/${pairs} agreed · Past OOS ${pct(past.directional_pct)}` : (past.signals ? `Past OOS: ${past.correct_direction}/${past.signals} raw` : "No shared calls yet")
        )}
      </div>
      <section><div class="cm-head"><h3>What does it expect? (Live Model vs If Model Traded)</h3><span>${time(batch.bar_close_ms)}${!snapshot ? " · Next update " + time(batch.bar_close_ms + 43200000) : ""}</span></div>
        <p class="cm-summary">${!counts ? "Waiting for the first set of predictions." : !callCount ? "Checkmate has no clear direction for any coin. Our strategies can still trade." : "Each coin shows Checkmate's current call, deduplicated Net Path-Aware Episode accuracy, and simulated net P&L (₹5,000 notional/call after Delta India fees, GST, slippage, and 8h funding)."}</p>
        ${table(
          ["Coin", "Prediction", "Episodes", "Net Ep. Win %", "If Model Traded (Net)", "Raw 36h (Legacy)", "Past OOS (Raw)"],
          symbols.map(s => {
            const b = scores[s]?.[1], h = hist.by_symbol?.[s] || {}, a = sc.by_coin?.[s] || {};
            const simTxt = a.settled_episodes
              ? `<span class="${tone(a.sim_net_pnl_inr)}">${inr(a.sim_net_pnl_inr)}</span><small>Exp ${signedPct(a.net_expectancy_pct, 2)} · ${a.stopped_out_count || 0} SL</small>`
              : `<span class="muted">${a.pending_episodes ? `${a.pending_episodes} pending` : "—"}</span>`;
            return `<tr>
              <th>${s}</th>
              <td class="${b === "BULL" ? "cm-up" : b === "BEAR" ? "cm-down" : ""}">${bias(b)}</td>
              <td>${a.settled_episodes || 0}/${a.episode_count || 0}</td>
              <td><b>${pct(a.net_after_cost_win_rate)}</b></td>
              <td>${simTxt}</td>
              <td>${pct(a.raw_36h_direction_accuracy)}</td>
              <td>${pct(h.directional_pct)}<small>${h.signals ? h.signals + " calls" : "—"}</small></td>
            </tr>`;
          }).join("")
        )}
        <div class="cm-foot">Cost model: Maker ${cm.maker_fee_pct ?? 0.02}% / Taker ${cm.taker_fee_pct ?? 0.05}% + ${cm.gst_pct ?? 18}% GST · Slippage ${cm.major_slippage_bps_side ?? 4} bps (major) / ${cm.alt_slippage_bps_side ?? 8} bps (alt) per side · 8h funding at 00/08/16 UTC.</div></section>
      ${horizonsSection(sc.horizons)}
      <section><div class="cm-head"><h3>Checkmate vs our code (Unique Episodes vs Per-Strategy Signals)</h3><span>${data.total || 0} recent strategy signals · Up to 200</span></div>
        <p class="cm-summary">${!pairs ? "There is no winner yet. We need both sides to predict up or down, then wait for the result. " : ""}Overlapping same-coin/same-direction windows and shared forecasts are deduplicated into Independent Episodes so autocorrelation cannot inflate headline accuracy. Raw 36h is kept in the last column for historical continuity.</p>
        ${!data.scorecard ? '<p class="cm-empty">Automatic scoring starts when the updated desk process is running.</p>' : ""}
        ${compare(groups)}
        <div class="cm-foot">Strategy signals are evaluated with their own [exit_plan] SL/TP barriers when available (or causal 14h ATR 2x SL / 3x TP). Paper and shadow books are scored separately.</div></section>
      <section><div class="cm-head"><h3>How did each signal turn out?</h3><select aria-label="Filter recent signals by coin">${["ALL",...symbols].map(s=>`<option value="${s}">${s==="ALL"?"All coins":s}</option>`).join("")}</select></div>
        <div class="cm-counts">Agreed ${c.CONFIRM||0} · Disagreed ${c.DISAGREE||0} · No call ${c.NEUTRAL||0} · Excluded ${(data.heuristic||0)+(data.skipped||0)}</div>
        <div data-events></div><div class="cm-foot">Up to 20 recent signals. Intrabar 1m highs/lows are walked chronologically; hitting −Stop before +Target counts as a Stopped-Out Loss even if price recovers by hour 36.</div></section>
      <section><div class="cm-head"><h3>Checkmate on its own</h3><span>Up to 60 recent updates · ${sc.neutral||0} no calls</span></div>
        <p class="cm-summary">Every 12 hours we save predictions for all seven coins, even when none of our strategies sends a signal. Simulated trade results assume ₹5,000 notional per independent episode.</p>
        ${table(headings, record("Checkmate (Standalone)", solo))}${historyRows(sc.forecasts || [], true)}</section>
      <details id="cmHow"><summary>How is the score calculated?</summary>
        <p><strong>Path-Aware Triple-Barrier Scoring:</strong> Starting at the next full minute's open, we walk 1-minute intrabar highs and lows chronologically. A call only scores a <strong>Target Win</strong> if it hits +Target (strategy TP or 3× causal 1h ATR) before hitting −Stop (strategy SL or 2× causal 1h ATR). If −Stop is breached first and price later recovers by hour 36, it is scored a <strong>Stopped-Out Loss</strong>.</p>
        <p><strong>Independent Episode Deduplication:</strong> Overlapping windows on the same coin and direction—or multiple strategies sharing one 12h forecast—are grouped into a single Independent Episode (with uniqueness weight <code>1 / concurrent_overlaps</code>). We report both <strong>Unique Episode Net Win %</strong> (true model skill) and <strong>Per-Strategy Signal Net Win %</strong> side-by-side.</p>
        <p><strong>Delta India Cost &amp; Funding Hurdle:</strong> Round-trip maker/taker fees + 18% GST + liquidity-tier slippage + cumulative 8-hour perpetual funding (00:00, 08:00, 16:00 UTC) are deducted from every call. Moves smaller than total friction + funding count as net losses and reduce Net Expectancy %.</p>
        <p><strong>Legacy Continuity:</strong> Raw 36h open-to-close directional accuracy (<code>raw_36h_direction_accuracy</code>) is retained strictly as a secondary column for historical comparison.</p></details>
      <details id="cmNumbers"><summary>Model details · Scores and decision levels</summary>
        <p>These numbers measure direction, not the chance of winning. A score between the two levels gives no call. Each coin has different levels.</p>
        ${table(["Coin","Down below","Current score","Up above"],symbols.map(s=>{
          const t=batch.thresholds?.[s];return `<tr><th>${s}</th><td>${num(t?.median+t?.q05_short,4)}</td><td>${num(scores[s]?.[0],4,true)}</td><td>${num(t?.median+t?.q95_long,4,true)}</td></tr>`;
        }).join(""))}</details>`;
    const select = root.querySelector("select");
    select.value = filter;
    select.onchange = () => {
      root.querySelector("[data-events]").innerHTML = historyRows(rows.filter(r => select.value === "ALL" || r.underlying === select.value));
    };
    select.onchange();
    root.querySelectorAll("details").forEach(d => d.open = opened.has(d.id));
    root.cmKey = key;
  };
})();
