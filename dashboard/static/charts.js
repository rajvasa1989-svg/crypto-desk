/* Intraday v2 — Zero-dependency High-DPI Canvas Charting Engine (CSP-safe) */
(() => {
  "use strict";

  const COLORS = {
    green: "#3ecf8e",
    greenFillTop: "rgba(62, 207, 142, 0.28)",
    greenFillBot: "rgba(62, 207, 142, 0.01)",
    red: "#f16a6a",
    redFillTop: "rgba(241, 106, 106, 0.28)",
    redFillBot: "rgba(241, 106, 106, 0.01)",
    blue: "#58a6ff",
    blueFillTop: "rgba(88, 166, 255, 0.22)",
    blueFillBot: "rgba(88, 166, 255, 0.01)",
    amber: "#f2b84b",
    ddFill: "rgba(241, 106, 106, 0.16)",
    grid: "rgba(255, 255, 255, 0.06)",
    zeroLine: "rgba(255, 255, 255, 0.16)",
    textMuted: "#687385",
    textDim: "#9aa4b2",
    text: "#f0f3f8",
    bgSurface: "#0f1116",
  };

  function setupCanvas(canvas, fallbackW, fallbackH) {
    if (!canvas) return null;
    const rect = canvas.getBoundingClientRect();
    const w = Math.max(10, Math.round(rect.width || fallbackW || 300));
    const h = Math.max(10, Math.round(rect.height || fallbackH || 80));
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
      canvas.width = Math.round(w * dpr);
      canvas.height = Math.round(h * dpr);
    }
    const ctx = canvas.getContext("2d");
    if (!ctx) return null;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);
    return { ctx, w, h };
  }

  function fmtShortInr(v) {
    const n = Number(v || 0);
    const abs = Math.abs(n);
    const sign = n < 0 ? "-" : n > 0 ? "+" : "";
    if (abs >= 100000) return `${sign}₹${(abs / 100000).toFixed(2)}L`;
    if (abs >= 1000) return `${sign}₹${(abs / 1000).toFixed(1)}k`;
    return `${sign}₹${abs.toFixed(0)}`;
  }

  function fmtUsdPx(v) {
    const n = Number(v || 0);
    if (!Number.isFinite(n) || n === 0) return "$0";
    if (Math.abs(n) >= 1000) return `$${n.toLocaleString("en-US", { maximumFractionDigits: 1 })}`;
    if (Math.abs(n) >= 1) return `$${n.toLocaleString("en-US", { maximumFractionDigits: 3 })}`;
    return `$${n.toFixed(5)}`;
  }

  function fmtTimeHHMM(tsMs) {
    if (!tsMs) return "";
    const d = new Date(Number(tsMs));
    return d.toLocaleTimeString("en-IN", {
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
      timeZone: "Asia/Kolkata",
    });
  }

  // =========================================================================
  // PHASE 1: LIVE INTRADAY P&L AREA CURVE (HERO CARD)
  // =========================================================================
  function drawIntradayPnlCurve(canvas, points, currentNet = 0) {
    const setup = setupCanvas(canvas, 460, 66);
    if (!setup) return;
    const { ctx, w, h } = setup;
    const pad = { top: 8, right: 8, bottom: 14, left: 6 };
    const plotW = w - pad.left - pad.right;
    const plotH = h - pad.top - pad.bottom;

    const clean = (points || [])
      .map((p) => ({ ts: Number(p.ts_ms || 0), val: Number(p.net ?? p.pnl ?? 0) }))
      .filter((p) => Number.isFinite(p.val));

    if (clean.length < 2) {
      const yMid = pad.top + plotH / 2;
      ctx.save();
      ctx.strokeStyle = COLORS.zeroLine;
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(pad.left, yMid);
      ctx.lineTo(pad.left + plotW, yMid);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = COLORS.textMuted;
      ctx.font = '10.5px "Inter", -apple-system, sans-serif';
      ctx.textAlign = "center";
      ctx.fillText(
        clean.length === 1
          ? `Session net ${fmtShortInr(clean[0].val)} · intraday curve builds on live ticks`
          : `Session net ${fmtShortInr(currentNet)} · intraday curve builds on live ticks`,
        pad.left + plotW / 2,
        yMid - 6
      );
      ctx.restore();
      return;
    }

    const vals = clean.map((p) => p.val);
    let minV = Math.min(0, ...vals);
    let maxV = Math.max(0, ...vals);
    if (maxV - minV < 1e-6) {
      minV -= 100;
      maxV += 100;
    } else {
      const padV = (maxV - minV) * 0.14;
      minV -= padV;
      maxV += padV;
    }

    const xOf = (i) => pad.left + (i / (clean.length - 1)) * plotW;
    const yOf = (v) => pad.top + ((maxV - v) / (maxV - minV)) * plotH;
    const yZero = yOf(0);

    // Zero baseline
    ctx.save();
    ctx.strokeStyle = COLORS.zeroLine;
    ctx.lineWidth = 1;
    ctx.setLineDash([3, 3]);
    ctx.beginPath();
    ctx.moveTo(pad.left, yZero);
    ctx.lineTo(pad.left + plotW, yZero);
    ctx.stroke();
    ctx.setLineDash([]);

    // Peak-to-trough drawdown shading
    let runningPeak = clean[0].val;
    ctx.beginPath();
    let inDd = false;
    for (let i = 0; i < clean.length; i++) {
      const v = clean[i].val;
      if (v > runningPeak) runningPeak = v;
      const x = xOf(i);
      const yVal = yOf(v);
      const yPeak = yOf(runningPeak);
      if (runningPeak - v > 0.01) {
        if (!inDd) {
          ctx.moveTo(x, yPeak);
          inDd = true;
        }
        ctx.lineTo(x, yVal);
      } else if (inDd) {
        ctx.lineTo(x, yPeak);
        inDd = false;
      }
    }
    if (inDd) {
      ctx.lineTo(xOf(clean.length - 1), yOf(runningPeak));
    }
    ctx.fillStyle = "rgba(241, 106, 106, 0.10)";
    ctx.fill();

    // Main curve fill
    const lastVal = clean[clean.length - 1].val;
    const lineColor = lastVal > 0 ? COLORS.green : lastVal < 0 ? COLORS.red : COLORS.blue;
    const grad = ctx.createLinearGradient(0, pad.top, 0, pad.top + plotH);
    grad.addColorStop(0, lastVal > 0 ? COLORS.greenFillTop : lastVal < 0 ? COLORS.redFillTop : COLORS.blueFillTop);
    grad.addColorStop(1, lastVal > 0 ? COLORS.greenFillBot : lastVal < 0 ? COLORS.redFillBot : COLORS.blueFillBot);

    ctx.beginPath();
    ctx.moveTo(xOf(0), yZero);
    for (let i = 0; i < clean.length; i++) {
      ctx.lineTo(xOf(i), yOf(clean[i].val));
    }
    ctx.lineTo(xOf(clean.length - 1), yZero);
    ctx.closePath();
    ctx.fillStyle = grad;
    ctx.fill();

    // Stroke line
    ctx.beginPath();
    for (let i = 0; i < clean.length; i++) {
      const x = xOf(i);
      const y = yOf(clean[i].val);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    }
    ctx.strokeStyle = lineColor;
    ctx.lineWidth = 1.75;
    ctx.lineJoin = "round";
    ctx.stroke();

    // End live dot
    const ex = xOf(clean.length - 1);
    const ey = yOf(lastVal);
    ctx.beginPath();
    ctx.arc(ex, ey, 3, 0, Math.PI * 2);
    ctx.fillStyle = lineColor;
    ctx.fill();

    // Min/Max + time range labels
    ctx.fillStyle = COLORS.textMuted;
    ctx.font = '10px ui-monospace, "SFMono-Regular", Menlo, monospace';
    ctx.textAlign = "left";
    ctx.fillText(fmtTimeHHMM(clean[0].ts), pad.left, h - 2);
    ctx.textAlign = "right";
    ctx.fillText(fmtTimeHHMM(clean[clean.length - 1].ts), pad.left + plotW, h - 2);
    ctx.textAlign = "left";
    ctx.fillText(`H ${fmtShortInr(Math.max(...vals))} · L ${fmtShortInr(Math.min(...vals))}`, pad.left + 44, h - 2);
    ctx.restore();
  }

  // =========================================================================
  // PHASE 1: INDEX 60-MIN SPARKLINE
  // =========================================================================
  function drawSparkline(canvas, points) {
    const setup = setupCanvas(canvas, 220, 34);
    if (!setup) return;
    const { ctx, w, h } = setup;
    const pad = { top: 4, right: 4, bottom: 4, left: 4 };
    const plotW = w - pad.left - pad.right;
    const plotH = h - pad.top - pad.bottom;

    const clean = (points || [])
      .map((p) => Number(p.price ?? p.val ?? p))
      .filter((v) => Number.isFinite(v) && v > 0);

    if (clean.length < 2) {
      const yMid = pad.top + plotH / 2;
      ctx.strokeStyle = COLORS.grid;
      ctx.setLineDash([2, 3]);
      ctx.beginPath();
      ctx.moveTo(pad.left, yMid);
      ctx.lineTo(pad.left + plotW, yMid);
      ctx.stroke();
      ctx.setLineDash([]);
      return;
    }

    const first = clean[0];
    const last = clean[clean.length - 1];
    let minV = Math.min(...clean);
    let maxV = Math.max(...clean);
    if (maxV - minV < 1e-6) {
      minV -= 1;
      maxV += 1;
    }
    const xOf = (i) => pad.left + (i / (clean.length - 1)) * plotW;
    const yOf = (v) => pad.top + ((maxV - v) / (maxV - minV)) * plotH;

    const isUp = last >= first;
    const color = isUp ? COLORS.green : COLORS.red;
    const grad = ctx.createLinearGradient(0, pad.top, 0, pad.top + plotH);
    grad.addColorStop(0, isUp ? COLORS.greenFillTop : COLORS.redFillTop);
    grad.addColorStop(1, isUp ? COLORS.greenFillBot : COLORS.redFillBot);

    // Open reference line
    ctx.save();
    ctx.strokeStyle = COLORS.zeroLine;
    ctx.setLineDash([2, 3]);
    ctx.beginPath();
    ctx.moveTo(pad.left, yOf(first));
    ctx.lineTo(pad.left + plotW, yOf(first));
    ctx.stroke();
    ctx.setLineDash([]);

    // Area fill
    ctx.beginPath();
    ctx.moveTo(xOf(0), pad.top + plotH);
    for (let i = 0; i < clean.length; i++) {
      ctx.lineTo(xOf(i), yOf(clean[i]));
    }
    ctx.lineTo(xOf(clean.length - 1), pad.top + plotH);
    ctx.closePath();
    ctx.fillStyle = grad;
    ctx.fill();

    // Line
    ctx.beginPath();
    for (let i = 0; i < clean.length; i++) {
      const x = xOf(i);
      const y = yOf(clean[i]);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    }
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.5;
    ctx.lineJoin = "round";
    ctx.stroke();

    // End dot
    ctx.beginPath();
    ctx.arc(xOf(clean.length - 1), yOf(last), 2.5, 0, Math.PI * 2);
    ctx.fillStyle = color;
    ctx.fill();
    ctx.restore();
  }


  // =========================================================================
  // PHASE 2: TRADE FORENSICS PRICE PATH CHART (SLIDE-OVER DRAWER)
  // =========================================================================
  function drawTradeForensics(canvas, trade, pricePath) {
    const setup = setupCanvas(canvas, 480, 140);
    if (!setup) return;
    const { ctx, w, h } = setup;
    const pts = (pricePath || []).filter((p) => Number(p.price) > 0);
    if (pts.length < 2) {
      ctx.fillStyle = COLORS.textMuted;
      ctx.font = '11.5px "Inter", -apple-system, sans-serif';
      ctx.textAlign = "center";
      ctx.fillText("Insufficient price points for path chart.", w / 2, h / 2);
      return;
    }

    const pad = { top: 18, right: 16, bottom: 22, left: 54 };
    const plotW = w - pad.left - pad.right;
    const plotH = h - pad.top - pad.bottom;
    const prices = pts.map((p) => Number(p.price));
    let minP = Math.min(...prices);
    let maxP = Math.max(...prices);
    const spanP = maxP - minP;
    const minPad = Math.max(Math.abs(maxP || 1) * 0.002, 1e-6);
    const m = spanP > minPad ? spanP * 0.18 : minPad;
    minP -= m;
    maxP += m;

    const xOf = (i) => pad.left + (i / (pts.length - 1)) * plotW;
    const yOf = (p) => pad.top + ((maxP - p) / (maxP - minP)) * plotH;
    const entryP = Number(trade.entry_price || pts[0].price);
    const exitP = Number(trade.exit_price || pts[pts.length - 1].price);
    const isWin = Number(trade.net_pnl || 0) >= 0;
    const strokeCol = isWin ? COLORS.green : COLORS.red;

    ctx.save();
    ctx.font = '10px ui-monospace, "SFMono-Regular", Menlo, monospace';
    ctx.fillStyle = COLORS.textMuted;
    ctx.textAlign = "right";
    for (let g = 0; g <= 2; g++) {
      const v = minP + ((maxP - minP) * g) / 2;
      const y = yOf(v);
      ctx.strokeStyle = COLORS.grid;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + plotW, y);
      ctx.stroke();
      ctx.fillText(fmtUsdPx(v), pad.left - 6, y + 3);
    }

    const yEntry = yOf(entryP);
    ctx.strokeStyle = COLORS.blue;
    ctx.setLineDash([4, 3]);
    ctx.beginPath();
    ctx.moveTo(pad.left, yEntry);
    ctx.lineTo(pad.left + plotW, yEntry);
    ctx.stroke();
    ctx.setLineDash([]);

    const grad = ctx.createLinearGradient(0, pad.top, 0, pad.top + plotH);
    grad.addColorStop(0, isWin ? COLORS.greenFillTop : COLORS.redFillTop);
    grad.addColorStop(1, isWin ? COLORS.greenFillBot : COLORS.redFillBot);
    ctx.beginPath();
    ctx.moveTo(xOf(0), yEntry);
    pts.forEach((p, i) => ctx.lineTo(xOf(i), yOf(Number(p.price))));
    ctx.lineTo(xOf(pts.length - 1), yEntry);
    ctx.closePath();
    ctx.fillStyle = grad;
    ctx.fill();

    ctx.beginPath();
    pts.forEach((p, i) => {
      const x = xOf(i);
      const y = yOf(Number(p.price));
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.strokeStyle = strokeCol;
    ctx.lineWidth = 2;
    ctx.stroke();

    const x0 = xOf(0);
    const x1 = xOf(pts.length - 1);
    const y1 = yOf(exitP);
    ctx.beginPath();
    ctx.arc(x0, yEntry, 4, 0, Math.PI * 2);
    ctx.fillStyle = COLORS.blue;
    ctx.fill();

    ctx.beginPath();
    ctx.arc(x1, y1, 4.5, 0, Math.PI * 2);
    ctx.fillStyle = strokeCol;
    ctx.fill();

    ctx.font = '10px "Inter", -apple-system, sans-serif';
    ctx.fillStyle = COLORS.blue;
    ctx.textAlign = "left";
    ctx.fillText(`Entry ${fmtUsdPx(entryP)}`, x0 + 6, Math.max(12, yEntry - 6));
    ctx.fillStyle = strokeCol;
    ctx.textAlign = "right";
    ctx.fillText(`${trade.exit_reason || "EXIT"} ${fmtUsdPx(exitP)}`, x1 - 6, Math.max(12, y1 - 6));

    ctx.fillStyle = COLORS.textMuted;
    ctx.textAlign = "left";
    ctx.fillText(fmtTimeHHMM(pts[0].ts_ms), pad.left, h - 5);
    ctx.textAlign = "right";
    ctx.fillText(fmtTimeHHMM(pts[pts.length - 1].ts_ms), pad.left + plotW, h - 5);
    ctx.restore();
  }

  window.DeskCharts = {
    COLORS,
    setupCanvas,
    fmtShortInr,
    fmtTimeHHMM,
    drawIntradayPnlCurve,
    drawSparkline,
    drawTradeForensics,
  };
})();
