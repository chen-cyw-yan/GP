/**
 * 买卖足迹 Canvas 渲染（与 order_link.py 生成页一致）
 */
(function (global) {
  let DATA = null;
  let fullPayload = null;
  let viewMode = "daily";
  let canvas, ctx, statsTable, chartArea, statsWrap, chartOverlay;
  let crosshairLine, crosshairPrice, barTooltip;
  let dzChart = null;
  let syncScroll = false;
  let lastMouseEvent = null;
  let initialized = false;

  const C = {
    bg: "#0d0d0d",
    grid: "#1e222d",
    axis: "#444",
    text: "#787b86",
    textBright: "#d1d4dc",
    buyStrong: "#ef232a",
    sellStrong: "#14b143",
    barBuy: "#ef232a",
    barSell: "#14b143",
  };

  const PRICE_AXIS_W = 58;
  const MIN_COL_W = 72;
  const MAX_COL_W = 320;
  const LABEL_W = 52;

  const view = {
    startPct: 0,
    endPct: 100,
    priceMin: 0,
    priceMax: 1,
    priceAutoFit: true,
  };

  const drawState = {
    hitBars: [],
    top: 0,
    bottom: 0,
    right: 0,
    canvasW: 0,
    h: 0,
    colW: 0,
    halfW: 0,
  };

  function isIntraday5m() {
    return (
      viewMode === "intraday" &&
      fullPayload &&
      fullPayload.intraday_5m &&
      fullPayload.intraday_5m.length > 0
    );
  }

  function dayColumnLabel(day) {
    if (day.label) return day.label;
    if (day.date && day.date.length > 5) return day.date.slice(5);
    return day.date || "";
  }

  function applyViewMode() {
    if (!fullPayload) return;
    if (isIntraday5m()) {
      const bars = fullPayload.intraday_5m;
      DATA = Object.assign({}, fullPayload, { days: bars });
      const n = bars.length;
      view.startPct = Math.max(
        0,
        100 - Math.min(100, Math.round((48 / Math.max(n, 1)) * 100))
      );
      view.endPct = 100;
    } else if (viewMode === "intraday" && fullPayload.days.length) {
      const last = fullPayload.days[fullPayload.days.length - 1];
      DATA = Object.assign({}, fullPayload, { days: [last] });
      view.startPct = 0;
      view.endPct = 100;
    } else {
      DATA = fullPayload;
      const n = DATA.days.length;
      view.startPct = Math.max(
        0,
        100 - Math.min(100, Math.round(1000 / Math.max(n, 1)))
      );
      view.endPct = 100;
    }
    const bounds = getDataPriceBounds(DATA.days);
    view.priceMin = bounds.min;
    view.priceMax = bounds.max;
    view.priceAutoFit = true;
  }

  /** 数据整体价位边界（日线用全局 min/max；5 分钟用真实成交价范围） */
  function getDataPriceBounds(days) {
    if (isIntraday5m()) {
      const src =
        days && days.length
          ? days
          : fullPayload.intraday_5m || (DATA && DATA.days) || [];
      return calcRawPriceRange(src);
    }
    return {
      min: DATA ? DATA.price_min : 0,
      max: DATA ? DATA.price_max : 1,
    };
  }

  function mapVal(v, inMin, inMax, outMin, outMax) {
    if (inMax === inMin) return (outMin + outMax) / 2;
    return outMin + ((outMax - outMin) * (v - inMin)) / (inMax - inMin);
  }

  /** 金额（元）：Delta / CVD */
  function fmtMoney(v) {
    if (v == null || isNaN(v)) return "-";
    const n = Number(v);
    const abs = Math.abs(n);
    const sign = n < 0 ? "-" : "";
    if (abs >= 100000000) return sign + (abs / 100000000).toFixed(2) + "亿";
    if (abs >= 10000) return sign + (abs / 10000).toFixed(2) + "万";
    return sign + String(Math.round(abs));
  }

  function fmtVol(v) {
    if (v >= 100000000) return (v / 100000000).toFixed(1) + "亿";
    if (v >= 10000) return (v / 10000).toFixed(1) + "万";
    if (v >= 1000) return (v / 1000).toFixed(1) + "k";
    return String(v);
  }

  function barColors() {
    return {
      sellBar: C.barSell,
      buyBar: C.barBuy,
      sellText: "#fff",
      buyText: "#fff",
    };
  }

  function yToPrice(y) {
    return mapVal(y, drawState.bottom, drawState.top, view.priceMin, view.priceMax);
  }

  function getMousePos(e) {
    const rect = chartArea.getBoundingClientRect();
    return {
      x: e.clientX - rect.left + chartArea.scrollLeft,
      y: e.clientY - rect.top,
    };
  }

  function findBarHit(mx, my) {
    for (let i = drawState.hitBars.length - 1; i >= 0; i--) {
      const hit = drawState.hitBars[i];
      if (mx >= hit.x1 && mx <= hit.x2 && my >= hit.y1 && my <= hit.y2) return hit;
    }
    return null;
  }

  function hideCrosshair() {
    crosshairLine.style.display = "none";
    crosshairPrice.style.display = "none";
  }

  function showCrosshair(y, price) {
    const yClamped = Math.max(drawState.top, Math.min(drawState.bottom, y));
    crosshairLine.style.display = "block";
    crosshairLine.style.left = LABEL_W + "px";
    crosshairLine.style.width = Math.max(0, drawState.right - LABEL_W) + "px";
    crosshairLine.style.top = yClamped + "px";
    crosshairPrice.style.display = "block";
    crosshairPrice.style.left = drawState.right + 4 + "px";
    crosshairPrice.style.top = yClamped - 8 + "px";
    crosshairPrice.textContent = price.toFixed(2);
  }

  function hideBarTooltip() {
    barTooltip.style.display = "none";
  }

  function showBarTooltip(hit, e) {
    const b = hit.bucket;
    const vol = b.volume != null ? b.volume : b.buy + b.sell;
    const avg = b.avg_price != null ? b.avg_price : b.price;
    barTooltip.innerHTML =
      '<div class="tt-date">' +
      hit.day.date +
      "</div>" +
      "<div>价位: <b>" +
      b.price.toFixed(2) +
      "</b></div>" +
      "<div>成交量: <b>" +
      fmtVol(vol) +
      "</b> (" +
      vol +
      ")</div>" +
      '<div class="tt-buy">主买(Ask): <b>' +
      fmtVol(b.buy) +
      "</b> (" +
      b.buy +
      "手)</div>" +
      '<div class="tt-sell">主卖(Bid): <b>' +
      fmtVol(b.sell) +
      "</b> (" +
      b.sell +
      "手)</div>" +
      (b.delta != null
        ? "<div>Delta: <b>" + b.delta + "</b> 手</div>"
        : "") +
      (b.net_flow != null
        ? "<div>净流入: <b>" + fmtMoney(b.net_flow) + "</b></div>"
        : "") +
      "<div>均价(VWAP): <b>" +
      avg.toFixed(2) +
      "</b></div>";
    barTooltip.style.display = "block";
    const pad = 14;
    let left = e.clientX + pad;
    let top = e.clientY + pad;
    barTooltip.style.left = left + "px";
    barTooltip.style.top = top + "px";
    const tr = barTooltip.getBoundingClientRect();
    if (tr.right > window.innerWidth - 8) left = e.clientX - tr.width - pad;
    if (tr.bottom > window.innerHeight - 8) top = e.clientY - tr.height - pad;
    barTooltip.style.left = Math.max(8, left) + "px";
    barTooltip.style.top = Math.max(8, top) + "px";
  }

  function updateInteraction(e) {
    if (!e || drawState.bottom <= drawState.top) {
      hideCrosshair();
      hideBarTooltip();
      canvas.style.cursor = "default";
      return;
    }
    const { x: mx, y: my } = getMousePos(e);
    const inPlot =
      mx >= LABEL_W &&
      mx <= drawState.right &&
      my >= drawState.top &&
      my <= drawState.bottom;
    if (!inPlot) {
      hideCrosshair();
      hideBarTooltip();
      canvas.style.cursor = "default";
      return;
    }
    const hit = findBarHit(mx, my);
    if (hit) {
      hideCrosshair();
      showBarTooltip(hit, e);
      canvas.style.cursor = "pointer";
    } else {
      hideBarTooltip();
      showCrosshair(my, yToPrice(my));
      canvas.style.cursor = "crosshair";
    }
  }

  function onChartMouseMove(e) {
    lastMouseEvent = e;
    updateInteraction(e);
  }

  function onChartMouseLeave() {
    lastMouseEvent = null;
    hideCrosshair();
    hideBarTooltip();
    canvas.style.cursor = "default";
  }

  function drawVolLabel(text, cx, y, side, barLen, color, fontSize, barH) {
    if (!text || text === "0") return;
    const fs = Math.max(6, Math.min(fontSize, barH + 3));
    ctx.font = fs + "px monospace";
    ctx.fillStyle = color;
    const tw = ctx.measureText(text).width;
    const ty = y + Math.max(2, Math.min(4, barH * 0.45 + 1));
    if (side === "sell") {
      if (barLen > tw + 4) {
        ctx.textAlign = "right";
        ctx.fillText(text, cx - 2, ty);
      } else {
        ctx.textAlign = "right";
        ctx.fillText(text, cx - barLen - 2, ty);
      }
    } else if (barLen > tw + 4) {
      ctx.textAlign = "left";
      ctx.fillText(text, cx + 2, ty);
    } else {
      ctx.textAlign = "left";
      ctx.fillText(text, cx + barLen + 2, ty);
    }
  }

  /** 5 分钟：取可见数据真实高低价，不按步长扩缩 */
  function calcRawPriceRange(days) {
    if (!days.length) {
      return { min: 0, max: 1 };
    }
    let pMin = Infinity;
    let pMax = -Infinity;
    days.forEach(function (d) {
      (d.buckets || []).forEach(function (b) {
        if (b.price < pMin) pMin = b.price;
        if (b.price > pMax) pMax = b.price;
      });
      if (d.low != null && isFinite(d.low)) pMin = Math.min(pMin, d.low);
      if (d.high != null && isFinite(d.high)) pMax = Math.max(pMax, d.high);
    });
    if (!isFinite(pMin) || !isFinite(pMax)) {
      return getDataPriceBounds(days);
    }
    if (pMax <= pMin) pMax = pMin + 0.01;
    return { min: pMin, max: pMax };
  }

  function calcDaysPriceRange(days) {
    if (isIntraday5m()) return calcRawPriceRange(days);
    if (!days.length) return { min: DATA.price_min, max: DATA.price_max };
    let pMin = Infinity;
    let pMax = -Infinity;
    days.forEach(function (d) {
      (d.buckets || []).forEach(function (b) {
        if (b.price < pMin) pMin = b.price;
        if (b.price > pMax) pMax = b.price;
      });
      if (d.low != null && isFinite(d.low)) pMin = Math.min(pMin, d.low);
      if (d.high != null && isFinite(d.high)) pMax = Math.max(pMax, d.high);
    });
    if (!isFinite(pMin) || !isFinite(pMax)) {
      return { min: DATA.price_min, max: DATA.price_max };
    }
    const step = DATA.price_step;
    pMin = Math.floor(pMin / step) * step - step * 0.5;
    pMax = Math.ceil(pMax / step) * step + step * 0.5;
    pMin = Math.max(DATA.price_min, pMin);
    pMax = Math.min(DATA.price_max, pMax);
    if (pMax - pMin < step) pMax = Math.min(DATA.price_max, pMin + step);
    return { min: pMin, max: pMax };
  }

  function collectAxisPrices(days, pMin, pMax) {
    const set = new Set();
    days.forEach(function (d) {
      (d.buckets || []).forEach(function (b) {
        set.add(b.price);
      });
      if (d.low != null && isFinite(d.low)) set.add(d.low);
      if (d.high != null && isFinite(d.high)) set.add(d.high);
    });
    const arr = Array.from(set).filter(function (p) {
      return p >= pMin - 0.0001 && p <= pMax + 0.0001;
    });
    arr.sort(function (a, b) {
      return a - b;
    });
    return arr;
  }

  function fitPriceToVisibleDays() {
    if (!view.priceAutoFit) return;
    const range = calcDaysPriceRange(visibleRange().days);
    view.priceMin = range.min;
    view.priceMax = range.max;
  }

  function visibleRange() {
    const n = DATA.days.length;
    if (!n) return { startIdx: 0, endIdx: -1, days: [], count: 0 };
    let startIdx = Math.floor((view.startPct / 100) * n);
    let endIdx = Math.ceil((view.endPct / 100) * n) - 1;
    startIdx = Math.max(0, Math.min(n - 1, startIdx));
    endIdx = Math.max(startIdx, Math.min(n - 1, endIdx));
    return {
      startIdx: startIdx,
      endIdx: endIdx,
      days: DATA.days.slice(startIdx, endIdx + 1),
      count: endIdx - startIdx + 1,
    };
  }

  function calcColW(visibleCount, vpW) {
    if (visibleCount <= 0) return MIN_COL_W;
    if (visibleCount === 1) return Math.min(MAX_COL_W, vpW);
    return Math.min(MAX_COL_W, Math.max(MIN_COL_W, vpW / visibleCount));
  }

  function getLayout() {
    const range = visibleRange();
    const vpW = Math.max(120, chartArea.clientWidth - PRICE_AXIS_W - LABEL_W);
    const colW = calcColW(range.count, vpW);
    const contentW = range.count * colW;
    return Object.assign({}, range, {
      colW: colW,
      vpW: vpW,
      contentW: contentW,
      padLeft: LABEL_W,
      canvasW: Math.max(
        chartArea.clientWidth,
        contentW + LABEL_W + PRICE_AXIS_W
      ),
    });
  }

  function zoomPrice(factor) {
    view.priceAutoFit = false;
    const bounds = getDataPriceBounds(DATA.days);
    const mid = (view.priceMin + view.priceMax) / 2;
    const half = ((view.priceMax - view.priceMin) / 2) * factor;
    view.priceMin = Math.max(bounds.min, mid - half);
    view.priceMax = Math.min(bounds.max, mid + half);
    if (view.priceMax - view.priceMin < 0.02) {
      view.priceMin = bounds.min;
      view.priceMax = bounds.max;
    }
    draw();
  }

  function setDataZoom(start, end, syncChart) {
    view.startPct = Math.max(0, Math.min(100, start));
    view.endPct = Math.max(view.startPct + 1, Math.min(100, end));
    if (syncChart && dzChart) {
      dzChart.dispatchAction({
        type: "dataZoom",
        dataZoomIndex: [0, 1],
        start: view.startPct,
        end: view.endPct,
      });
    }
    fitPriceToVisibleDays();
    draw();
    renderStats();
  }

  function draw() {
    if (!DATA || !DATA.days) return;
    const layout = getLayout();
    const days = layout.days;
    const colW = layout.colW;
    const padLeft = layout.padLeft;
    const canvasW = layout.canvasW;
    const startIdx = layout.startIdx;
    const endIdx = layout.endIdx;
    const dpr = window.devicePixelRatio || 1;
    const h = chartArea.clientHeight;
    canvas.width = canvasW * dpr;
    canvas.height = h * dpr;
    canvas.style.width = canvasW + "px";
    canvas.style.height = h + "px";
    chartOverlay.style.width = canvasW + "px";
    chartOverlay.style.height = h + "px";
    drawState.hitBars = [];
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.fillStyle = C.bg;
    ctx.fillRect(0, 0, canvasW, h);
    if (!days.length) {
      hideCrosshair();
      hideBarTooltip();
      return;
    }

    fitPriceToVisibleDays();

    const top = 16;
    const bottom = h - 24;
    const pMin = view.priceMin;
    const pMax = view.priceMax;
    const right = canvasW - PRICE_AXIS_W;
    const halfW = colW * 0.46;
    const intraday5m = isIntraday5m();
    let barH;
    if (intraday5m) {
      barH = Math.max(2, Math.min(6, Math.round((bottom - top) / 120)));
    } else {
      const priceSpan = Math.max(pMax - pMin, DATA.price_step);
      const totalPriceLevels = Math.max(1, Math.round(priceSpan / DATA.price_step));
      barH = (bottom - top) / totalPriceLevels * 0.92;
      barH = Math.max(2, barH);
    }
    const fontPx = Math.max(
      6,
      Math.min(11, Math.round(Math.min(colW / 12, barH + 3)))
    );
    drawState.top = top;
    drawState.bottom = bottom;
    drawState.right = right;
    drawState.canvasW = canvasW;
    drawState.h = h;
    drawState.colW = colW;
    drawState.halfW = halfW;

    if (intraday5m) {
      const axisPrices = collectAxisPrices(days, pMin, pMax);
      const labelEvery = Math.max(1, Math.ceil(axisPrices.length / 20));
      axisPrices.forEach(function (p, idx) {
        const y = mapVal(p, pMin, pMax, bottom, top);
        if (y < top - 1 || y > bottom + 1) return;
        ctx.strokeStyle = idx % labelEvery === 0 ? C.grid : "#181c24";
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(LABEL_W, y);
        ctx.lineTo(right, y);
        ctx.stroke();
        if (idx % labelEvery === 0) {
          ctx.fillStyle = C.text;
          ctx.font = "10px monospace";
          ctx.textAlign = "left";
          ctx.fillText(p.toFixed(2), right + 6, y + 3);
        }
      });
    } else {
      const gridStep = DATA.price_step;
      const priceSpan = Math.max(pMax - pMin, gridStep);
      const gridStart = Math.floor(pMin / gridStep) * gridStep;
      const gridCount = Math.max(1, Math.round(priceSpan / gridStep));
      const labelEvery = Math.max(1, Math.ceil(gridCount / 24));
      let gridIdx = 0;
      for (
        let p = gridStart;
        p <= pMax + gridStep * 0.001;
        p = Math.round((p + gridStep) * 10000) / 10000
      ) {
        const y = mapVal(p, pMin, pMax, bottom, top);
        if (y >= top - 1 && y <= bottom + 1) {
          ctx.strokeStyle = gridIdx % labelEvery === 0 ? C.grid : "#181c24";
          ctx.lineWidth = 1;
          ctx.beginPath();
          ctx.moveTo(LABEL_W, y);
          ctx.lineTo(right, y);
          ctx.stroke();
          if (gridIdx % labelEvery === 0) {
            ctx.fillStyle = C.text;
            ctx.font = "10px monospace";
            ctx.textAlign = "left";
            ctx.fillText(p.toFixed(2), right + 6, y + 3);
          }
        }
        gridIdx++;
      }
    }

    days.forEach(function (day, vi) {
      const cx = padLeft + vi * colW + colW / 2;
      ctx.strokeStyle = C.axis;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(cx, top);
      ctx.lineTo(cx, bottom);
      ctx.stroke();

      ctx.fillStyle = day.close >= day.open ? C.buyStrong : C.sellStrong;
      ctx.font = Math.max(9, fontPx - 1) + "px monospace";
      ctx.textAlign = "center";
      ctx.fillText(dayColumnLabel(day), cx, bottom + 12);
      ctx.fillStyle = C.text;
      ctx.font = Math.max(8, fontPx - 2) + "px monospace";
      ctx.fillText(fmtVol(day.volume), cx, bottom + 24);

      if (!day.buckets.length) return;
      const maxVol = Math.max(
        ...day.buckets.flatMap(function (b) {
          return [b.sell, b.buy];
        }),
        1
      );

      day.buckets.forEach(function (b) {
        const y = mapVal(b.price, pMin, pMax, bottom, top);
        if (y < top - barH || y > bottom + barH) return;
        const sty = barColors();
        const sellLen = (b.sell / maxVol) * halfW;
        const buyLen = (b.buy / maxVol) * halfW;
        if (sellLen > 0) {
          ctx.fillStyle = sty.sellBar;
          ctx.fillRect(cx - sellLen, y - barH / 2, sellLen, barH);
        }
        if (buyLen > 0) {
          ctx.fillStyle = sty.buyBar;
          ctx.fillRect(cx, y - barH / 2, buyLen, barH);
        }
        drawState.hitBars.push({
          x1: cx - halfW,
          x2: cx + halfW,
          y1: y - barH / 2,
          y2: y + barH / 2,
          day: day,
          bucket: b,
        });
        if (b.sell > 0)
          drawVolLabel(
            fmtVol(b.sell),
            cx,
            y,
            "sell",
            sellLen,
            sty.sellText,
            fontPx,
            barH
          );
        if (b.buy > 0)
          drawVolLabel(
            fmtVol(b.buy),
            cx,
            y,
            "buy",
            buyLen,
            sty.buyText,
            fontPx,
            barH
          );
      });
    });

    ctx.fillStyle = C.textBright;
    ctx.font = "12px sans-serif";
    ctx.textAlign = "left";
    ctx.fillText(
      DATA.stock +
        "  Footprint  " +
        (startIdx + 1) +
        "-" +
        (endIdx + 1) +
        "/" +
        DATA.days.length +
        "  列宽" +
        Math.round(colW) +
        "px",
      LABEL_W,
      16
    );
    if (lastMouseEvent) updateInteraction(lastMouseEvent);
  }

  function renderStats() {
    if (!DATA) return;
    const layout = getLayout();
    const days = layout.days;
    const colW = layout.colW;
    const canvasW = layout.canvasW;
    const inner = document.getElementById("stats-inner");
    inner.style.width = canvasW + "px";

    const rows = [
      ["指标", ...days.map(dayColumnLabel)],
      ["Volume", ...days.map(function (d) {
        return d.volume;
      })],
      ["Delta", ...days.map(function (d) {
        return d.delta;
      })],
      ["CVD", ...days.map(function (d) {
        return d.cvd;
      })],
      ["净流入", ...days.map(function (d) {
        return d.net_flow;
      })],
      ["累计净流入", ...days.map(function (d) {
        return d.net_cvd;
      })],
    ];

    statsTable.innerHTML = rows
      .map(function (row, ri) {
        return (
          "<tr>" +
          row
            .map(function (cell, ci) {
              const w = ci === 0 ? LABEL_W : colW;
              const style =
                "width:" + w + "px;min-width:" + w + "px;max-width:" + w + "px";
              if (ci === 0) return '<th class="label">' + cell + "</th>";
              if (ri === 0) return '<th style="' + style + '">' + cell + "</th>";
              if (
                (ri === 2 || ri === 3) &&
                typeof cell === "number"
              ) {
                const cls = cell >= 0 ? "pos" : "neg";
                return (
                  '<td style="' + style + '" class="' + cls + '">' + cell + "</td>"
                );
              }
              if (
                (ri === 4 || ri === 5) &&
                typeof cell === "number"
              ) {
                const cls = cell >= 0 ? "pos" : "neg";
                return (
                  '<td style="' + style + '" class="' + cls + '">' +
                  fmtMoney(cell) +
                  "</td>"
                );
              }
              return '<td style="' + style + '">' + cell + "</td>";
            })
            .join("") +
          "</tr>"
        );
      })
      .join("");

    statsWrap.scrollLeft = chartArea.scrollLeft;
  }

  function syncChartScroll(fromStats) {
    if (syncScroll) return;
    syncScroll = true;
    if (fromStats) chartArea.scrollLeft = statsWrap.scrollLeft;
    else statsWrap.scrollLeft = chartArea.scrollLeft;
    syncScroll = false;
  }

  function applyDataZoomFromEvent(ev) {
    if (!ev) return;
    if (ev.batch && ev.batch.length) {
      ev.batch.forEach(function (item) {
        if (item.start != null) view.startPct = item.start;
        if (item.end != null) view.endPct = item.end;
      });
    } else {
      if (ev.start != null) view.startPct = ev.start;
      if (ev.end != null) view.endPct = ev.end;
    }
    if (dzChart) {
      const opt = dzChart.getOption();
      const dzList = opt.dataZoom || [];
      dzList.forEach(function (dz) {
        if (dz && dz.start != null) view.startPct = dz.start;
        if (dz && dz.end != null) view.endPct = dz.end;
      });
    }
    fitPriceToVisibleDays();
    draw();
    renderStats();
    chartArea.scrollLeft = 0;
    statsWrap.scrollLeft = 0;
  }

  function initDataZoom() {
    if (!DATA) return;
    const el = document.getElementById("datazoom-chart");
    if (!el) return;
    const dates = DATA.days.map(dayColumnLabel);
    const vols = DATA.days.map(function (d) {
      return d.volume;
    });
    if (dzChart) {
      dzChart.dispose();
      dzChart = null;
    }
    dzChart = echarts.init(el);
    dzChart.setOption({
      backgroundColor: "#131722",
      animation: false,
      grid: {
        left: LABEL_W,
        right: PRICE_AXIS_W,
        top: 4,
        bottom: 22,
      },
      xAxis: {
        type: "category",
        data: dates,
        boundaryGap: true,
        axisLine: { lineStyle: { color: "#2a2e39" } },
        axisLabel: { color: "#787b86", fontSize: 10 },
        axisTick: { show: false },
      },
      yAxis: { show: false },
      series: [
        {
          type: "bar",
          data: vols,
          barMaxWidth: 8,
          itemStyle: { color: "rgba(120,123,134,0.35)" },
        },
      ],
      dataZoom: [
        {
          id: "dzInside",
          type: "inside",
          xAxisIndex: 0,
          start: view.startPct,
          end: view.endPct,
          zoomOnMouseWheel: true,
          moveOnMouseMove: false,
          moveOnMouseWheel: false,
        },
        {
          id: "dzSlider",
          type: "slider",
          xAxisIndex: 0,
          start: view.startPct,
          end: view.endPct,
          bottom: 4,
          height: 20,
          showDetail: false,
          brushSelect: false,
          moveHandleSize: 8,
          textStyle: { color: "#8b949e" },
          borderColor: "#30363d",
          fillerColor: "rgba(239,35,42,0.12)",
          handleStyle: { color: "#ef232a" },
          dataBackground: {
            lineStyle: { color: "#444" },
            areaStyle: { color: "rgba(120,123,134,0.15)" },
          },
        },
      ],
    });
    dzChart.on("datazoom", applyDataZoomFromEvent);
  }

  function resizeDataZoom() {
    if (dzChart) dzChart.resize();
  }

  function bindDomOnce() {
    if (initialized) return;
    canvas = document.getElementById("canvas");
    ctx = canvas.getContext("2d");
    statsTable = document.getElementById("statsTable");
    chartArea = document.getElementById("chart-area");
    statsWrap = document.getElementById("stats");
    chartOverlay = document.getElementById("chart-overlay");
    crosshairLine = document.getElementById("crosshair-line");
    crosshairPrice = document.getElementById("crosshair-price");
    barTooltip = document.getElementById("bar-tooltip");

    chartArea.addEventListener("scroll", function () {
      syncChartScroll(false);
      if (lastMouseEvent) updateInteraction(lastMouseEvent);
    });
    statsWrap.addEventListener("scroll", function () {
      syncChartScroll(true);
    });
    chartArea.addEventListener("mousemove", onChartMouseMove);
    chartArea.addEventListener("mouseleave", onChartMouseLeave);
    chartArea.addEventListener(
      "wheel",
      function (e) {
        if (e.shiftKey) {
          e.preventDefault();
          zoomPrice(e.deltaY > 0 ? 1.12 : 0.88);
        }
      },
      { passive: false }
    );

    document.getElementById("btnLatest").onclick = function () {
      const span = Math.max(
        5,
        Math.min(30, Math.round(DATA.days.length * 0.35))
      );
      const start = Math.max(0, 100 - (span / DATA.days.length) * 100);
      setDataZoom(start, 100, true);
    };
    document.getElementById("btnReset").onclick = function () {
      view.priceAutoFit = true;
      setDataZoom(0, 100, true);
    };

    window.addEventListener("resize", function () {
      resizeDataZoom();
      draw();
      renderStats();
    });

    initialized = true;
  }

  function refresh() {
    if (!DATA) return;
    bindDomOnce();
    initDataZoom();
    renderStats();
    draw();
    requestAnimationFrame(function () {
      resizeDataZoom();
      draw();
      renderStats();
    });
  }

  global.FootprintChart = {
    setData: function (payload) {
      fullPayload = payload;
      applyViewMode();
      refresh();
    },
    setViewMode: function (mode) {
      viewMode = mode === "intraday" ? "intraday" : "daily";
      applyViewMode();
      refresh();
    },
    destroy: function () {
      if (dzChart) {
        dzChart.dispose();
        dzChart = null;
      }
      fullPayload = null;
      DATA = null;
    },
  };
})(window);
