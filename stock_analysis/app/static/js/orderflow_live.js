/**
 * 实时订单流：WebSocket + 1分钟 Footprint Canvas + ECharts(K线/Delta/CumDelta)
 */
(function () {
  const inputCode = document.getElementById("input-code");
  const inputThreshold = document.getElementById("input-threshold");
  const btnStart = document.getElementById("btn-start");
  const btnStop = document.getElementById("btn-stop");
  const connStatus = document.getElementById("conn-status");
  const ofMeta = document.getElementById("of-meta");
  const fpTitle = document.getElementById("fp-title");
  const footprintArea = document.getElementById("of-footprint-area");
  const canvas = document.getElementById("of-canvas");
  const ctx = canvas.getContext("2d");
  const barTooltip = document.getElementById("of-bar-tooltip");
  const chartEl = document.getElementById("of-chart-echarts");

  let socket = null;
  let chart = null;
  let payload = null;
  let subscribed = false;

  const C = {
    bg: "#0d0d0d",
    grid: "#1e222d",
    axis: "#444",
    text: "#787b86",
    textBright: "#d1d4dc",
    buy: "#ef232a",
    sell: "#14b143",
    barBuy: "#ef232a",
    barSell: "#14b143",
  };

  const PRICE_AXIS_W = 58;
  const LABEL_W = 52;
  const MIN_COL_W = 48;
  const MAX_COL_W = 140;

  const fpView = { startPct: 60, endPct: 100 };
  const drawState = { hitBars: [], top: 0, bottom: 0, right: 0 };

  function setStatus(text, cls) {
    connStatus.textContent = text;
    connStatus.className = "of-status" + (cls ? " " + cls : "");
  }

  function fmtVol(v) {
    if (v >= 10000) return (v / 10000).toFixed(1) + "万";
    if (v >= 1000) return (v / 1000).toFixed(1) + "k";
    return String(v);
  }

  function mapVal(v, inMin, inMax, outMin, outMax) {
    if (inMax === inMin) return (outMin + outMax) / 2;
    return outMin + ((outMax - outMin) * (v - inMin)) / (inMax - inMin);
  }

  function visibleBars(bars) {
    const n = bars.length;
    if (!n) return [];
    let s = Math.floor((fpView.startPct / 100) * n);
    let e = Math.ceil((fpView.endPct / 100) * n) - 1;
    s = Math.max(0, Math.min(n - 1, s));
    e = Math.max(s, Math.min(n - 1, e));
    return bars.slice(s, e + 1);
  }

  function priceRange(days) {
    let pMin = Infinity;
    let pMax = -Infinity;
    days.forEach(function (d) {
      (d.buckets || []).forEach(function (b) {
        if (b.price < pMin) pMin = b.price;
        if (b.price > pMax) pMax = b.price;
      });
      if (d.low != null) pMin = Math.min(pMin, d.low);
      if (d.high != null) pMax = Math.max(pMax, d.high);
    });
    if (!isFinite(pMin)) pMin = 0;
    if (!isFinite(pMax)) pMax = 1;
    if (pMax <= pMin) pMax = pMin + 0.01;
    return { min: pMin, max: pMax };
  }

  function drawFootprint() {
    if (!payload || !payload.bars || !payload.bars.length) return;
    const days = visibleBars(payload.bars);
    const range = priceRange(days);
    const pMin = range.min;
    const pMax = range.max;

    const vpW = Math.max(120, footprintArea.clientWidth - PRICE_AXIS_W - LABEL_W);
    const colW = Math.min(
      MAX_COL_W,
      Math.max(MIN_COL_W, vpW / Math.max(days.length, 1))
    );
    const canvasW = Math.max(
      footprintArea.clientWidth,
      days.length * colW + LABEL_W + PRICE_AXIS_W
    );
    const h = footprintArea.clientHeight;
    const dpr = window.devicePixelRatio || 1;

    canvas.width = canvasW * dpr;
    canvas.height = h * dpr;
    canvas.style.width = canvasW + "px";
    canvas.style.height = h + "px";
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.fillStyle = C.bg;
    ctx.fillRect(0, 0, canvasW, h);

    const top = 16;
    const bottom = h - 28;
    const right = canvasW - PRICE_AXIS_W;
    const halfW = colW * 0.46;
    const barH = Math.max(2, Math.min(6, Math.round((bottom - top) / 100)));
    drawState.hitBars = [];
    drawState.top = top;
    drawState.bottom = bottom;
    drawState.right = right;

    days.forEach(function (day, vi) {
      const cx = LABEL_W + vi * colW + colW / 2;
      ctx.strokeStyle = C.axis;
      ctx.beginPath();
      ctx.moveTo(cx, top);
      ctx.lineTo(cx, bottom);
      ctx.stroke();

      ctx.fillStyle = day.close >= day.open ? C.buy : C.sell;
      ctx.font = "10px monospace";
      ctx.textAlign = "center";
      ctx.fillText(day.time || "", cx, bottom + 12);

      if (!day.buckets || !day.buckets.length) return;
      const maxVol = Math.max(
        ...day.buckets.flatMap(function (b) {
          return [b.sell, b.buy];
        }),
        1
      );

      day.buckets.forEach(function (b) {
        const y = mapVal(b.price, pMin, pMax, bottom, top);
        const sellLen = (b.sell / maxVol) * halfW;
        const buyLen = (b.buy / maxVol) * halfW;
        if (sellLen > 0) {
          ctx.fillStyle = C.barSell;
          ctx.fillRect(cx - sellLen, y - barH / 2, sellLen, barH);
        }
        if (buyLen > 0) {
          ctx.fillStyle = C.barBuy;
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
      });
    });

    ctx.fillStyle = C.textBright;
    ctx.font = "11px sans-serif";
    ctx.textAlign = "left";
    ctx.fillText(
      (payload.stock || "") +
        "  Footprint 1m  大单≥" +
        (payload.big_threshold || "-"),
      LABEL_W,
      14
    );
  }

  function hideTooltip() {
    barTooltip.style.display = "none";
  }

  footprintArea.addEventListener("mousemove", function (e) {
    const rect = footprintArea.getBoundingClientRect();
    const mx = e.clientX - rect.left + footprintArea.scrollLeft;
    const my = e.clientY - rect.top;
    let hit = null;
    for (let i = drawState.hitBars.length - 1; i >= 0; i--) {
      const h = drawState.hitBars[i];
      if (mx >= h.x1 && mx <= h.x2 && my >= h.y1 && my <= h.y2) {
        hit = h;
        break;
      }
    }
    if (!hit) {
      hideTooltip();
      return;
    }
    const b = hit.bucket;
    const d = hit.day;
    barTooltip.innerHTML =
      "<div>" +
      d.time +
      " · 价位 <b>" +
      b.price.toFixed(2) +
      "</b></div>" +
      '<div class="tt-buy">主买: <b>' +
      b.buy +
      "</b></div>" +
      '<div class="tt-sell">主卖: <b>' +
      b.sell +
      "</b></div>" +
      "<div>Delta: <b>" +
      b.delta +
      "</b></div>" +
      (b.big_buy || b.big_sell
        ? "<div>大单 买" + b.big_buy + " / 卖" + b.big_sell + "</div>"
        : "");
    barTooltip.style.display = "block";
    barTooltip.style.left = e.clientX + 12 + "px";
    barTooltip.style.top = e.clientY + 12 + "px";
  });
  footprintArea.addEventListener("mouseleave", hideTooltip);

  function ensureChart() {
    if (chart) return;
    chart = echarts.init(chartEl, null, { renderer: "canvas" });
    window.addEventListener("resize", function () {
      chart.resize();
      drawFootprint();
    });
  }

  function updateEcharts() {
    if (!payload || !payload.bars) return;
    ensureChart();
    const bars = payload.bars;
    const times = bars.map(function (b) {
      return b.time;
    });
    const ohlc = bars.map(function (b) {
      return [b.open, b.close, b.low, b.high];
    });
    const deltas = bars.map(function (b) {
      return b.delta;
    });
    const cumDeltas = bars.map(function (b) {
      return b.cum_delta;
    });
    const vols = bars.map(function (b) {
      return b.volume;
    });

    chart.setOption(
      {
        backgroundColor: "#131722",
        animation: false,
        tooltip: {
          trigger: "axis",
          axisPointer: { type: "cross", link: [{ xAxisIndex: "all" }] },
          backgroundColor: "rgba(30,34,45,0.95)",
          borderColor: "#2a2e39",
          textStyle: { color: "#d1d4dc", fontSize: 11 },
        },
        axisPointer: { link: [{ xAxisIndex: [0, 1, 2] }] },
        grid: [
          { left: 56, right: 24, top: 28, height: "38%" },
          { left: 56, right: 24, top: "48%", height: "18%" },
          { left: 56, right: 24, top: "70%", height: "22%" },
        ],
        xAxis: [
          {
            type: "category",
            data: times,
            gridIndex: 0,
            axisLine: { lineStyle: { color: "#2a2e39" } },
            axisLabel: { show: false },
          },
          {
            type: "category",
            data: times,
            gridIndex: 1,
            axisLine: { lineStyle: { color: "#2a2e39" } },
            axisLabel: { show: false },
          },
          {
            type: "category",
            data: times,
            gridIndex: 2,
            axisLine: { lineStyle: { color: "#2a2e39" } },
            axisLabel: { color: "#787b86", fontSize: 10 },
          },
        ],
        yAxis: [
          {
            scale: true,
            gridIndex: 0,
            splitLine: { lineStyle: { color: "#1e222d" } },
            axisLabel: { color: "#787b86", fontSize: 10 },
          },
          {
            gridIndex: 1,
            splitLine: { lineStyle: { color: "#1e222d" } },
            axisLabel: { color: "#787b86", fontSize: 10 },
          },
          {
            gridIndex: 2,
            splitLine: { lineStyle: { color: "#1e222d" } },
            axisLabel: { color: "#787b86", fontSize: 10 },
          },
        ],
        dataZoom: [
          {
            type: "inside",
            xAxisIndex: [0, 1, 2],
            start: fpView.startPct,
            end: fpView.endPct,
          },
          {
            type: "slider",
            xAxisIndex: [0, 1, 2],
            bottom: 4,
            height: 18,
            start: fpView.startPct,
            end: fpView.endPct,
            borderColor: "#30363d",
            fillerColor: "rgba(41,98,255,0.15)",
            handleStyle: { color: "#2962ff" },
            textStyle: { color: "#787b86" },
          },
        ],
        series: [
          {
            name: "K线",
            type: "candlestick",
            xAxisIndex: 0,
            yAxisIndex: 0,
            data: ohlc,
            itemStyle: {
              color: C.buy,
              color0: C.sell,
              borderColor: C.buy,
              borderColor0: C.sell,
            },
          },
          {
            name: "成交量",
            type: "bar",
            xAxisIndex: 0,
            yAxisIndex: 0,
            data: vols,
            barMaxWidth: 6,
            itemStyle: { color: "rgba(120,123,134,0.25)" },
            z: -1,
          },
          {
            name: "Delta",
            type: "bar",
            xAxisIndex: 1,
            yAxisIndex: 1,
            data: deltas.map(function (v) {
              return {
                value: v,
                itemStyle: { color: v >= 0 ? C.buy : C.sell },
              };
            }),
          },
          {
            name: "累计Delta",
            type: "line",
            xAxisIndex: 2,
            yAxisIndex: 2,
            data: cumDeltas,
            showSymbol: false,
            lineStyle: { width: 1.5, color: "#f0b90b" },
            areaStyle: {
              color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
                { offset: 0, color: "rgba(240,185,11,0.25)" },
                { offset: 1, color: "rgba(240,185,11,0.02)" },
              ]),
            },
          },
        ],
      },
      true
    );

    chart.off("datazoom");
    chart.on("datazoom", function () {
      const opt = chart.getOption();
      const dz = (opt.dataZoom || [])[0];
      if (dz) {
        fpView.startPct = dz.start;
        fpView.endPct = dz.end;
        drawFootprint();
      }
    });
  }

  function applyPayload(data) {
    payload = data;
    const n = (data.bars || []).length;
    if (n > 48) {
      fpView.startPct = Math.max(0, 100 - Math.round((48 / n) * 100));
      fpView.endPct = 100;
    }
    fpTitle.textContent =
      (data.stock || "") +
      " · 最新 " +
      (data.latest_price != null ? data.latest_price : "-") +
      " · 累计Δ " +
      (data.total_delta != null ? data.total_delta : "-") +
      " · " +
      n +
      " 根1分钟K";
    ofMeta.textContent =
      "逐笔 " +
      (data.tick_count || 0) +
      " 笔 · 大单阈值 " +
      (data.big_threshold || "-") +
      " 手 · 更新 " +
      (data.updated_at || "-");
    drawFootprint();
    updateEcharts();
  }

  function connectSocket() {
    if (socket) return socket;
    socket = io({ transports: ["websocket", "polling"] });
    socket.on("connect", function () {
      setStatus("已连接", "connected");
    });
    socket.on("disconnect", function () {
      setStatus("连接断开", "error");
      subscribed = false;
      btnStart.disabled = false;
      btnStop.disabled = true;
    });
    socket.on("orderflow_msg", function (msg) {
      if (!msg || !msg.type) return;
      if (msg.type === "error") {
        setStatus(msg.error || "错误", "error");
        return;
      }
      if (msg.type === "connected") {
        setStatus("WebSocket 就绪", "connected");
        return;
      }
      if (
        msg.type === "subscribed" ||
        msg.type === "init" ||
        msg.type === "update"
      ) {
        const data = msg.data;
        if (data) applyPayload(data);
        if (msg.type === "update" && msg.new_ticks) {
          setStatus(
            "实时 · 新增 " + msg.new_ticks + " 笔",
            "connected"
          );
        }
        return;
      }
      if (msg.data && (msg.type === "init" || msg.type === "update")) {
        applyPayload(msg.data);
      }
    });
    return socket;
  }

  function startSubscribe() {
    const code = inputCode.value.trim();
    const threshold = parseInt(inputThreshold.value, 10) || 100;
    if (!code) {
      setStatus("请输入股票代码", "error");
      return;
    }
    connectSocket();
    if (!socket.connected) {
      socket.once("connect", function () {
        socket.emit("subscribe", { code: code, big_threshold: threshold });
      });
    } else {
      socket.emit("subscribe", { code: code, big_threshold: threshold });
    }
    subscribed = true;
    btnStart.disabled = true;
    btnStop.disabled = false;
    setStatus("订阅中…", "");
  }

  function stopSubscribe() {
    const code = inputCode.value.trim();
    if (socket && subscribed) {
      socket.emit("unsubscribe", { code: code });
    }
    subscribed = false;
    btnStart.disabled = false;
    btnStop.disabled = true;
    setStatus("已停止", "");
  }

  btnStart.addEventListener("click", startSubscribe);
  btnStop.addEventListener("click", stopSubscribe);
  inputCode.addEventListener("keydown", function (e) {
    if (e.key === "Enter") startSubscribe();
  });

  connectSocket();
})();
