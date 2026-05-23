"""
通达信分笔数据 -> 买卖足迹图（Footprint / Bid-Ask Volume Profile）HTML

按「交易日」聚合，每列展示当日各价位的 Bid/Ask 成交量对比：
  左 = 主动卖量（Bid）  右 = 主动买量（Ask）  中 = 价格轴
配色：左绿=主卖(Bid)，右红=主买(Ask)。
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from eltdx import TdxClient

DEFAULT_STOCK = "sh603203"
DEFAULT_DAYS = 30
OUTPUT_DIR = Path(__file__).resolve().parent.parent / "charts"


def normalize_side(side) -> str:
    """统一买卖方向：buy=主动买(Ask)，sell=主动卖(Bid)。"""
    if side in (1, "1", "buy", "Buy", "B", "买"):
        return "buy"
    if side in (-1, "-1", "sell", "Sell", "S", "卖"):
        return "sell"
    return "neutral"


def fetch_trades(stock_code: str, trading_days: int, end_date: datetime | None = None) -> pd.DataFrame:
    """从今天往前倒序获取最近 trading_days 个有数据的分笔交易日。"""
    end = (end_date or datetime.now()).replace(hour=0, minute=0, second=0, microsecond=0)
    rows: list[dict] = []
    collected = 0
    current = end
    # 最多向前回溯 calendar_days，防止死循环
    lookback_limit = end - timedelta(days=max(trading_days * 3, 120))

    print(f"正在获取 {stock_code} 近 {trading_days} 个交易日分笔（截止 {end.strftime('%Y-%m-%d')}）...")
    with TdxClient() as client:
        while collected < trading_days and current >= lookback_limit:
            if current.weekday() >= 5:
                current -= timedelta(days=1)
                continue

            date_str = current.strftime("%Y-%m-%d")
            try:
                page = client.get_trades_all(stock_code, date_str)
                if not page.items:
                    current -= timedelta(days=1)
                    continue

                for item in page.items:
                    t = item.time
                    if hasattr(t, "to_pydatetime"):
                        dt = t.to_pydatetime()
                    elif isinstance(t, datetime):
                        dt = t
                    else:
                        dt = pd.to_datetime(f"{date_str} {t}")

                    rows.append(
                        {
                            "date": date_str,
                            "datetime": dt,
                            "price": float(item.price),
                            "volume": float(item.volume),
                            "side": normalize_side(item.side),
                        }
                    )

                collected += 1
                print(f"  [{collected}/{trading_days}] {date_str}  {len(page.items)} 笔")
            except Exception as exc:
                print(f"  跳过 {date_str}: {exc}")

            current -= timedelta(days=1)

    if not rows:
        raise RuntimeError("未获取到任何分笔数据，请检查网络、股票代码或 eltdx 服务。")

    df = pd.DataFrame(rows)
    df["datetime"] = pd.to_datetime(df["datetime"])
    return df.sort_values("datetime").reset_index(drop=True)


def calc_price_step(prices: pd.Series) -> float:
    """根据全局价格区间自动计算价位步长，目标约 60 档以展示更多柱体。"""
    pmin, pmax = prices.min(), prices.max()
    span = max(pmax - pmin, 0.01)
    raw = span / 60
    if pmax >= 100:
        candidates = [1.0, 0.5, 0.2, 0.1, 0.05, 0.02]
    elif pmax >= 10:
        candidates = [0.2, 0.1, 0.05, 0.02, 0.01]
    else:
        candidates = [0.05, 0.02, 0.01, 0.005, 0.002]
    return min(candidates, key=lambda s: abs(s - raw))


def _split_volume(side: str, volume: float) -> tuple[float, float]:
    """neutral 对半计入主买/主卖，仅用于聚合，输出不含 neutral。"""
    if side == "buy":
        return volume, 0.0
    if side == "sell":
        return 0.0, volume
    half = volume / 2
    return half, half


def build_day_footprint(day_df: pd.DataFrame, price_step: float) -> dict:
    """构建单日按价位聚合的 Bid/Ask 分布（无时间维度）。"""
    day_df = day_df.copy()
    day_df["price_bucket"] = (
        np.floor(day_df["price"] / price_step) * price_step
    ).round(4)

    buckets: list[dict] = []
    for price, bgrp in day_df.groupby("price_bucket", sort=True):
        buy_vol = 0.0
        sell_vol = 0.0
        vol_sum = 0.0
        vwap_sum = 0.0
        for _, row in bgrp.iterrows():
            v = float(row["volume"])
            vol_sum += v
            vwap_sum += float(row["price"]) * v
            b, s = _split_volume(row["side"], v)
            buy_vol += b
            sell_vol += s
        buy_vol = int(buy_vol)
        sell_vol = int(sell_vol)
        if buy_vol == 0 and sell_vol == 0:
            continue
        avg_price = round(vwap_sum / vol_sum, 4) if vol_sum else round(float(price), 4)
        buckets.append(
            {
                "price": round(float(price), 4),
                "avg_price": avg_price,
                "volume": int(vol_sum),
                "sell": sell_vol,
                "buy": buy_vol,
                "delta": buy_vol - sell_vol,
            }
        )

    buy_total = 0.0
    sell_total = 0.0
    for _, row in day_df.iterrows():
        b, s = _split_volume(row["side"], row["volume"])
        buy_total += b
        sell_total += s
    buy_total = int(buy_total)
    sell_total = int(sell_total)
    return {
        "date": day_df["date"].iloc[0],
        "buckets": buckets,
        "volume": int(day_df["volume"].sum()),
        "buy_volume": buy_total,
        "sell_volume": sell_total,
        "delta": buy_total - sell_total,
        "open": float(day_df.iloc[0]["price"]),
        "close": float(day_df.iloc[-1]["price"]),
        "high": float(day_df["price"].max()),
        "low": float(day_df["price"].min()),
    }


def build_payload(df: pd.DataFrame, stock_code: str) -> dict:
    """汇总近 N 日数据，生成前端 JSON。"""
    price_step = calc_price_step(df["price"])
    days: list[dict] = []

    for _, day_df in df.groupby("date", sort=True):
        days.append(build_day_footprint(day_df, price_step))

    cvd = 0
    for day in days:
        cvd += day["delta"]
        day["cvd"] = cvd

    p_low = min(d["low"] for d in days)
    p_high = max(d["high"] for d in days)

    return {
        "stock": stock_code,
        "price_step": price_step,
        "price_min": p_low,
        "price_max": p_high,
        "date_from": days[0]["date"],
        "date_to": days[-1]["date"],
        "days": days,
    }


HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>{stock} 买卖足迹图</title>
  <script src="https://cdn.jsdelivr.net/npm/echarts@5.5.1/dist/echarts.min.js"></script>
  <style>
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; background: #0d0d0d; color: #d1d4dc; font-family: "Microsoft YaHei","Segoe UI",sans-serif; overflow: hidden; }}
    .header {{ display: flex; align-items: center; gap: 20px; padding: 8px 16px; background: #131722; border-bottom: 1px solid #2a2e39; flex-wrap: wrap; }}
    .symbol {{ font-size: 15px; font-weight: bold; color: #fff; }}
    .meta {{ font-size: 12px; color: #787b86; }}
    .legend {{ display: flex; gap: 14px; font-size: 11px; }}
    .legend span {{ display: flex; align-items: center; gap: 4px; }}
    .dot {{ width: 10px; height: 10px; border-radius: 2px; }}
    .dot-red {{ background: #ef232a; }}
    .dot-green {{ background: #14b143; }}
    #wrap {{ display: flex; flex-direction: column; height: 100vh; }}
    #main-area {{ flex: 1; display: flex; flex-direction: column; min-height: 0; }}
    #chart-area {{ flex: 1; position: relative; min-height: 0; overflow-x: auto; overflow-y: hidden; }}
    #chart-scroll {{ position: relative; height: 100%; min-width: 100%; }}
    canvas {{ display: block; height: 100%; }}
    #chart-overlay {{ position: absolute; top: 0; left: 0; pointer-events: none; z-index: 3; }}
    .crosshair-h {{ position: absolute; height: 0; border-top: 1px dashed rgba(255,200,80,0.85); display: none; }}
    .crosshair-price {{ position: absolute; display: none; padding: 1px 5px; font: 11px monospace; color: #ffc850; background: rgba(19,23,34,0.92); border: 1px solid #434651; border-radius: 3px; white-space: nowrap; }}
    #bar-tooltip {{ position: fixed; display: none; z-index: 20; padding: 8px 10px; font-size: 11px; line-height: 1.55; color: #d1d4dc; background: rgba(19,23,34,0.96); border: 1px solid #434651; border-radius: 4px; box-shadow: 0 4px 12px rgba(0,0,0,0.45); pointer-events: none; white-space: nowrap; }}
    #bar-tooltip .tt-date {{ color: #787b86; margin-bottom: 4px; }}
    #bar-tooltip .tt-buy {{ color: #ef232a; }}
    #bar-tooltip .tt-sell {{ color: #14b143; }}
    #datazoom-chart {{ height: 44px; flex-shrink: 0; border-top: 1px solid #2a2e39; }}
    .toolbar {{ position: absolute; top: 6px; right: 68px; display: flex; gap: 6px; z-index: 5; }}
    .toolbar button {{ background: #2a2e39; color: #d1d4dc; border: 1px solid #434651; border-radius: 4px; padding: 2px 8px; font-size: 11px; cursor: pointer; }}
    .toolbar button:hover {{ background: #363a45; }}
    .hint {{ position: absolute; top: 8px; left: 10px; font-size: 11px; color: #787b86; pointer-events: none; z-index: 5; }}
    #stats {{ height: 88px; overflow-x: auto; overflow-y: hidden; border-top: 1px solid #2a2e39; background: #1e222d; }}
    #stats-inner {{ min-width: 100%; }}
    table {{ border-collapse: collapse; font-size: 11px; table-layout: fixed; }}
    th.label, td.label {{ width: 52px; min-width: 52px; position: sticky; left: 0; z-index: 2; background: #2a2e39; }}
    td.label {{ background: #1e222d; }}
    th {{ background: #2a2e39; color: #787b86; }}
    th, td {{ border: 1px solid #2a2e39; padding: 3px 4px; text-align: center; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
    .pos {{ color: #ef232a; }}
    .neg {{ color: #14b143; }}
  </style>
</head>
<body>
<div id="wrap">
  <div class="header">
    <div class="symbol">{stock} 买卖足迹图 · Bid/Ask Volume Profile</div>
    <div class="meta">近 {day_count} 个交易日 · 每列=1天 · 左Bid(主动卖) 右Ask(主动买) · 底部 dataZoom 缩放/滑动</div>
    <div class="legend">
      <span><i class="dot dot-red"></i>主买(Ask)</span>
      <span><i class="dot dot-green"></i>主卖(Bid)</span>
    </div>
  </div>
  <div id="main-area">
    <div id="chart-area">
      <div id="chart-scroll">
        <canvas id="canvas"></canvas>
        <div id="chart-overlay">
          <div id="crosshair-line" class="crosshair-h"></div>
          <div id="crosshair-price" class="crosshair-price"></div>
        </div>
      </div>
      <div class="toolbar">
        <button id="btnLatest" title="显示最近日期">最新</button>
        <button id="btnReset" title="重置缩放">重置</button>
      </div>
      <div class="hint">Y轴随可见日期自动贴合 · 悬停量柱看明细 · Shift+滚轮手动缩放价格 · 底部 dataZoom 缩放日期</div>
    </div>
    <div id="datazoom-chart"></div>
  </div>
  <div id="stats"><div id="stats-inner"><table id="statsTable"></table></div></div>
</div>
<div id="bar-tooltip"></div>
<script>
const DATA = {payload};
const canvas = document.getElementById('canvas');
const ctx = canvas.getContext('2d');
const statsTable = document.getElementById('statsTable');
const chartArea = document.getElementById('chart-area');
const statsWrap = document.getElementById('stats');
const chartOverlay = document.getElementById('chart-overlay');
const crosshairLine = document.getElementById('crosshair-line');
const crosshairPrice = document.getElementById('crosshair-price');
const barTooltip = document.getElementById('bar-tooltip');

const C = {{
  bg: '#0d0d0d', grid: '#1e222d', axis: '#444', text: '#787b86', textBright: '#d1d4dc',
  buyStrong: '#ef232a', sellStrong: '#14b143',
  barBuy: '#ef232a', barSell: '#14b143',
}};

const PRICE_AXIS_W = 58;
const MIN_COL_W = 72;
const MAX_COL_W = 320;
const LABEL_W = 52;
let syncScroll = false;

const view = {{
  startPct: Math.max(0, 100 - Math.min(100, Math.round(1000 / Math.max(DATA.days.length, 1)))),
  endPct: 100,
  priceMin: DATA.price_min,
  priceMax: DATA.price_max,
  priceAutoFit: true,
}};

let dzChart = null;

const drawState = {{
  hitBars: [],
  top: 0,
  bottom: 0,
  right: 0,
  canvasW: 0,
  h: 0,
  colW: 0,
  halfW: 0,
}};
let lastMouseEvent = null;

function yToPrice(y) {{
  return mapVal(y, drawState.bottom, drawState.top, view.priceMin, view.priceMax);
}}

function getMousePos(e) {{
  const rect = chartArea.getBoundingClientRect();
  return {{
    x: e.clientX - rect.left + chartArea.scrollLeft,
    y: e.clientY - rect.top,
  }};
}}

function findBarHit(mx, my) {{
  for (let i = drawState.hitBars.length - 1; i >= 0; i--) {{
    const hit = drawState.hitBars[i];
    if (mx >= hit.x1 && mx <= hit.x2 && my >= hit.y1 && my <= hit.y2) return hit;
  }}
  return null;
}}

function hideCrosshair() {{
  crosshairLine.style.display = 'none';
  crosshairPrice.style.display = 'none';
}}

function showCrosshair(y, price) {{
  const yClamped = Math.max(drawState.top, Math.min(drawState.bottom, y));
  crosshairLine.style.display = 'block';
  crosshairLine.style.left = LABEL_W + 'px';
  crosshairLine.style.width = Math.max(0, drawState.right - LABEL_W) + 'px';
  crosshairLine.style.top = yClamped + 'px';
  crosshairPrice.style.display = 'block';
  crosshairPrice.style.left = (drawState.right + 4) + 'px';
  crosshairPrice.style.top = (yClamped - 8) + 'px';
  crosshairPrice.textContent = price.toFixed(2);
}}

function hideBarTooltip() {{
  barTooltip.style.display = 'none';
}}

function showBarTooltip(hit, e) {{
  const b = hit.bucket;
  const vol = b.volume != null ? b.volume : (b.buy + b.sell);
  const avg = b.avg_price != null ? b.avg_price : b.price;
  barTooltip.innerHTML =
    `<div class="tt-date">${{hit.day.date}}</div>` +
    `<div>价位: <b>${{b.price.toFixed(2)}}</b></div>` +
    `<div>成交量: <b>${{fmtVol(vol)}}</b> (${{vol}})</div>` +
    `<div class="tt-buy">主买(Ask): <b>${{fmtVol(b.buy)}}</b> (${{b.buy}})</div>` +
    `<div class="tt-sell">主卖(Bid): <b>${{fmtVol(b.sell)}}</b> (${{b.sell}})</div>` +
    `<div>均价(VWAP): <b>${{avg.toFixed(2)}}</b></div>`;
  barTooltip.style.display = 'block';
  const pad = 14;
  let left = e.clientX + pad;
  let top = e.clientY + pad;
  barTooltip.style.left = left + 'px';
  barTooltip.style.top = top + 'px';
  const tr = barTooltip.getBoundingClientRect();
  if (tr.right > window.innerWidth - 8) left = e.clientX - tr.width - pad;
  if (tr.bottom > window.innerHeight - 8) top = e.clientY - tr.height - pad;
  barTooltip.style.left = Math.max(8, left) + 'px';
  barTooltip.style.top = Math.max(8, top) + 'px';
}}

function updateInteraction(e) {{
  if (!e || drawState.bottom <= drawState.top) {{
    hideCrosshair();
    hideBarTooltip();
    canvas.style.cursor = 'default';
    return;
  }}
  const {{ x: mx, y: my }} = getMousePos(e);
  const inPlot = mx >= LABEL_W && mx <= drawState.right && my >= drawState.top && my <= drawState.bottom;
  if (!inPlot) {{
    hideCrosshair();
    hideBarTooltip();
    canvas.style.cursor = 'default';
    return;
  }}
  const hit = findBarHit(mx, my);
  if (hit) {{
    hideCrosshair();
    showBarTooltip(hit, e);
    canvas.style.cursor = 'pointer';
  }} else {{
    hideBarTooltip();
    showCrosshair(my, yToPrice(my));
    canvas.style.cursor = 'crosshair';
  }}
}}

function onChartMouseMove(e) {{
  lastMouseEvent = e;
  updateInteraction(e);
}}

function onChartMouseLeave() {{
  lastMouseEvent = null;
  hideCrosshair();
  hideBarTooltip();
  canvas.style.cursor = 'default';
}}

function mapVal(v, inMin, inMax, outMin, outMax) {{
  if (inMax === inMin) return (outMin + outMax) / 2;
  return outMin + (outMax - outMin) * (v - inMin) / (inMax - inMin);
}}

function fmtVol(v) {{
  if (v >= 100000000) return (v / 100000000).toFixed(1) + '亿';
  if (v >= 10000) return (v / 10000).toFixed(1) + '万';
  if (v >= 1000) return (v / 1000).toFixed(1) + 'k';
  return String(v);
}}

function barColors(sell, buy) {{
  // 左绿=主卖，右红=主买；不区分强弱，固定两色
  return {{ sellBar: C.barSell, buyBar: C.barBuy, sellText: '#fff', buyText: '#fff' }};
}}

function drawVolLabel(text, cx, y, side, barLen, color, fontSize, barH) {{
  if (!text || text === '0') return;
  const fs = Math.max(6, Math.min(fontSize, barH + 3));
  ctx.font = fs + 'px monospace';
  ctx.fillStyle = color;
  const tw = ctx.measureText(text).width;
  const ty = y + Math.max(2, Math.min(4, barH * 0.45 + 1));
  if (side === 'sell') {{
    if (barLen > tw + 4) {{
      ctx.textAlign = 'right';
      ctx.fillText(text, cx - 2, ty);
    }} else {{
      ctx.textAlign = 'right';
      ctx.fillText(text, cx - barLen - 2, ty);
    }}
  }} else {{
    if (barLen > tw + 4) {{
      ctx.textAlign = 'left';
      ctx.fillText(text, cx + 2, ty);
    }} else {{
      ctx.textAlign = 'left';
      ctx.fillText(text, cx + barLen + 2, ty);
    }}
  }}
}}

function calcDaysPriceRange(days) {{
  if (!days.length) return {{ min: DATA.price_min, max: DATA.price_max }};
  let pMin = Infinity;
  let pMax = -Infinity;
  for (const d of days) {{
    for (const b of (d.buckets || [])) {{
      if (b.price < pMin) pMin = b.price;
      if (b.price > pMax) pMax = b.price;
    }}
    if (d.low != null && isFinite(d.low)) pMin = Math.min(pMin, d.low);
    if (d.high != null && isFinite(d.high)) pMax = Math.max(pMax, d.high);
  }}
  if (!isFinite(pMin) || !isFinite(pMax)) {{
    return {{ min: DATA.price_min, max: DATA.price_max }};
  }}
  const step = DATA.price_step;
  pMin = Math.floor(pMin / step) * step - step * 0.5;
  pMax = Math.ceil(pMax / step) * step + step * 0.5;
  pMin = Math.max(DATA.price_min, pMin);
  pMax = Math.min(DATA.price_max, pMax);
  if (pMax - pMin < step) pMax = Math.min(DATA.price_max, pMin + step);
  return {{ min: pMin, max: pMax }};
}}

function fitPriceToVisibleDays() {{
  if (!view.priceAutoFit) return;
  const {{ days }} = visibleRange();
  const range = calcDaysPriceRange(days);
  view.priceMin = range.min;
  view.priceMax = range.max;
}}

function visibleRange() {{
  const n = DATA.days.length;
  if (!n) return {{ startIdx: 0, endIdx: -1, days: [], count: 0 }};
  let startIdx = Math.floor(view.startPct / 100 * n);
  let endIdx = Math.ceil(view.endPct / 100 * n) - 1;
  startIdx = Math.max(0, Math.min(n - 1, startIdx));
  endIdx = Math.max(startIdx, Math.min(n - 1, endIdx));
  const days = DATA.days.slice(startIdx, endIdx + 1);
  return {{ startIdx, endIdx, days, count: days.length }};
}}

function calcColW(visibleCount, vpW) {{
  if (visibleCount <= 0) return MIN_COL_W;
  if (visibleCount === 1) return Math.min(MAX_COL_W, vpW);
  // dataZoom 范围越小（可见天数越少），单列越宽
  return Math.min(MAX_COL_W, Math.max(MIN_COL_W, vpW / visibleCount));
}}

function getLayout() {{
  const range = visibleRange();
  const vpW = Math.max(120, chartArea.clientWidth - PRICE_AXIS_W - LABEL_W);
  const colW = calcColW(range.count, vpW);
  const contentW = range.count * colW;
  const padLeft = LABEL_W;
  return {{ ...range, colW, vpW, contentW, padLeft, canvasW: Math.max(chartArea.clientWidth, contentW + LABEL_W + PRICE_AXIS_W) }};
}}

function clampPriceView() {{
  view.priceMin = Math.max(DATA.price_min, Math.min(view.priceMax - 0.01, view.priceMin));
  view.priceMax = Math.min(DATA.price_max, Math.max(view.priceMin + 0.01, view.priceMax));
}}

function zoomPrice(factor) {{
  view.priceAutoFit = false;
  const mid = (view.priceMin + view.priceMax) / 2;
  const half = (view.priceMax - view.priceMin) / 2 * factor;
  view.priceMin = Math.max(DATA.price_min, mid - half);
  view.priceMax = Math.min(DATA.price_max, mid + half);
  if (view.priceMax - view.priceMin < 0.02) {{
    view.priceMin = DATA.price_min;
    view.priceMax = DATA.price_max;
  }}
  draw();
}}

function setDataZoom(start, end, syncChart) {{
  view.startPct = Math.max(0, Math.min(100, start));
  view.endPct = Math.max(view.startPct + 1, Math.min(100, end));
  if (syncChart && dzChart) {{
    dzChart.dispatchAction({{ type: 'dataZoom', start: view.startPct, end: view.endPct }});
  }}
  fitPriceToVisibleDays();
  draw();
  renderStats();
}}

function draw() {{
  const layout = getLayout();
  const {{ days, colW, padLeft, canvasW, startIdx, endIdx }} = layout;
  const dpr = window.devicePixelRatio || 1;
  const h = chartArea.clientHeight;
  canvas.width = canvasW * dpr;
  canvas.height = h * dpr;
  canvas.style.width = canvasW + 'px';
  canvas.style.height = h + 'px';
  chartOverlay.style.width = canvasW + 'px';
  chartOverlay.style.height = h + 'px';
  drawState.hitBars = [];
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.fillStyle = C.bg;
  ctx.fillRect(0, 0, canvasW, h);
  if (!days.length) {{
    hideCrosshair();
    hideBarTooltip();
    return;
  }}

  fitPriceToVisibleDays();

  const top = 16, bottom = h - 24;
  const chartH = bottom - top;
  const pMin = view.priceMin, pMax = view.priceMax;
  const right = canvasW - PRICE_AXIS_W;
  const halfW = colW * 0.46;
  const priceSpan = Math.max(pMax - pMin, DATA.price_step);
  const totalPriceLevels = Math.max(1, Math.round(priceSpan / DATA.price_step));
  let barH = (chartH / totalPriceLevels) * 0.92;
  barH = Math.max(2, barH);
  const fontPx = Math.max(6, Math.min(11, Math.round(Math.min(colW / 12, barH + 3))));
  drawState.top = top;
  drawState.bottom = bottom;
  drawState.right = right;
  drawState.canvasW = canvasW;
  drawState.h = h;
  drawState.colW = colW;
  drawState.halfW = halfW;

  ctx.strokeStyle = C.grid;
  ctx.lineWidth = 1;
  const gridStep = DATA.price_step;
  const gridStart = Math.floor(pMin / gridStep) * gridStep;
  const gridCount = Math.max(1, Math.round(priceSpan / gridStep));
  const labelEvery = Math.max(1, Math.ceil(gridCount / 24));
  let gridIdx = 0;
  for (let p = gridStart; p <= pMax + gridStep * 0.001; p = Math.round((p + gridStep) * 10000) / 10000) {{
    const y = mapVal(p, pMin, pMax, bottom, top);
    if (y < top - 1 || y > bottom + 1) {{ gridIdx++; continue; }}
    ctx.strokeStyle = gridIdx % labelEvery === 0 ? C.grid : '#181c24';
    ctx.beginPath(); ctx.moveTo(LABEL_W, y); ctx.lineTo(right, y); ctx.stroke();
    if (gridIdx % labelEvery === 0) {{
      ctx.fillStyle = C.text; ctx.font = '10px monospace'; ctx.textAlign = 'left';
      ctx.fillText(p.toFixed(2), right + 6, y + 3);
    }}
    gridIdx++;
  }}
  ctx.strokeStyle = C.grid;

  days.forEach((day, vi) => {{
    const cx = padLeft + vi * colW + colW / 2;
    ctx.strokeStyle = C.axis; ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(cx, top); ctx.lineTo(cx, bottom); ctx.stroke();

  ctx.fillStyle = day.close >= day.open ? C.buyStrong : C.sellStrong;
    ctx.font = Math.max(9, fontPx - 1) + 'px monospace'; ctx.textAlign = 'center';
    ctx.fillText(day.date.slice(5), cx, bottom + 12);
    ctx.fillStyle = C.text;
    ctx.font = Math.max(8, fontPx - 2) + 'px monospace';
    ctx.fillText(fmtVol(day.volume), cx, bottom + 24);

    if (!day.buckets.length) return;
    const maxVol = Math.max(...day.buckets.flatMap(b => [b.sell, b.buy]), 1);

    day.buckets.forEach(b => {{
      const y = mapVal(b.price, pMin, pMax, bottom, top);
      if (y < top - barH || y > bottom + barH) return;
      const sty = barColors(b.sell, b.buy);
      const sellLen = (b.sell / maxVol) * halfW;
      const buyLen = (b.buy / maxVol) * halfW;
      if (sellLen > 0) {{ ctx.fillStyle = sty.sellBar; ctx.fillRect(cx - sellLen, y - barH/2, sellLen, barH); }}
      if (buyLen > 0) {{ ctx.fillStyle = sty.buyBar; ctx.fillRect(cx, y - barH/2, buyLen, barH); }}
      drawState.hitBars.push({{
        x1: cx - halfW,
        x2: cx + halfW,
        y1: y - barH / 2,
        y2: y + barH / 2,
        day,
        bucket: b,
      }});
      if (b.sell > 0) drawVolLabel(fmtVol(b.sell), cx, y, 'sell', sellLen, sty.sellText, fontPx, barH);
      if (b.buy > 0) drawVolLabel(fmtVol(b.buy), cx, y, 'buy', buyLen, sty.buyText, fontPx, barH);
    }});
  }});

  ctx.fillStyle = C.textBright; ctx.font = '12px sans-serif'; ctx.textAlign = 'left';
  ctx.fillText(`${{DATA.stock}}  Footprint  ${{startIdx + 1}}-${{endIdx + 1}}/${{DATA.days.length}}  列宽${{Math.round(colW)}}px`, LABEL_W, 16);
  if (lastMouseEvent) updateInteraction(lastMouseEvent);
}}

function renderStats() {{
  const {{ days, colW, padLeft, canvasW, startIdx, endIdx }} = getLayout();
  const inner = document.getElementById('stats-inner');
  inner.style.width = canvasW + 'px';

  const rows = [
    ['指标', ...days.map(d => d.date.slice(5))],
    ['Volume', ...days.map(d => d.volume)],
    ['Delta', ...days.map(d => d.delta)],
    ['CVD', ...days.map(d => d.cvd)],
  ];
  statsTable.innerHTML = rows.map((row, ri) =>
    '<tr>' + row.map((cell, ci) => {{
      const w = ci === 0 ? LABEL_W : colW;
      const style = `width:${{w}}px;min-width:${{w}}px;max-width:${{w}}px`;
      if (ci === 0) return `<th class="label">${{cell}}</th>`;
      if (ri === 0) return `<th style="${{style}}">${{cell}}</th>`;
      if ((ri === 2 || ri === 3) && typeof cell === 'number') {{
        const cls = cell >= 0 ? 'pos' : 'neg';
        return `<td style="${{style}}" class="${{cls}}">${{cell}}</td>`;
      }}
      return `<td style="${{style}}">${{cell}}</td>`;
    }}).join('') + '</tr>'
  ).join('');

  // 表格列与 footprint 列对齐（左侧留白 + 居中偏移一致）
  statsWrap.scrollLeft = chartArea.scrollLeft;
}}

function syncChartScroll(fromStats) {{
  if (syncScroll) return;
  syncScroll = true;
  if (fromStats) chartArea.scrollLeft = statsWrap.scrollLeft;
  else statsWrap.scrollLeft = chartArea.scrollLeft;
  syncScroll = false;
}}

function initDataZoom() {{
  const dates = DATA.days.map(d => d.date.slice(5));
  const vols = DATA.days.map(d => d.volume);
  dzChart = echarts.init(document.getElementById('datazoom-chart'));
  const axisStyle = {{ color: '#787b86', fontSize: 10 }};
  dzChart.setOption({{
    backgroundColor: '#131722',
    animation: false,
    grid: {{ left: LABEL_W, right: PRICE_AXIS_W, top: 6, bottom: 26, height: 10 }},
    xAxis: {{
      type: 'category', data: dates, boundaryGap: true,
      axisLine: {{ lineStyle: {{ color: '#2a2e39' }} }},
      axisLabel: axisStyle, axisTick: {{ show: false }},
    }},
    yAxis: {{ show: false }},
    series: [{{
      type: 'bar', data: vols, barMaxWidth: 8,
      itemStyle: {{ color: 'rgba(120,123,134,0.35)' }},
    }}],
    dataZoom: [
      {{ type: 'inside', xAxisIndex: 0, start: view.startPct, end: view.endPct, zoomOnMouseWheel: true, moveOnMouseMove: true, moveOnMouseWheel: false }},
      {{ type: 'slider', xAxisIndex: 0, start: view.startPct, end: view.endPct, bottom: 2, height: 18,
         textStyle: {{ color: '#8b949e' }}, borderColor: '#30363d',
         fillerColor: 'rgba(239,35,42,0.12)', handleStyle: {{ color: '#ef232a' }},
         dataBackground: {{ lineStyle: {{ color: '#444' }}, areaStyle: {{ color: 'rgba(120,123,134,0.15)' }} }},
      }},
    ],
  }});
  dzChart.on('datazoom', () => {{
    const opt = dzChart.getOption();
    const dz = opt.dataZoom[0];
    view.startPct = dz.start;
    view.endPct = dz.end;
    fitPriceToVisibleDays();
    draw();
    renderStats();
    chartArea.scrollLeft = 0;
    statsWrap.scrollLeft = 0;
  }});
}}

chartArea.addEventListener('scroll', () => {{
  syncChartScroll(false);
  if (lastMouseEvent) updateInteraction(lastMouseEvent);
}});
statsWrap.addEventListener('scroll', () => syncChartScroll(true));
chartArea.addEventListener('mousemove', onChartMouseMove);
chartArea.addEventListener('mouseleave', onChartMouseLeave);

chartArea.addEventListener('wheel', e => {{
  if (e.shiftKey) {{ e.preventDefault(); zoomPrice(e.deltaY > 0 ? 1.12 : 0.88); }}
}}, {{ passive: false }});

document.getElementById('btnLatest').onclick = () => {{
  const span = Math.max(5, Math.min(30, Math.round(DATA.days.length * 0.35)));
  const start = Math.max(0, 100 - span / DATA.days.length * 100);
  setDataZoom(start, 100, true);
}};
document.getElementById('btnReset').onclick = () => {{
  view.priceAutoFit = true;
  setDataZoom(0, 100, true);
}};

initDataZoom();
renderStats();
draw();
window.addEventListener('resize', () => {{ dzChart && dzChart.resize(); draw(); renderStats(); }});
</script>
</body>
</html>
"""
def render_html(payload: dict, output_path: Path) -> Path:
    """写入 HTML 文件。"""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    html = HTML_TEMPLATE.format(
        stock=payload["stock"],
        day_count=len(payload["days"]),
        payload=json.dumps(payload, ensure_ascii=False),
    )
    output_path.write_text(html, encoding="utf-8")
    return output_path


def main():
    parser = argparse.ArgumentParser(description="通达信分笔 -> 按日买卖足迹 HTML")
    parser.add_argument("-c", "--code", default=DEFAULT_STOCK, help="股票代码，如 sh603283")
    parser.add_argument("-d", "--days", type=int, default=DEFAULT_DAYS, help="交易日数量")
    parser.add_argument("--end-date", default="", help="截止日期 YYYY-MM-DD，默认今天")
    parser.add_argument("-o", "--output", default="", help="输出 HTML 路径")
    args = parser.parse_args()

    end_dt = datetime.strptime(args.end_date, "%Y-%m-%d") if args.end_date else None
    df = fetch_trades(args.code, args.days, end_date=end_dt)
    payload = build_payload(df, args.code)

    out = Path(args.output) if args.output else OUTPUT_DIR / f"{args.code}_buy_sell_heatmap.html"
    path = render_html(payload, out)
    print(f"已生成: {path}")
    print(f"共 {len(payload['days'])} 个交易日: {payload['date_from']} ~ {payload['date_to']}")


if __name__ == "__main__":
    main()
