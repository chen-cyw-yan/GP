"""
通达信分笔数据 -> 专业版买卖足迹图（Footprint / Bid-Ask Volume Profile）

修复内容：
1. 修复横向量柱重叠
2. 修复价格位置漂移（删除视觉错位）
3. 使用 floor 价格桶（真实价格归档）
4. 动态 price_step
5. bar高度动态适配价格密度
6. 支持大量价位不重叠
7. 更接近 Sierra / ATAS 风格

左 = 主卖(Bid) 绿色
右 = 主买(Ask) 红色
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from eltdx import TdxClient

DEFAULT_STOCK = "sh603283"
DEFAULT_DAYS = 30
OUTPUT_DIR = Path(__file__).resolve().parent / "charts"


# =========================
# 工具函数
# =========================

def normalize_side(side) -> str:
    """统一买卖方向"""
    if side in (1, "1", "buy", "Buy", "B", "买"):
        return "buy"

    if side in (-1, "-1", "sell", "Sell", "S", "卖"):
        return "sell"

    return "neutral"


def calc_price_step(prices: pd.Series) -> float:
    """
    动态价格步长（核心修复）

    旧逻辑：
        span / 60

    新逻辑：
        span / 25

    减少价格层级
    """

    pmin = prices.min()
    pmax = prices.max()

    span = max(pmax - pmin, 0.01)

    raw = span / 25

    if pmax >= 100:
        candidates = [2, 1, 0.5, 0.2, 0.1]

    elif pmax >= 10:
        candidates = [0.5, 0.2, 0.1, 0.05, 0.02]

    else:
        candidates = [0.05, 0.02, 0.01, 0.005]

    step = min(candidates, key=lambda x: abs(x - raw))

    return step


def split_volume(side: str, volume: float):
    """中性单对半拆"""

    if side == "buy":
        return volume, 0

    if side == "sell":
        return 0, volume

    half = volume / 2

    return half, half


# =========================
# 获取数据
# =========================

def fetch_trades(
        stock_code: str,
        trading_days: int,
        end_date: datetime | None = None
) -> pd.DataFrame:

    end = (end_date or datetime.now()).replace(
        hour=0,
        minute=0,
        second=0,
        microsecond=0
    )

    rows = []

    collected = 0

    current = end

    lookback_limit = end - timedelta(days=max(120, trading_days * 3))

    print(f"正在获取 {stock_code} 最近 {trading_days} 个交易日分笔数据...")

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

                print(
                    f"[{collected}/{trading_days}] "
                    f"{date_str} "
                    f"{len(page.items)} 笔"
                )

            except Exception as e:
                print(f"跳过 {date_str}: {e}")

            current -= timedelta(days=1)

    if not rows:
        raise RuntimeError("未获取到任何数据")

    df = pd.DataFrame(rows)

    df["datetime"] = pd.to_datetime(df["datetime"])

    df.sort_values("datetime", inplace=True)

    return df.reset_index(drop=True)


# =========================
# 构建 footprint
# =========================

def build_day_footprint(
        day_df: pd.DataFrame,
        price_step: float
):
    """
    修复：
        使用 floor 而不是 round
    """

    day_df = day_df.copy()

    # ===== 修复价格桶 =====
    day_df["price_bucket"] = (
            np.floor(day_df["price"] / price_step)
            * price_step
    ).round(4)

    buckets = []

    for price, grp in day_df.groupby("price_bucket", sort=True):

        buy_vol = 0
        sell_vol = 0

        for _, row in grp.iterrows():

            b, s = split_volume(
                row["side"],
                row["volume"]
            )

            buy_vol += b
            sell_vol += s

        buy_vol = int(buy_vol)
        sell_vol = int(sell_vol)

        if buy_vol == 0 and sell_vol == 0:
            continue

        buckets.append(
            {
                "price": float(price),
                "buy": buy_vol,
                "sell": sell_vol,
                "delta": buy_vol - sell_vol,
            }
        )

    buy_total = 0
    sell_total = 0

    for _, row in day_df.iterrows():

        b, s = split_volume(
            row["side"],
            row["volume"]
        )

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


def build_payload(df: pd.DataFrame, stock_code: str):

    price_step = calc_price_step(df["price"])

    days = []

    for _, day_df in df.groupby("date", sort=True):

        days.append(
            build_day_footprint(
                day_df,
                price_step
            )
        )

    cvd = 0

    for d in days:
        cvd += d["delta"]
        d["cvd"] = cvd

    return {
        "stock": stock_code,

        "price_step": price_step,

        "price_min": min(d["low"] for d in days),
        "price_max": max(d["high"] for d in days),

        "date_from": days[0]["date"],
        "date_to": days[-1]["date"],

        "days": days,
    }


# =========================
# HTML
# =========================

HTML_TEMPLATE = r"""
<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="UTF-8">

<title>{stock} Footprint</title>

<script src="https://cdn.jsdelivr.net/npm/echarts@5/dist/echarts.min.js"></script>

<style>

body {{
    margin:0;
    background:#0d0d0d;
    color:#fff;
    overflow:hidden;
    font-family:Consolas;
}}

#chart {{
    width:100vw;
    height:100vh;
}}

</style>
</head>

<body>

<canvas id="chart"></canvas>

<script>

const DATA = {payload};

const canvas = document.getElementById('chart');

const ctx = canvas.getContext('2d');

const DPR = window.devicePixelRatio || 1;

const PRICE_AXIS_W = 70;

const TOP = 30;

const BOTTOM = 40;

const LEFT = 20;

const RIGHT = PRICE_AXIS_W;

const BUY = '#ef232a';

const SELL = '#14b143';

const GRID = '#222';

const TEXT = '#aaa';


function resize() {{

    canvas.width = window.innerWidth * DPR;

    canvas.height = window.innerHeight * DPR;

    canvas.style.width = window.innerWidth + 'px';

    canvas.style.height = window.innerHeight + 'px';

    ctx.setTransform(DPR,0,0,DPR,0,0);

    draw();
}}

window.addEventListener('resize', resize);


function mapPrice(price, pmin, pmax, top, bottom) {{

    return bottom - (
        (price - pmin)
        /
        (pmax - pmin)
    ) * (bottom - top);
}}


function draw() {{

    const W = window.innerWidth;

    const H = window.innerHeight;

    ctx.fillStyle = '#0d0d0d';

    ctx.fillRect(0,0,W,H);

    const chartTop = TOP;

    const chartBottom = H - BOTTOM;

    const chartH = chartBottom - chartTop;

    const pmin = DATA.price_min;

    const pmax = DATA.price_max;

    const days = DATA.days;

    const colW = Math.max(
        70,
        (W - PRICE_AXIS_W - LEFT) / days.length
    );

    // ===== 核心修复 =====
    // bar高度动态跟随价格密度

    const totalPriceLevels =
        Math.round(
            (pmax - pmin)
            /
            DATA.price_step
        );

    let barH =
        chartH
        /
        Math.max(totalPriceLevels,1);

    barH = Math.max(
        2,
        Math.min(barH,16)
    );

    // ===== 网格 =====

    ctx.strokeStyle = GRID;

    ctx.lineWidth = 1;

    for(let i=0;i<=10;i++) {{

        const y = chartTop + chartH * i / 10;

        ctx.beginPath();

        ctx.moveTo(LEFT,y);

        ctx.lineTo(W - RIGHT,y);

        ctx.stroke();

        const price =
            pmax - (pmax-pmin)*i/10;

        ctx.fillStyle = TEXT;

        ctx.font = '11px Consolas';

        ctx.fillText(
            price.toFixed(2),
            W - RIGHT + 5,
            y + 4
        );
    }}

    // ===== footprint =====

    days.forEach((day,idx)=>{{

        const centerX =
            LEFT
            + idx * colW
            + colW/2;

        ctx.strokeStyle = '#333';

        ctx.beginPath();

        ctx.moveTo(centerX,chartTop);

        ctx.lineTo(centerX,chartBottom);

        ctx.stroke();

        const maxVol = Math.max(
            ...day.buckets.flatMap(
                b=>[b.buy,b.sell]
            ),
            1
        );

        const halfW = colW * 0.42;

        day.buckets.forEach(b=>{{

            // ===== 修复 =====
            // 不再做视觉错位

            const y = mapPrice(
                b.price,
                pmin,
                pmax,
                chartTop,
                chartBottom
            );

            const sellW =
                b.sell / maxVol * halfW;

            const buyW =
                b.buy / maxVol * halfW;

            // 主卖
            ctx.fillStyle = SELL;

            ctx.fillRect(
                centerX - sellW,
                y - barH/2,
                sellW,
                barH
            );

            // 主买
            ctx.fillStyle = BUY;

            ctx.fillRect(
                centerX,
                y - barH/2,
                buyW,
                barH
            );

            // ===== 数字 =====

            ctx.font =
                Math.max(8,barH+1)
                + 'px Consolas';

            // sell

            if(sellW > 18) {{

                ctx.fillStyle = '#fff';

                ctx.textAlign = 'right';

                ctx.fillText(
                    b.sell,
                    centerX - 2,
                    y + 3
                );
            }}

            // buy

            if(buyW > 18) {{

                ctx.fillStyle = '#fff';

                ctx.textAlign = 'left';

                ctx.fillText(
                    b.buy,
                    centerX + 2,
                    y + 3
                );
            }}

        }});

        // 日期

        ctx.fillStyle =
            day.close >= day.open
            ? BUY
            : SELL;

        ctx.textAlign = 'center';

        ctx.font = '11px Consolas';

        ctx.fillText(
            day.date.slice(5),
            centerX,
            chartBottom + 16
        );

        // delta

        ctx.fillStyle =
            day.delta >= 0
            ? BUY
            : SELL;

        ctx.fillText(
            day.delta,
            centerX,
            chartBottom + 30
        );

    }});

    // 标题

    ctx.fillStyle = '#fff';

    ctx.font = '14px Consolas';

    ctx.textAlign = 'left';

    ctx.fillText(
        `${{DATA.stock}} Footprint  PriceStep=${{DATA.price_step}}`,
        10,
        18
    );
}}

resize();

</script>

</body>
</html>
"""


# =========================
# 输出HTML
# =========================

def render_html(payload: dict, output_path: Path):

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    html = HTML_TEMPLATE.format(
        stock=payload["stock"],
        payload=json.dumps(
            payload,
            ensure_ascii=False
        )
    )

    output_path.write_text(
        html,
        encoding="utf-8"
    )

    return output_path


# =========================
# main
# =========================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "-c",
        "--code",
        default=DEFAULT_STOCK
    )

    parser.add_argument(
        "-d",
        "--days",
        type=int,
        default=DEFAULT_DAYS
    )

    parser.add_argument(
        "--end-date",
        default=""
    )

    parser.add_argument(
        "-o",
        "--output",
        default=""
    )

    args = parser.parse_args()

    end_dt = None

    if args.end_date:
        end_dt = datetime.strptime(
            args.end_date,
            "%Y-%m-%d"
        )

    df = fetch_trades(
        args.code,
        args.days,
        end_dt
    )

    payload = build_payload(
        df,
        args.code
    )

    out = (
        Path(args.output)
        if args.output
        else OUTPUT_DIR
             / f"{args.code}_footprint.html"
    )

    path = render_html(
        payload,
        out
    )

    print(f"\n已生成: {path}")

    print(
        f"{payload['date_from']} "
        f"~ "
        f"{payload['date_to']}"
    )


if __name__ == "__main__":
    main()