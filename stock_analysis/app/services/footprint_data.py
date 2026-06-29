"""
通达信分笔 -> 买卖足迹（Footprint / Bid-Ask Volume Profile）数据服务。
逻辑与「测试通达信/order_link.py」一致，供 Web API 调用。

口径：
- 分笔 volume 单位为「手」，1 手 = 100 股；
- 主动买(Ask)=流入、主动卖(Bid)=流出，中性方向买卖各半；
- Delta/CVD = 主动买量 - 主动卖量（手）及其累计；
- 净流入/累计净流入 = 买入金额 - 卖出金额（元），金额 = 价格 × 手数 × 100。
"""
from __future__ import annotations

from datetime import datetime, timedelta

import numpy as np
import pandas as pd

try:
    from eltdx import TdxClient
except ImportError:  # pragma: no cover
    TdxClient = None  # type: ignore

# 分笔成交量单位为手，1 手 = 100 股
LOT_SIZE = 100


def normalize_side(side) -> str:
    """统一买卖方向：buy=主动买(Ask/流入)，sell=主动卖(Bid/流出)。"""
    if side in (1, "1", "buy", "Buy", "B", "买"):
        return "buy"
    if side in (-1, "-1", "sell", "Sell", "S", "卖"):
        return "sell"
    return "neutral"


def _page_ticks(page) -> list:
    """TradePage 成交列表：新版 ticks，旧版 items。"""
    ticks = getattr(page, "ticks", None)
    if ticks is not None:
        return list(ticks)
    return list(getattr(page, "items", None) or [])


def _tick_datetime(item, date_str: str) -> datetime:
    """分笔时间：优先 trade_datetime，兼容旧版 time / time_label。"""
    dt = getattr(item, "trade_datetime", None)
    if dt is not None:
        if hasattr(dt, "to_pydatetime"):
            return dt.to_pydatetime()
        if isinstance(dt, datetime):
            return dt
        return pd.to_datetime(dt).to_pydatetime()
    if hasattr(item, "time"):
        t = item.time
        if t is not None:
            if hasattr(t, "to_pydatetime"):
                return t.to_pydatetime()
            if isinstance(t, datetime):
                return t
            return pd.to_datetime(f"{date_str} {t}").to_pydatetime()
    label = getattr(item, "time_label", None)
    if label is not None:
        return pd.to_datetime(f"{date_str} {label}").to_pydatetime()
    return pd.to_datetime(date_str).to_pydatetime()


def _fetch_day_trades(client, stock_code: str, date_str: str) -> list:
    """拉取指定交易日全部分笔（7709 历史成交明细 0x0fc6）。"""
    if hasattr(client, "get_history_trade_day"):
        page = client.get_history_trade_day(stock_code, date_str)
    else:
        page = client.get_trades_all(stock_code, date_str)
    return _page_ticks(page)


def fetch_trades(
    stock_code: str,
    trading_days: int,
    end_date: datetime | None = None,
) -> pd.DataFrame:
    """从今天往前倒序获取最近 trading_days 个有数据的分笔交易日。"""
    if TdxClient is None:
        raise RuntimeError("未安装 eltdx，无法拉取通达信分笔数据。")

    end = (end_date or datetime.now()).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    rows: list[dict] = []
    collected = 0
    current = end
    lookback_limit = end - timedelta(days=max(trading_days * 3, 120))

    with TdxClient() as client:
        while collected < trading_days and current >= lookback_limit:
            if current.weekday() >= 5:
                current -= timedelta(days=1)
                continue

            date_str = current.strftime("%Y-%m-%d")
            try:
                ticks = _fetch_day_trades(client, stock_code, date_str)
                if not ticks:
                    current -= timedelta(days=1)
                    continue

                for item in ticks:
                    dt = _tick_datetime(item, date_str)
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
            except Exception:
                pass

            current -= timedelta(days=1)

    if not rows:
        raise RuntimeError(
            "未获取到任何分笔数据，请检查网络、股票代码或 eltdx 服务。"
        )

    df = pd.DataFrame(rows)
    df["datetime"] = pd.to_datetime(df["datetime"])
    return df.sort_values("datetime").reset_index(drop=True)


def calc_price_step(prices: pd.Series) -> float:
    """根据全局价格区间自动计算价位步长。"""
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


def split_volume(side: str, volume_lots: float) -> tuple[float, float]:
    """按方向拆分手数；中性各半。"""
    if side == "buy":
        return volume_lots, 0.0
    if side == "sell":
        return 0.0, volume_lots
    half = volume_lots / 2
    return half, half


def trade_amount(price: float, volume_lots: float) -> float:
    """成交金额（元）= 价格 × 手数 × 每股手数。"""
    return float(price) * float(volume_lots) * LOT_SIZE


def split_trade(
    side: str, price: float, volume_lots: float
) -> tuple[float, float, float, float]:
    """返回 (买手, 卖手, 买入金额, 卖出金额)。"""
    buy_lots, sell_lots = split_volume(side, volume_lots)
    return (
        buy_lots,
        sell_lots,
        trade_amount(price, buy_lots),
        trade_amount(price, sell_lots),
    )


def _split_volume(side: str, volume: float) -> tuple[float, float]:
    """兼容旧调用。"""
    return split_volume(side, volume)


INTRADAY_BAR_MINUTES = 5


def build_intraday_5m_bars(day_df: pd.DataFrame) -> list[dict]:
    """将单日分笔按 5 分钟切分；价位按成交价（分）聚合，不用日线步长。"""
    if day_df.empty:
        return []

    day_df = day_df.copy()
    day_df["bar_time"] = day_df["datetime"].dt.floor(f"{INTRADAY_BAR_MINUTES}min")
    trade_date = str(day_df["date"].iloc[0])
    bars: list[dict] = []

    for bar_time, grp in day_df.groupby("bar_time", sort=True):
        fp = build_footprint_raw_price(grp)
        if not fp["buckets"]:
            continue
        fp["date"] = trade_date
        fp["label"] = pd.Timestamp(bar_time).strftime("%H:%M")
        bars.append(fp)

    cvd = 0
    net_cvd = 0
    for bar in bars:
        cvd += bar["delta"]
        bar["cvd"] = cvd
        net_cvd += bar["net_flow"]
        bar["net_cvd"] = net_cvd
    return bars


def build_footprint_raw_price(day_df: pd.DataFrame) -> dict:
    """按实际成交价（保留 2 位小数）聚合，供 5 分钟足迹使用。"""
    day_df = day_df.copy()
    day_df["price_bucket"] = day_df["price"].round(2)
    return _build_footprint_buckets(day_df, "price_bucket")


def build_day_footprint(day_df: pd.DataFrame, price_step: float) -> dict:
    """构建单日按价位步长聚合的 Bid/Ask 分布。"""
    day_df = day_df.copy()
    day_df["price_bucket"] = (
        np.floor(day_df["price"] / price_step) * price_step
    ).round(4)
    return _build_footprint_buckets(day_df, "price_bucket")


def _build_footprint_buckets(day_df: pd.DataFrame, bucket_col: str) -> dict:
    """按价位聚合：Delta=买卖手数差，net_flow=买卖金额差（元）。"""
    buckets: list[dict] = []
    for price, bgrp in day_df.groupby(bucket_col, sort=True):
        buy_vol = 0.0
        sell_vol = 0.0
        buy_amt = 0.0
        sell_amt = 0.0
        vol_sum = 0.0
        vwap_sum = 0.0
        for _, row in bgrp.iterrows():
            px = float(row["price"])
            v = float(row["volume"])
            vol_sum += v
            vwap_sum += px * v
            b_lots, s_lots, b_amt, s_amt = split_trade(row["side"], px, v)
            buy_vol += b_lots
            sell_vol += s_lots
            buy_amt += b_amt
            sell_amt += s_amt
        buy_vol = int(buy_vol)
        sell_vol = int(sell_vol)
        if buy_vol == 0 and sell_vol == 0:
            continue
        avg_price = (
            round(vwap_sum / vol_sum, 4) if vol_sum else round(float(price), 4)
        )
        buckets.append(
            {
                "price": round(float(price), 4),
                "avg_price": avg_price,
                "volume": int(vol_sum),
                "sell": sell_vol,
                "buy": buy_vol,
                "buy_amount": int(round(buy_amt)),
                "sell_amount": int(round(sell_amt)),
                "delta": buy_vol - sell_vol,
                "net_flow": int(round(buy_amt - sell_amt)),
            }
        )

    buy_total = 0.0
    sell_total = 0.0
    buy_amount = 0.0
    sell_amount = 0.0
    for _, row in day_df.iterrows():
        px = float(row["price"])
        v = float(row["volume"])
        b_lots, s_lots, b_amt, s_amt = split_trade(row["side"], px, v)
        buy_total += b_lots
        sell_total += s_lots
        buy_amount += b_amt
        sell_amount += s_amt
    buy_total = int(buy_total)
    sell_total = int(sell_total)
    return {
        "date": day_df["date"].iloc[0],
        "buckets": buckets,
        "volume": int(day_df["volume"].sum()),
        "buy_volume": buy_total,
        "sell_volume": sell_total,
        "buy_amount": int(round(buy_amount)),
        "sell_amount": int(round(sell_amount)),
        "delta": buy_total - sell_total,
        "net_flow": int(round(buy_amount - sell_amount)),
        "open": float(day_df.iloc[0]["price"]),
        "close": float(day_df.iloc[-1]["price"]),
        "high": float(day_df["price"].max()),
        "low": float(day_df["price"].min()),
    }


def build_payload(df: pd.DataFrame, stock_code: str, stock_name: str | None = None) -> dict:
    """汇总近 N 日数据，生成前端 JSON。"""
    price_step = calc_price_step(df["price"])
    days: list[dict] = []

    for _, day_df in df.groupby("date", sort=True):
        days.append(build_day_footprint(day_df, price_step))

    cvd = 0
    net_cvd = 0
    for day in days:
        cvd += day["delta"]
        day["cvd"] = cvd
        net_cvd += day["net_flow"]
        day["net_cvd"] = net_cvd

    p_low = min(d["low"] for d in days)
    p_high = max(d["high"] for d in days)

    last_date = days[-1]["date"]
    last_df = df[df["date"] == last_date]
    intraday_5m = build_intraday_5m_bars(last_df)

    return {
        "stock": stock_code,
        "name": stock_name or stock_code,
        "price_step": price_step,
        "price_min": p_low,
        "price_max": p_high,
        "date_from": days[0]["date"],
        "date_to": days[-1]["date"],
        "days": days,
        "intraday_5m": intraday_5m,
        "intraday_bar_minutes": INTRADAY_BAR_MINUTES,
        "lot_size": LOT_SIZE,
    }


def build_footprint_payload(
    stock_code: str,
    trading_days: int = 30,
    end_date: datetime | None = None,
    stock_name: str | None = None,
) -> dict:
    """拉取分笔并构建完整足迹 payload。"""
    code = stock_code.strip()
    days = max(1, min(int(trading_days), 120))
    df = fetch_trades(code, days, end_date=end_date)
    return build_payload(df, code, stock_name=stock_name)
