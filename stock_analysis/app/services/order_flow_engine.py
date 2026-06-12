"""
逐笔订单流引擎：1 分钟 K 线 + 价位足迹 + Delta/CVD（手）+ 净流入（元）。
分笔 volume 为手（1手=100股）。
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pandas as pd

from .footprint_data import normalize_side, split_trade

MAX_BUFFER_SIZE = 50000
BAR_MINUTES = 1


def make_tick_uid(
    time_val,
    price: float,
    volume: int,
    side: str,
    order_count: int = 0,
) -> tuple:
    return (str(time_val), float(price), int(volume), str(side), int(order_count))


@dataclass
class FootprintBucket:
    price: float
    buy: float = 0.0
    sell: float = 0.0
    buy_amount: float = 0.0
    sell_amount: float = 0.0
    big_buy: float = 0.0
    big_sell: float = 0.0

    def add(self, side: str, volume: float, price: float, is_big: bool) -> None:
        b_lots, s_lots, b_amt, s_amt = split_trade(side, price, volume)
        self.buy += b_lots
        self.sell += s_lots
        self.buy_amount += b_amt
        self.sell_amount += s_amt
        if is_big:
            if side == "buy":
                self.big_buy += volume
            elif side == "sell":
                self.big_sell += volume

    def to_dict(self) -> dict:
        buy_i = int(self.buy)
        sell_i = int(self.sell)
        return {
            "price": round(self.price, 4),
            "buy": buy_i,
            "sell": sell_i,
            "delta": buy_i - sell_i,
            "net_flow": int(round(self.buy_amount - self.sell_amount)),
            "big_buy": int(self.big_buy),
            "big_sell": int(self.big_sell),
        }


@dataclass
class MinuteBar:
    bar_time: datetime
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    close: float = 0.0
    volume: float = 0.0
    buy_volume: float = 0.0
    sell_volume: float = 0.0
    buy_amount: float = 0.0
    sell_amount: float = 0.0
    delta: float = 0.0
    cum_delta: float = 0.0
    net_flow: float = 0.0
    cum_net_flow: float = 0.0
    buckets: dict[float, FootprintBucket] = field(default_factory=dict)
    big_order_count: int = 0

    def touch_price(self, price: float) -> None:
        if self.volume <= 0:
            self.open = self.high = self.low = self.close = price
            return
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.close = price

    def add_tick(self, price: float, volume: float, side: str, is_big: bool) -> None:
        self.touch_price(price)
        self.volume += volume
        b_lots, s_lots, b_amt, s_amt = split_trade(side, price, volume)
        self.buy_volume += b_lots
        self.sell_volume += s_lots
        self.buy_amount += b_amt
        self.sell_amount += s_amt
        self.delta = self.buy_volume - self.sell_volume
        self.net_flow = self.buy_amount - self.sell_amount

        price_key = round(price, 2)
        if price_key not in self.buckets:
            self.buckets[price_key] = FootprintBucket(price=price_key)
        self.buckets[price_key].add(side, volume, price, is_big)
        if is_big:
            self.big_order_count += 1

    def to_dict(self) -> dict:
        bucket_list = sorted(
            (b.to_dict() for b in self.buckets.values()),
            key=lambda x: x["price"],
        )
        return {
            "time": self.bar_time.strftime("%H:%M"),
            "ts": int(self.bar_time.timestamp() * 1000),
            "open": round(self.open, 4),
            "high": round(self.high, 4),
            "low": round(self.low, 4),
            "close": round(self.close, 4),
            "volume": int(self.volume),
            "buy_volume": int(self.buy_volume),
            "sell_volume": int(self.sell_volume),
            "delta": int(self.delta),
            "cum_delta": int(self.cum_delta),
            "net_flow": int(round(self.net_flow)),
            "cum_net_flow": int(round(self.cum_net_flow)),
            "big_order_count": self.big_order_count,
            "buckets": bucket_list,
        }


class OrderFlowEngine:
    """逐笔缓冲 + 1 分钟 K 线 / 足迹 / Delta 聚合。"""

    def __init__(self, stock_code: str, big_order_threshold: int = 100):
        self.stock_code = stock_code.strip()
        self.big_order_threshold = max(1, int(big_order_threshold))
        self.tick_buffer: deque = deque(maxlen=MAX_BUFFER_SIZE)
        self.bars: list[MinuteBar] = []
        self._bar_index: dict[datetime, int] = {}
        self.total_buy_volume = 0.0
        self.total_sell_volume = 0.0
        self.total_buy_amount = 0.0
        self.total_sell_amount = 0.0
        self.start_price: float | None = None
        self.tick_count = 0

    def _bar_key(self, dt: datetime) -> datetime:
        return dt.replace(second=0, microsecond=0)

    def _get_or_create_bar(self, dt: datetime) -> MinuteBar:
        key = self._bar_key(dt)
        if key in self._bar_index:
            return self.bars[self._bar_index[key]]
        bar = MinuteBar(bar_time=key)
        self._bar_index[key] = len(self.bars)
        self.bars.append(bar)
        return bar

    def _recalc_cum_delta(self) -> None:
        running_vol = 0.0
        running_amt = 0.0
        for bar in self.bars:
            running_vol += bar.delta
            bar.cum_delta = running_vol
            running_amt += bar.net_flow
            bar.cum_net_flow = running_amt

    def add_tick(self, tick: dict) -> bool:
        """添加一笔成交；返回是否为新 tick。"""
        self.tick_buffer.append(tick)
        self.tick_count += 1

        price = float(tick["price"])
        volume = float(tick["volume"])
        side = tick.get("side") or "neutral"
        dt = tick["datetime"]
        if not isinstance(dt, datetime):
            dt = pd.to_datetime(dt).to_pydatetime()

        if self.start_price is None:
            self.start_price = price

        is_big = volume >= self.big_order_threshold

        b_lots, s_lots, b_amt, s_amt = split_trade(side, price, volume)
        self.total_buy_volume += b_lots
        self.total_sell_volume += s_lots
        self.total_buy_amount += b_amt
        self.total_sell_amount += s_amt

        bar = self._get_or_create_bar(dt)
        bar.add_tick(price, volume, side, is_big)
        self._recalc_cum_delta()
        return True

    def build_snapshot(self, max_bars: int = 300) -> dict[str, Any]:
        """生成 WebSocket 推送用的 JSON 快照。"""
        bars = self.bars[-max_bars:] if max_bars else self.bars
        latest_price = bars[-1].close if bars else (self.start_price or 0)
        total_delta = int(self.total_buy_volume - self.total_sell_volume)
        total_net_flow = int(round(self.total_buy_amount - self.total_sell_amount))

        prices = []
        for bar in bars:
            for b in bar.buckets.values():
                prices.append(b.price)
        price_min = min(prices) if prices else latest_price
        price_max = max(prices) if prices else latest_price
        if price_max <= price_min:
            price_max = price_min + 0.01

        return {
            "stock": self.stock_code,
            "big_threshold": self.big_order_threshold,
            "bar_minutes": BAR_MINUTES,
            "tick_count": self.tick_count,
            "latest_price": round(float(latest_price), 4),
            "total_buy_volume": int(self.total_buy_volume),
            "total_sell_volume": int(self.total_sell_volume),
            "total_delta": total_delta,
            "total_net_flow": total_net_flow,
            "start_price": self.start_price,
            "price_min": round(price_min, 4),
            "price_max": round(price_max, 4),
            "bars": [b.to_dict() for b in bars],
            "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }


def trade_item_to_tick(item) -> dict:
    """通达信分笔对象 -> 引擎 tick 字典。"""
    t = item.time
    if hasattr(t, "to_pydatetime"):
        dt = t.to_pydatetime()
    elif isinstance(t, datetime):
        dt = t
    else:
        dt = pd.to_datetime(t).to_pydatetime()

    return {
        "time": item.time,
        "datetime": dt,
        "price": float(item.price),
        "volume": float(item.volume),
        "status": getattr(item, "status", None),
        "side": normalize_side(item.side),
        "order_count": int(getattr(item, "order_count", 0) or 0),
    }
