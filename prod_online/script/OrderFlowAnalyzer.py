import time
from collections import deque
from datetime import datetime
import json
import pandas as pd
import numpy as np
from datetime import timedelta
from eltdx import TdxClient
import sys
import os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../")))
from prod_online.config.feishu_utils import FeishuUtils
# =========================
# 配置
# =========================

CODE = "sh603738"
NAME= ''
BIG_ORDER_THRESHOLD = 100      # 大单阈值
WINDOW_SECONDS = 30            # 滑动窗口秒数
SLEEP_SECONDS = 1
ALERT_DELTA_THRESHOLD=1500
ALERT_COOLDOWN_SECONDS=1
MAX_BUFFER_SIZE = 50000

CODE=input("请输入股票代码：")
NAME=input("请输入股票名称：")
BIG_ORDER_THRESHOLD=int(input("请输入大单阈值："))
ALERT_DELTA_THRESHOLD=int(input("请输入异动阈值："))




# 飞书配置
FEISHU_APP_ID = 'cli_a9256b2aef7a5cd4'
FEISHU_APP_SECRET = 't22QBXS6MVqsXC41GoCDvbxin0tpXyL3'
FEISHU_CHAT_ID = 'oc_cd642a7fec1dcd847e91b2e1775809d2'




# =========================
# eltdx 分笔兼容（新版 TradePage.ticks / TradeTick.trade_datetime）
# =========================

def page_ticks(page):
    """TradePage 成交列表：新版 ticks，旧版 items。"""
    ticks = getattr(page, "ticks", None)
    if ticks is not None:
        return list(ticks)
    return list(getattr(page, "items", None) or [])


def fetch_history_trades_all(client, code, trade_date):
    """单日全部分笔：eltdx 3.x 用 trades.all_history，旧版用 get_trades_all。"""
    trades = getattr(client, "trades", None)
    if trades is not None and hasattr(trades, "all_history"):
        return trades.all_history(code, trade_date)
    if hasattr(client, "get_history_trade_day"):
        return client.get_history_trade_day(code, trade_date)
    return client.get_trades_all(code, trade_date)


def fetch_today_trades_all(client, code):
    """当日全部分笔：eltdx 3.x 用 trades.all_today，旧版用 get_trades_all。"""
    trades = getattr(client, "trades", None)
    if trades is not None and hasattr(trades, "all_today"):
        return trades.all_today(code)
    return client.get_trades_all(code)


def fetch_today_trades(client, code, start=0, count=600):
    """当日分页分笔：eltdx 3.x 用 trades.today，旧版用 get_trades。"""
    trades = getattr(client, "trades", None)
    if trades is not None and hasattr(trades, "today"):
        return trades.today(code, start=start, count=count)
    return client.get_trades(code, start=start, count=count)


def ticks_chronological(items):
    """统一为时间正序。旧版 get_trades 常为倒序，新版 today 页内已是正序。"""
    items = list(items)
    if len(items) < 2:
        return items
    first = str(tick_time(items[0]))
    last = str(tick_time(items[-1]))
    if first > last:
        items.reverse()
    return items


def tick_time(item):
    """分笔时间：优先 trade_datetime，兼容旧版 time / time_label。"""
    dt = getattr(item, "trade_datetime", None)
    if dt is not None:
        return dt
    if hasattr(item, "time"):
        t = item.time
        if t is not None:
            return t
    return getattr(item, "time_label", None)


def tick_to_dict(item, recv_time=None) -> dict:
    """TradeTick -> 引擎 tick 字典。

    通达信分笔只有分钟精度。实时新增成交用接收时间做滑动窗口时钟；
    初始化成交先保留交易所分钟时间，随后再铺到该分钟内。
    """
    t = tick_time(item)
    exchange_dt = pd.to_datetime(t)
    event_time = pd.Timestamp(recv_time) if recv_time is not None else exchange_dt
    return {
        "time": t,
        "datetime": event_time,
        "exchange_datetime": exchange_dt,
        "price": float(item.price),
        "volume": float(item.volume),
        "status": getattr(item, "status", getattr(item, "status_raw", None)),
        "side": item.side,
        "order_count": int(getattr(item, "order_count", 0) or 0),
    }


def assign_init_event_times(tick_dicts, now=None):
    """把同一分钟内的初始化成交均匀铺开，得到近似秒级时间。"""
    if not tick_dicts:
        return tick_dicts

    now_ts = pd.Timestamp(now or datetime.now())
    result = []
    i = 0
    n = len(tick_dicts)
    while i < n:
        minute_ts = pd.Timestamp(
            tick_dicts[i]["exchange_datetime"]
        ).floor("min")
        j = i + 1
        while j < n and pd.Timestamp(
            tick_dicts[j]["exchange_datetime"]
        ).floor("min") == minute_ts:
            j += 1

        group = tick_dicts[i:j]
        start = minute_ts
        end = minute_ts + pd.Timedelta(minutes=1)
        if end > now_ts:
            end = now_ts
        span = max((end - start).total_seconds(), 0.001)
        count = len(group)
        for k, tick in enumerate(group):
            event_time = start + pd.Timedelta(
                seconds=span * (k + 0.5) / count
            )
            if event_time > now_ts:
                event_time = now_ts
            new_tick = dict(tick)
            new_tick["datetime"] = event_time
            result.append(new_tick)
        i = j
    return result


def slice_sliding_window(df, now=None, window_seconds=WINDOW_SECONDS):
    """按当前时刻截取最近 window_seconds 秒的滑动窗口。"""
    if df.empty:
        return df
    now_ts = pd.Timestamp(now or datetime.now())
    start_ts = now_ts - pd.Timedelta(seconds=window_seconds)
    return df[
        (df["datetime"] > start_ts)
        & (df["datetime"] <= now_ts)
    ].copy()


# =========================
# 获取最近7个交易日
# =========================

def get_recent_trade_dates():
    today = datetime.now()
    dates = []
    current = today
    while len(dates) < 7:
        current -= timedelta(days=1)
        # 跳过周末
        if current.weekday() >= 5:
            continue
        dates.append(
            current.strftime("%Y-%m-%d")
        )
    return dates

# =========================
# 读取单日历史逐笔
# =========================
def get_history_ticks(
    client,
    code,
    trade_date
):
    page = fetch_history_trades_all(client, code, trade_date)
    return page_ticks(page)

# =========================
# 构建分钟累计Delta
# =========================
def build_intraday_curve(items):
    rows = []
    cumulative_delta = 0
    cumulative_volume = 0
    for item in items:
        side = item.side
        volume = item.volume
        if side == "buy":
            cumulative_delta += volume
        elif side == "sell":
            cumulative_delta -= volume
        cumulative_volume += volume
        t = tick_time(item)
        if isinstance(t, datetime):
            minute_key = t.strftime("%H:%M")
        elif isinstance(t, str):
            minute_key = t[:5]
        else:
            minute_key = pd.to_datetime(t).strftime("%H:%M")
        rows.append({
            "time": minute_key,
            "delta": cumulative_delta,
            "volume": cumulative_volume
        })
    df = pd.DataFrame(rows)
    if df.empty:
        return pd.DataFrame()
    # 每分钟最后值
    minute_df = (
        df.groupby("time")
        .last()
        .reset_index()
    )
    return minute_df
# =========================
# 构建7日历史基准
# =========================
def build_history_baseline(
    curves
):
    merged = None
    for idx, curve in enumerate(curves):
        curve = curve.rename(
            columns={
                "delta": f"delta_{idx}",
                "volume": f"volume_{idx}"
            }
        )
        if merged is None:
            merged = curve
        else:
            merged = merged.merge(
                curve,
                on="time",
                how="outer"
            )
    delta_cols = [
        c for c in merged.columns
        if "delta_" in c
    ]
    volume_cols = [
        c for c in merged.columns
        if "volume_" in c
    ]
    merged["avg_delta"] = (
        merged[delta_cols]
        .mean(axis=1)
    )
    merged["avg_volume"] = (
        merged[volume_cols]
        .mean(axis=1)
    )
    baseline = {}
    for _, row in merged.iterrows():
        baseline[row["time"]] = {
            "avg_delta":
                row["avg_delta"],
            "avg_volume":
                row["avg_volume"]
        }
    return baseline
# =========================
# 订单流分析类
# =========================

class OrderFlowAnalyzer:

    def __init__(self):

        self.tick_buffer = deque(
            maxlen=MAX_BUFFER_SIZE
        )
        # 历史基准
        self.history_baseline = {}
        self.last_trade_time = None
        self.last_alert_time = None
        # =========================
        # 全局累计统计
        # =========================

        self.total_buy_volume = 0
        self.total_sell_volume = 0

        self.total_big_buy_volume = 0
        self.total_big_sell_volume = 0

        # 价格行为成交量：承接 / 进攻 / 砸盘
        self.total_absorption_volume = 0
        self.total_attack_volume = 0
        self.total_dump_volume = 0
        self.last_tick_price = None

        self.start_price = None
    


    # =========================
    # 添加tick
    # =========================
    
    def _classify_price_action_volume(
        self,
        price,
        prev_price,
        volume
    ):
        """按成交价相对上一笔价格归类成交量。"""
        if prev_price is None:
            return
        if price == prev_price:
            self.total_absorption_volume += volume
        elif price > prev_price:
            self.total_attack_volume += volume
        else:
            self.total_dump_volume += volume

    def add_tick(self, tick):

        self.tick_buffer.append(tick)

        # 初始化起始价格
        if self.start_price is None:
            self.start_price = tick["price"]

        # 承接 / 进攻 / 砸盘成交量（与主动买卖方向无关，仅看价格变化）
        self._classify_price_action_volume(
            tick["price"],
            self.last_tick_price,
            tick["volume"]
        )
        self.last_tick_price = tick["price"]

        # 累计主动买卖量
        if tick["side"] == "buy":

            self.total_buy_volume += tick["volume"]

            # 大单统计
            if tick["volume"] >= BIG_ORDER_THRESHOLD:
                self.total_big_buy_volume += tick["volume"]

        elif tick["side"] == "sell":

            self.total_sell_volume += tick["volume"]

            # 大单统计
            if tick["volume"] >= BIG_ORDER_THRESHOLD:
                self.total_big_sell_volume += tick["volume"]
    # =========================
    # Delta相对强度
    # =========================

    def calc_relative_strength(

        self,

        current_delta,

        baseline_delta
    ):

        if baseline_delta == 0:
            return 0

        return round(

            current_delta
            / baseline_delta,

            2
        )

    # =========================
    # 异动检测
    # =========================

    def detect_alert(
        self,
        stats,
        score,
        latest_price
    ):

        delta = stats["delta"]

        buy_ratio = stats["buy_ratio"]

        now = time.time()

        # =========================
        # 冷却时间
        # =========================

        if self.last_alert_time is not None:

            if (
                now - self.last_alert_time
                < ALERT_COOLDOWN_SECONDS
            ):

                return

        # =========================
        # 攻击异动
        # =========================

        if (

            delta >= ALERT_DELTA_THRESHOLD

            # and

            # buy_ratio >= ALERT_BUY_RATIO

            # and

            # score >= ALERT_SCORE_THRESHOLD
        ):

            msg ={"text": f"""
🚀 股票异动提醒 股票: {CODE}-{NAME}
时间: {datetime.now()}
最新价: {latest_price}
30秒Delta: {delta}
主动买占比: {buy_ratio}
订单流评分: {score}
状态:主力攻击增强
            """}

            # print(msg)
            fs_client = FeishuUtils(FEISHU_APP_ID, FEISHU_APP_SECRET)
            fs_client.set_message_for_text('chat_id', FEISHU_CHAT_ID, json.dumps(msg))

            self.last_alert_time = now

    # =========================
    # 转DataFrame
    # =========================

    def to_df(self):

        if not self.tick_buffer:
            return pd.DataFrame()

        df = pd.DataFrame(self.tick_buffer)

        # 时间排序（非常重要）
        df = df.sort_values("datetime")

        return df

    # =========================
    # 基础统计（窗口内）
    # =========================

    def basic_stats(self, df):

        buy_df = df[df["side"] == "buy"]
        sell_df = df[df["side"] == "sell"]

        buy_volume = buy_df["volume"].sum()
        sell_volume = sell_df["volume"].sum()

        total_volume = buy_volume + sell_volume

        delta = buy_volume - sell_volume

        buy_ratio = 0

        if total_volume > 0:
            buy_ratio = buy_volume / total_volume

        return {
            "buy_volume": buy_volume,
            "sell_volume": sell_volume,
            "delta": delta,
            "buy_ratio": round(buy_ratio, 4)
        }

    # =========================
    # 承接 / 进攻 / 砸盘成交量（窗口内）
    # =========================

    def calc_price_action_stats(self, df):

        absorption_volume = 0
        attack_volume = 0
        dump_volume = 0

        if df.empty:
            return {
                "absorption_volume": 0,
                "attack_volume": 0,
                "dump_volume": 0,
            }

        sorted_df = df.sort_values("datetime")
        prev_price = None

        for _, row in sorted_df.iterrows():
            price = row["price"]
            volume = row["volume"]
            if prev_price is not None:
                if price == prev_price:
                    absorption_volume += volume
                elif price > prev_price:
                    attack_volume += volume
                else:
                    dump_volume += volume
            prev_price = price

        return {
            "absorption_volume": absorption_volume,
            "attack_volume": attack_volume,
            "dump_volume": dump_volume,
        }

    # =========================
    # 全局累计统计
    # =========================

    def total_stats(self, latest_price):

        total_delta = (
            self.total_buy_volume
            - self.total_sell_volume
        )

        total_volume = (
            self.total_buy_volume
            + self.total_sell_volume
        )

        buy_ratio = 0

        if total_volume > 0:
            buy_ratio = (
                self.total_buy_volume / total_volume
            )

        # 大单Delta
        big_delta = (
            self.total_big_buy_volume
            - self.total_big_sell_volume
        )

        # 价格变化
        price_change = 0

        if self.start_price is not None:
            price_change = latest_price - self.start_price

        return {
            "total_buy_volume": self.total_buy_volume,
            "total_sell_volume": self.total_sell_volume,
            "total_delta": total_delta,
            "total_buy_ratio": round(buy_ratio, 4),

            "big_buy_volume": self.total_big_buy_volume,
            "big_sell_volume": self.total_big_sell_volume,
            "big_delta": big_delta,

            "start_price": self.start_price,
            "price_change": round(price_change, 4),

            "absorption_volume": self.total_absorption_volume,
            "attack_volume": self.total_attack_volume,
            "dump_volume": self.total_dump_volume,
        }
    # =========================
    # Delta ZScore
    # =========================

    def calc_delta_zscore(self, df):

        if len(df) < 20:
            return 0

        # 构建滚动Delta序列
        deltas = []

        chunk_size = 10

        for i in range(0, len(df), chunk_size):

            chunk = df.iloc[i:i + chunk_size]

            if chunk.empty:
                continue

            stats = self.basic_stats(chunk)

            deltas.append(stats["delta"])

        if len(deltas) < 5:
            return 0

        current_delta = deltas[-1]

        mean_delta = np.mean(deltas[:-1])

        std_delta = np.std(deltas[:-1])

        if std_delta == 0:
            return 0

        zscore = (
            current_delta - mean_delta
        ) / std_delta

        return round(zscore, 2)
    # =========================
    # VWAP
    # =========================

    def calc_vwap(self, df):

        total_amount = (
            df["price"] * df["volume"]
        ).sum()

        total_volume = df["volume"].sum()

        if total_volume == 0:
            return 0

        return round(
            total_amount / total_volume,
            4
        )

    # =========================
    # 大单检测
    # =========================

    def detect_big_orders(self, df):

        big_df = df[
            df["volume"] >= BIG_ORDER_THRESHOLD
        ]

        if big_df.empty:
            return []

        result = []

        for _, row in big_df.iterrows():

            result.append({
                "time": row["time"],
                "price": row["price"],
                "volume": row["volume"],
                "side": row["side"]
            })

        return result

    # =========================
    # 连续攻击波
    # =========================

    def detect_aggressive_wave(self, df):

        sides = df["side"].tolist()

        max_buy_streak = 0
        max_sell_streak = 0

        current_buy = 0
        current_sell = 0

        for side in sides:

            if side == "buy":

                current_buy += 1
                current_sell = 0

            elif side == "sell":

                current_sell += 1
                current_buy = 0

            else:

                current_buy = 0
                current_sell = 0

            max_buy_streak = max(
                max_buy_streak,
                current_buy
            )

            max_sell_streak = max(
                max_sell_streak,
                current_sell
            )

        return {
            "max_buy_streak": max_buy_streak,
            "max_sell_streak": max_sell_streak
        }

    # =========================
    # 吸收分析
    # =========================

    def detect_absorption(self, df):

        if len(df) < 20:
            return "数据不足"

        stats = self.basic_stats(df)

        first_price = df.iloc[0]["price"]
        last_price = df.iloc[-1]["price"]

        price_change = (
            last_price - first_price
        )

        delta = stats["delta"]

        # 卖压吸收
        if delta < 0 and price_change >= 0:
            return "卖压吸收（承接强）"

        # 买压吸收
        if delta > 0 and price_change <= 0:
            return "买压吸收（可能出货）"

        return "正常"
    # =========================
    # Delta Efficiency
    # =========================

    def calc_delta_efficiency(self, df):

        if len(df) < 2:
            return 0

        stats = self.basic_stats(df)

        delta = abs(stats["delta"])

        if delta == 0:
            return 0

        first_price = df.iloc[0]["price"]

        last_price = df.iloc[-1]["price"]

        price_change = abs(
            last_price - first_price
        )

        efficiency = (
            price_change / delta
        )

        return round(efficiency, 6)
        # =========================
    # Delta Momentum
    # =========================

    def calc_delta_momentum(self, df):

        if len(df) < 20:
            return 0

        chunk_size = 10

        deltas = []

        for i in range(0, len(df), chunk_size):

            chunk = df.iloc[i:i + chunk_size]

            if chunk.empty:
                continue

            stats = self.basic_stats(chunk)

            deltas.append(stats["delta"])

        if len(deltas) < 2:
            return 0

        momentum = (
            deltas[-1]
            - deltas[-2]
        )

        return round(momentum, 2)
    # =========================
    # 微观结构评分
    # =========================

    def calc_score(self, df):

        stats = self.basic_stats(df)

        wave = self.detect_aggressive_wave(df)

        score = 50

        # Delta加分
        score += stats["delta"] * 0.02

        # 主动买占比
        score += (
            stats["buy_ratio"] - 0.5
        ) * 100

        # 连续buy
        score += (
            wave["max_buy_streak"] * 2
        )

        # 连续sell
        score -= (
            wave["max_sell_streak"] * 2
        )

        score = max(0, min(100, score))

        return round(score, 2)

    # =========================
    # 输出分析结果
    # =========================

    def analyze(self):

        df = self.to_df()

        if df.empty:
            return

        # 最新价格
        latest_price = df.iloc[-1]["price"]

        # =========================
        # 30秒滑动窗口：以当前时刻为右端，每秒向前滑动
        # =========================

        now_ts = pd.Timestamp.now()
        window_start = now_ts - pd.Timedelta(seconds=WINDOW_SECONDS)
        window_df = slice_sliding_window(
            df,
            now=now_ts,
            window_seconds=WINDOW_SECONDS
        )

        # =========================
        # 窗口统计
        # =========================

        stats = self.basic_stats(window_df)
        price_action_stats = self.calc_price_action_stats(window_df)

        vwap = self.calc_vwap(window_df)

        wave = self.detect_aggressive_wave(
            window_df
        )

        absorption = self.detect_absorption(
            window_df
        )

        score = self.calc_score(window_df)

        delta_zscore = self.calc_delta_zscore(window_df)
        delta_efficiency = self.calc_delta_efficiency(window_df)
        delta_momentum = self.calc_delta_momentum(window_df)
        current_minute = now_ts.strftime(
            "%H:%M"
        )
        today_delta = (
            self.total_buy_volume
            - self.total_sell_volume
        )
        today_volume = (
            self.total_buy_volume
            + self.total_sell_volume
        )
        baseline = self.history_baseline.get(
            current_minute,
            {}
        )
        avg_delta = baseline.get(
            "avg_delta",
            0
        )

        avg_volume = baseline.get(
            "avg_volume",
            0
        )
        delta_rs = self.calc_relative_strength(
            today_delta,
            avg_delta
        )

        volume_rs = self.calc_relative_strength(
            today_volume,
            avg_volume
        )



        # =========================
        # 异动检测
        # =========================

        self.detect_alert(

            stats,

            score,

            latest_price
        )
        # =========================
        # 全局统计
        # =========================

        total_stats = self.total_stats(
            latest_price
        )

        # =========================
        # 输出
        # =========================

        print("\n" + "=" * 70)

        print(f"时间: {datetime.now()}")

        print(f"最新价: {latest_price}")

        print(f"VWAP(30s): {vwap}")

        # =========================
        # 30秒滑动窗口
        # =========================

        print("\n===== 30秒滑动窗口 =====")
        print(
            f"窗口区间: "
            f"{window_start.strftime('%H:%M:%S')} ~ "
            f"{now_ts.strftime('%H:%M:%S')}"
        )
        print(f"窗口成交笔数: {len(window_df)}")

        print(f"主动买量: {stats['buy_volume']}")

        print(f"主动卖量: {stats['sell_volume']}")
        print(
            f"承接成交量: "
            f"{price_action_stats['absorption_volume']}"
        )
        print(
            f"进攻成交量: "
            f"{price_action_stats['attack_volume']}"
        )
        print(
            f"砸盘成交量: "
            f"{price_action_stats['dump_volume']}"
        )
        print(f"Delta: {stats['delta']}")
        print(f"Delta ZScore: {delta_zscore}")
        print(
            f"Delta Efficiency: "
            f"{delta_efficiency}"
        )
        print(
            f"Delta Momentum: "
            f"{delta_momentum}"
        )
        print(f"主动买占比: {stats['buy_ratio']}")

        

        print(f"最大连续Buy: {wave['max_buy_streak']}")

        print(f"最大连续Sell: {wave['max_sell_streak']}")
        

        print(f"吸收分析: {absorption}")

        print(f"订单流评分: {score}")

        
        # =========================
        # 全局累计
        # =========================

        print("\n===== 全局累计 =====")

        print(
            f"累计主动买量: "
            f"{total_stats['total_buy_volume']}"
        )

        print(
            f"累计主动卖量: "
            f"{total_stats['total_sell_volume']}"
        )

        print(
            f"累计Delta: "
            f"{total_stats['total_delta']}"
        )

        print(
            f"累计主动买占比: "
            f"{total_stats['total_buy_ratio']}"
        )

        print(
            f"累计大单买量: "
            f"{total_stats['big_buy_volume']}"
        )

        print(
            f"累计大单卖量: "
            f"{total_stats['big_sell_volume']}"
        )
        print(
            f"累计大单Delta: "
            f"{total_stats['big_delta']}"
        )
        print(
            f"累计承接成交量: "
            f"{total_stats['absorption_volume']}"
        )
        print(
            f"累计进攻成交量: "
            f"{total_stats['attack_volume']}（{total_stats['total_buy_volume']-total_stats['attack_volume']}）"
        )
        print(
            f"累计砸盘成交量: "
            f"{total_stats['dump_volume']}（{total_stats['total_sell_volume']-total_stats['dump_volume']}）"
        )
    
        print(
            f"起始价格: "
            f"{total_stats['start_price']}"
        )

        print(
            f"累计涨跌: "
            f"{total_stats['price_change']}"
        )

        

        # =========================
        # 强信号
        # =========================

        if score >= 70:
            print("\n>>> 强攻击信号")

        if score <= 30:
            print("\n>>> 强卖压信号")
        print("\n===== 历史相对强度 =====")

        print(
            f"当前分钟: "
            f"{current_minute}"
        )

        print(
            f"今日累计Delta: "
            f"{today_delta}"
        )

        print(
            f"7日平均Delta: "
            f"{round(avg_delta, 2)}"
        )

        print(
            f"Delta Relative Strength: "
            f"{delta_rs}"
        )

        print(
            f"今日累计Volume: "
            f"{today_volume}"
        )

        print(
            f"7日平均Volume: "
            f"{round(avg_volume, 2)}"
        )

        print(
            f"Volume Relative Strength: "
            f"{volume_rs}"
        )
        # =========================
        # 大单检测
        # =========================

        big_orders = self.detect_big_orders(
            window_df
        )

        if big_orders:

            print("\n===== 最近大单 =====")

            for order in big_orders[-5:]:

                print(order)

        # =========================
        # 订单流推断
        # =========================

        print("\n===== 订单流推断 =====")

        total_delta = total_stats["total_delta"]
        price_change = total_stats["price_change"]
        print(f"{CODE}-{NAME}")
        if total_delta > 0 and price_change > 0:

            print("资金与价格共振上涨（主动性强）")

        elif total_delta > 0 and price_change <= 0:

            print("买盘强但价格不涨（疑似吸筹/出货）")

        elif total_delta < 0 and price_change >= 0:

            print("卖压大但价格抗跌（承接强）")

        elif total_delta < 0 and price_change < 0:

            print("资金与价格共振下跌（弱势）")

        else:

            print("中性")


# =========================
# 唯一ID
# =========================

def make_uid(item):

    return (

        str(tick_time(item)),

        float(item.price),

        int(item.volume),

        str(item.side),

        int(
            getattr(
                item,
                "order_count",
                0
            )
        )
    )


# =========================
# 主程序
# =========================
def main():
    analyzer = OrderFlowAnalyzer()
    
    # 1. 首先初始化客户端
    # 注意：必须先建立连接，才能获取数据
    with TdxClient() as client: 
        
        # 2. 加载7日历史基准 (现在 client 已经定义了)
        print("开始加载7日历史基准...")
        trade_dates = get_recent_trade_dates()
        curves = []
        for trade_date in trade_dates:
            print(f"读取历史: {trade_date}")
            # 修复点：此时 client 已经在作用域内
            items = get_history_ticks(client, CODE, trade_date) 
            curve = build_intraday_curve(items)
            if not curve.empty:
                curves.append(curve)
        
        baseline = build_history_baseline(curves)
        analyzer.history_baseline = baseline
        print("历史基准加载完成")

        # 3. 全量初始化 (使用同一个 client)
        print("初始化全量逐笔...")
        full_page = fetch_today_trades_all(client, CODE)
        full_items = page_ticks(full_page)
        print(f"全量数据条数: {len(full_items)}")

        seen = set()
        init_ticks = []
        for item in full_items:
            uid = make_uid(item)
            if uid in seen:
                continue
            seen.add(uid)
            init_ticks.append(tick_to_dict(item))
        for tick in assign_init_event_times(init_ticks):
            analyzer.add_tick(tick)
        print("全量初始化完成")
        analyzer.analyze()

        # 4. 增量实时循环：有无新成交都刷新滑动窗口
        while True:
            try:
                live_page = fetch_today_trades(client, CODE, start=0, count=600)
                items = ticks_chronological(page_ticks(live_page))
                new_count = 0
                recv_time = datetime.now()
                for item in items:
                    uid = make_uid(item)
                    if uid in seen:
                        continue
                    seen.add(uid)
                    analyzer.add_tick(
                        tick_to_dict(item, recv_time=recv_time)
                    )
                    new_count += 1

                if new_count > 0:
                    print(f"\n新增成交: {new_count}")
                analyzer.analyze()

                time.sleep(SLEEP_SECONDS)
            except Exception as e:
                print("异常:", e)
                time.sleep(2)
if __name__ == "__main__":

    main()