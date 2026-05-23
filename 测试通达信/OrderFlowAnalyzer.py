import time
from collections import deque
from datetime import datetime

import pandas as pd
import numpy as np

from eltdx import TdxClient


# =========================
# 配置
# =========================

CODE = "sh603283"

BIG_ORDER_THRESHOLD = 100      # 大单阈值
WINDOW_SECONDS = 30            # 滑动窗口秒数
SLEEP_SECONDS = 1


# =========================
# 订单流分析类
# =========================

class OrderFlowAnalyzer:

    def __init__(self):

        self.tick_buffer = deque(maxlen=5000)

        self.last_trade_time = None

    # =========================
    # 添加tick
    # =========================

    def add_tick(self, tick):

        self.tick_buffer.append(tick)

    # =========================
    # 转DataFrame
    # =========================

    def to_df(self):

        if not self.tick_buffer:
            return pd.DataFrame()

        df = pd.DataFrame(self.tick_buffer)

        return df

    # =========================
    # 基础统计
    # =========================

    def basic_stats(self, df):

        buy_df = df[df["side"] == "buy"]
        sell_df = df[df["side"] == "sell"]

        buy_volume = buy_df["volume"].sum()
        sell_volume = sell_df["volume"].sum()

        total_volume = df["volume"].sum()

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
    # VWAP
    # =========================

    def calc_vwap(self, df):

        total_amount = (df["price"] * df["volume"]).sum()

        total_volume = df["volume"].sum()

        if total_volume == 0:
            return 0

        return round(total_amount / total_volume, 4)

    # =========================
    # 大单检测
    # =========================

    def detect_big_orders(self, df):

        big_df = df[df["volume"] >= BIG_ORDER_THRESHOLD]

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

            max_buy_streak = max(max_buy_streak, current_buy)
            max_sell_streak = max(max_sell_streak, current_sell)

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

        price_change = last_price - first_price

        delta = stats["delta"]

        # 卖压吸收
        if delta < 0 and price_change >= 0:
            return "卖压吸收（承接强）"

        # 买压吸收
        if delta > 0 and price_change <= 0:
            return "买压吸收（可能出货）"

        return "正常"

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
        score += (stats["buy_ratio"] - 0.5) * 100

        # 连续buy
        score += wave["max_buy_streak"] * 2

        # 连续sell
        score -= wave["max_sell_streak"] * 2

        score = max(0, min(100, score))

        return round(score, 2)

    # =========================
    # 输出分析结果
    # =========================

    def analyze(self):

        df = self.to_df()

        if df.empty:
            return

        # 最近30秒
        latest_time = df.iloc[-1]["datetime"]

        df = df[
            (latest_time - df["datetime"]).dt.total_seconds()
            <= WINDOW_SECONDS
        ]

        stats = self.basic_stats(df)

        vwap = self.calc_vwap(df)

        wave = self.detect_aggressive_wave(df)

        absorption = self.detect_absorption(df)

        score = self.calc_score(df)

        latest_price = df.iloc[-1]["price"]

        print("\n" + "=" * 60)

        print(f"时间: {datetime.now()}")

        print(f"最新价: {latest_price}")

        print(f"VWAP: {vwap}")

        print(f"主动买量: {stats['buy_volume']}")

        print(f"主动卖量: {stats['sell_volume']}")

        print(f"Delta: {stats['delta']}")

        print(f"主动买占比: {stats['buy_ratio']}")

        print(f"最大连续Buy: {wave['max_buy_streak']}")

        print(f"最大连续Sell: {wave['max_sell_streak']}")

        print(f"吸收分析: {absorption}")

        print(f"订单流评分: {score}")

        # 强信号

        if score >= 70:
            print(">>> 强攻击信号")

        if score <= 30:
            print(">>> 强卖压信号")

        # 大单

        big_orders = self.detect_big_orders(df)

        if big_orders:

            print("\n大单检测:")

            for order in big_orders[-5:]:

                print(order)


# =========================
# 主程序
# =========================

def main():

    analyzer = OrderFlowAnalyzer()

    seen = set()

    with TdxClient() as client:

        while True:

            try:

                live_page = client.get_trades(
                    CODE,
                    start=0,
                    count=200
                )

                items = live_page.items

                for item in items:

                    uid = (
                        item.time,
                        item.price,
                        item.volume,
                        item.side
                    )

                    if uid in seen:
                        continue

                    seen.add(uid)

                    tick = {
                        "time": item.time,
                        "datetime": pd.to_datetime(item.time),
                        "price": item.price,
                        "volume": item.volume,
                        "status": item.status,
                        "side": item.side,
                        "order_count": item.order_count
                    }

                    analyzer.add_tick(tick)

                analyzer.analyze()

                time.sleep(SLEEP_SECONDS)

            except Exception as e:

                print("异常:", e)

                time.sleep(2)


if __name__ == "__main__":

    main()