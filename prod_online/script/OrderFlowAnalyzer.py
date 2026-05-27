import time
from collections import deque
from datetime import datetime
import json
import pandas as pd
import numpy as np

from eltdx import TdxClient
import sys
import os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../")))
from prod_online.config.feishu_utils import FeishuUtils
# =========================
# 配置
# =========================

CODE = "sh603203"

BIG_ORDER_THRESHOLD = 100      # 大单阈值
WINDOW_SECONDS = 30            # 滑动窗口秒数
SLEEP_SECONDS = 1
ALERT_DELTA_THRESHOLD=1500
ALERT_COOLDOWN_SECONDS=1
MAX_BUFFER_SIZE = 50000
# 飞书配置
FEISHU_APP_ID = 'cli_a9256b2aef7a5cd4'
FEISHU_APP_SECRET = 't22QBXS6MVqsXC41GoCDvbxin0tpXyL3'
FEISHU_CHAT_ID = 'oc_cd642a7fec1dcd847e91b2e1775809d2'

# =========================
# 订单流分析类
# =========================

class OrderFlowAnalyzer:

    def __init__(self):

        self.tick_buffer = deque(
            maxlen=MAX_BUFFER_SIZE
        )

        self.last_trade_time = None
        self.last_alert_time = None
        # =========================
        # 全局累计统计
        # =========================

        self.total_buy_volume = 0
        self.total_sell_volume = 0

        self.total_big_buy_volume = 0
        self.total_big_sell_volume = 0

        self.start_price = None

    # =========================
    # 添加tick
    # =========================

    def add_tick(self, tick):

        self.tick_buffer.append(tick)

        # 初始化起始价格
        if self.start_price is None:
            self.start_price = tick["price"]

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

            msg = f"""
                🚀 股票异动提醒

                股票: {CODE}

                时间: {datetime.now()}

                最新价: {latest_price}

                30秒Delta: {delta}

                主动买占比: {buy_ratio}

                订单流评分: {score}

                状态:
                主力攻击增强
    """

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
            "price_change": round(price_change, 4)
        }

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
        # 最近窗口
        # =========================

        latest_time = df.iloc[-1]["datetime"]

        window_df = df[
            (
                latest_time
                - df["datetime"]
            ).dt.total_seconds()
            <= WINDOW_SECONDS
        ]

        if window_df.empty:
            return

        # =========================
        # 窗口统计
        # =========================

        stats = self.basic_stats(window_df)

        vwap = self.calc_vwap(window_df)

        wave = self.detect_aggressive_wave(
            window_df
        )

        absorption = self.detect_absorption(
            window_df
        )

        score = self.calc_score(window_df)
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
        # 30秒窗口
        # =========================

        print("\n===== 30秒窗口 =====")

        print(f"主动买量: {stats['buy_volume']}")

        print(f"主动卖量: {stats['sell_volume']}")

        print(f"Delta: {stats['delta']}")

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

        str(item.time),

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

    seen = set()

    with TdxClient() as client:

        # =========================
        # 首次全量初始化
        # =========================

        print("初始化全量逐笔...")

        full_page = client.get_trades_all(
            CODE
        )

        full_items = full_page.items

        print(
            f"全量数据条数: "
            f"{len(full_items)}"
        )

        # 全量初始化
        for item in full_items:

            uid = make_uid(item)

            if uid in seen:
                continue

            seen.add(uid)

            tick = {

                "time": item.time,

                "datetime": pd.to_datetime(
                    item.time
                ),

                "price": item.price,

                "volume": item.volume,

                "status": item.status,

                "side": item.side,

                "order_count": getattr(
                    item,
                    "order_count",
                    0
                )
            }

            analyzer.add_tick(tick)

        print("全量初始化完成")

        analyzer.analyze()

        # =========================
        # 增量实时
        # =========================

        while True:

            try:

                live_page = client.get_trades(

                    CODE,

                    start=0,

                    count=200
                )

                items = list(live_page.items)

                # get_trades通常倒序
                items.reverse()

                new_count = 0

                for item in items:

                    uid = make_uid(item)

                    # 去重
                    if uid in seen:
                        continue

                    seen.add(uid)

                    tick = {

                        "time": item.time,

                        "datetime": pd.to_datetime(
                            item.time
                        ),

                        "price": item.price,

                        "volume": item.volume,

                        "status": item.status,

                        "side": item.side,

                        "order_count": getattr(
                            item,
                            "order_count",
                            0
                        )
                    }

                    analyzer.add_tick(tick)

                    new_count += 1

                # 有新增才分析
                if new_count > 0:

                    print(
                        f"\n新增成交: "
                        f"{new_count}"
                    )

                    analyzer.analyze()

                time.sleep(SLEEP_SECONDS)

            except Exception as e:

                print("异常:", e)

                time.sleep(2)


if __name__ == "__main__":

    main()