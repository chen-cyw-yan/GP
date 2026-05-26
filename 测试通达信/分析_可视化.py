import threading
import time
from collections import deque
from datetime import datetime

import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from matplotlib.gridspec import GridSpec
import pandas as pd

from eltdx import TdxClient


# =========================
# 配置
# =========================

CODE = "603283"

BIG_ORDER_THRESHOLD = 100      # 大单阈值
WINDOW_SECONDS = 30            # 滑动窗口秒数
SLEEP_SECONDS = 1              # 数据采集间隔（秒）
HISTORY_MAXLEN = 600           # 图表保留最近 N 个采样点
PLOT_REFRESH_SECONDS = 0.5     # 图表刷新间隔（秒）

# 中文字体（Windows 常用，缺失时回退默认字体）
plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
plt.rcParams["axes.unicode_minus"] = False


# =========================
# 指标历史（供图表读取）
# =========================

class MetricHistory:
    """线程安全地保存时序指标。"""

    def __init__(self, maxlen=HISTORY_MAXLEN):
        self._lock = threading.Lock()
        self.times = deque(maxlen=maxlen)
        self.prices = deque(maxlen=maxlen)
        self.vwaps = deque(maxlen=maxlen)
        self.deltas = deque(maxlen=maxlen)
        self.buy_ratios = deque(maxlen=maxlen)
        self.scores = deque(maxlen=maxlen)
        self.buy_volumes = deque(maxlen=maxlen)
        self.sell_volumes = deque(maxlen=maxlen)
        self.max_buy_streaks = deque(maxlen=maxlen)
        self.max_sell_streaks = deque(maxlen=maxlen)
        self.absorption = "等待数据"
        self.signal = ""
        self.big_orders = []
        self.latest_price = None
        self.code = CODE

    def append(self, metrics: dict):
        with self._lock:
            self.times.append(metrics["time"])
            self.prices.append(metrics["price"])
            self.vwaps.append(metrics["vwap"])
            self.deltas.append(metrics["delta"])
            self.buy_ratios.append(metrics["buy_ratio"])
            self.scores.append(metrics["score"])
            self.buy_volumes.append(metrics["buy_volume"])
            self.sell_volumes.append(metrics["sell_volume"])
            self.max_buy_streaks.append(metrics["max_buy_streak"])
            self.max_sell_streaks.append(metrics["max_sell_streak"])
            self.absorption = metrics["absorption"]
            self.signal = metrics["signal"]
            self.big_orders = metrics["big_orders"]
            self.latest_price = metrics["price"]

    def snapshot(self):
        with self._lock:
            return {
                "times": list(self.times),
                "prices": list(self.prices),
                "vwaps": list(self.vwaps),
                "deltas": list(self.deltas),
                "buy_ratios": list(self.buy_ratios),
                "scores": list(self.scores),
                "buy_volumes": list(self.buy_volumes),
                "sell_volumes": list(self.sell_volumes),
                "max_buy_streaks": list(self.max_buy_streaks),
                "max_sell_streaks": list(self.max_sell_streaks),
                "absorption": self.absorption,
                "signal": self.signal,
                "big_orders": list(self.big_orders),
                "latest_price": self.latest_price,
                "code": self.code,
            }


# =========================
# 订单流分析类
# =========================

class OrderFlowAnalyzer:

    def __init__(self):
        self.tick_buffer = deque(maxlen=5000)
        self.last_trade_time = None

    def add_tick(self, tick):
        self.tick_buffer.append(tick)

    def to_df(self):
        if not self.tick_buffer:
            return pd.DataFrame()
        return pd.DataFrame(self.tick_buffer)

    def basic_stats(self, df):
        buy_df = df[df["side"] == "buy"]
        sell_df = df[df["side"] == "sell"]

        buy_volume = buy_df["volume"].sum()
        sell_volume = sell_df["volume"].sum()
        total_volume = df["volume"].sum()
        delta = buy_volume - sell_volume
        buy_ratio = buy_volume / total_volume if total_volume > 0 else 0

        return {
            "buy_volume": buy_volume,
            "sell_volume": sell_volume,
            "delta": delta,
            "buy_ratio": round(buy_ratio, 4),
        }

    def calc_vwap(self, df):
        total_amount = (df["price"] * df["volume"]).sum()
        total_volume = df["volume"].sum()
        if total_volume == 0:
            return 0
        return round(total_amount / total_volume, 4)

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
                "side": row["side"],
            })
        return result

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
            "max_sell_streak": max_sell_streak,
        }

    def detect_absorption(self, df):
        if len(df) < 20:
            return "数据不足"

        stats = self.basic_stats(df)
        first_price = df.iloc[0]["price"]
        last_price = df.iloc[-1]["price"]
        price_change = last_price - first_price
        delta = stats["delta"]

        if delta < 0 and price_change >= 0:
            return "卖压吸收（承接强）"
        if delta > 0 and price_change <= 0:
            return "买压吸收（可能出货）"
        return "正常"

    def calc_score(self, df):
        stats = self.basic_stats(df)
        wave = self.detect_aggressive_wave(df)

        score = 50
        score += stats["delta"] * 0.02
        score += (stats["buy_ratio"] - 0.5) * 100
        score += wave["max_buy_streak"] * 2
        score -= wave["max_sell_streak"] * 2
        return round(max(0, min(100, score)), 2)

    def compute_metrics(self):
        """计算当前窗口指标，返回 dict；无数据时返回 None。"""
        df = self.to_df()
        if df.empty:
            return None

        latest_time = df.iloc[-1]["datetime"]
        df = df[
            (latest_time - df["datetime"]).dt.total_seconds() <= WINDOW_SECONDS
        ]
        if df.empty:
            return None

        stats = self.basic_stats(df)
        vwap = self.calc_vwap(df)
        wave = self.detect_aggressive_wave(df)
        absorption = self.detect_absorption(df)
        score = self.calc_score(df)
        latest_price = df.iloc[-1]["price"]
        big_orders = self.detect_big_orders(df)

        signal = ""
        if score >= 70:
            signal = "强攻击信号"
        elif score <= 30:
            signal = "强卖压信号"

        return {
            "time": datetime.now(),
            "price": latest_price,
            "vwap": vwap,
            "buy_volume": int(stats["buy_volume"]),
            "sell_volume": int(stats["sell_volume"]),
            "delta": int(stats["delta"]),
            "buy_ratio": stats["buy_ratio"],
            "max_buy_streak": wave["max_buy_streak"],
            "max_sell_streak": wave["max_sell_streak"],
            "absorption": absorption,
            "score": score,
            "signal": signal,
            "big_orders": big_orders[-5:],
        }


# =========================
# 实时可视化仪表盘
# =========================

class RealtimeDashboard:
    """matplotlib 实时多指标图表。"""

    def __init__(self, history: MetricHistory):
        self.history = history
        self.fig = plt.figure(figsize=(14, 10), facecolor="#1a1a2e")
        self.fig.canvas.manager.set_window_title(
            f"订单流实时监控 - {history.code}"
        )

        gs = GridSpec(3, 2, figure=self.fig, hspace=0.38, wspace=0.28)

        self.ax_price = self.fig.add_subplot(gs[0, :])
        self.ax_delta = self.fig.add_subplot(gs[1, 0])
        self.ax_score = self.fig.add_subplot(gs[1, 1])
        self.ax_volume = self.fig.add_subplot(gs[2, 0])
        self.ax_ratio = self.fig.add_subplot(gs[2, 1])

        self._style_axes()
        self._init_lines()
        self.info_text = self.fig.text(
            0.5, 0.01, "", ha="center", va="bottom",
            fontsize=10, color="#e0e0e0", family="monospace",
        )
        self.fig.subplots_adjust(bottom=0.08, top=0.93)

    def _style_axes(self):
        axes = [
            self.ax_price, self.ax_delta, self.ax_score,
            self.ax_volume, self.ax_ratio,
        ]
        for ax in axes:
            ax.set_facecolor("#16213e")
            ax.tick_params(colors="#aaaaaa")
            ax.xaxis.label.set_color("#cccccc")
            ax.yaxis.label.set_color("#cccccc")
            ax.title.set_color("#ffffff")
            for spine in ax.spines.values():
                spine.set_color("#444466")

        self.ax_price.set_title(f"价格 & VWAP（{WINDOW_SECONDS}s 窗口）")
        self.ax_price.set_ylabel("价格")

        self.ax_delta.set_title("Delta（主动买量 - 主动卖量）")
        self.ax_delta.set_ylabel("Delta")
        self.ax_delta.axhline(0, color="#666688", linewidth=0.8, linestyle="--")

        self.ax_score.set_title("订单流评分")
        self.ax_score.set_ylabel("评分")
        self.ax_score.set_ylim(0, 100)
        self.ax_score.axhline(70, color="#00c853", linewidth=0.8, linestyle="--", alpha=0.6)
        self.ax_score.axhline(30, color="#ff1744", linewidth=0.8, linestyle="--", alpha=0.6)
        self.ax_score.fill_between([0, 1], 70, 100, color="#00c853", alpha=0.08, transform=self.ax_score.get_xaxis_transform())
        self.ax_score.fill_between([0, 1], 0, 30, color="#ff1744", alpha=0.08, transform=self.ax_score.get_xaxis_transform())

        self.ax_volume.set_title("主动买量 / 主动卖量")
        self.ax_volume.set_ylabel("成交量")

        self.ax_ratio.set_title("主动买占比")
        self.ax_ratio.set_ylabel("占比")
        self.ax_ratio.set_ylim(0, 1)
        self.ax_ratio.axhline(0.5, color="#666688", linewidth=0.8, linestyle="--")

    def _init_lines(self):
        (self.line_price,) = self.ax_price.plot([], [], color="#42a5f5", linewidth=1.8, label="最新价")
        (self.line_vwap,) = self.ax_price.plot([], [], color="#ffb74d", linewidth=1.4, linestyle="--", label="VWAP")
        self.ax_price.legend(loc="upper left", facecolor="#16213e", labelcolor="#cccccc")

        (self.line_delta,) = self.ax_delta.plot([], [], color="#26c6da", linewidth=1.6)
        self.fill_delta_pos = None
        self.fill_delta_neg = None

        (self.line_score,) = self.ax_score.plot([], [], color="#ab47bc", linewidth=1.8)

        (self.line_buy_vol,) = self.ax_volume.plot([], [], color="#ef5350", linewidth=1.4, label="主动买量")
        (self.line_sell_vol,) = self.ax_volume.plot([], [], color="#66bb6a", linewidth=1.4, label="主动卖量")
        self.ax_volume.legend(loc="upper left", facecolor="#16213e", labelcolor="#cccccc")

        (self.line_ratio,) = self.ax_ratio.plot([], [], color="#ffca28", linewidth=1.6)
        self.fill_ratio = None

    def _format_time_axis(self, ax, times):
        if len(times) < 2:
            return
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M:%S"))
        self.fig.autofmt_xdate(rotation=20, ha="right")

    def update(self):
        snap = self.history.snapshot()
        times = snap["times"]

        if not times:
            self.info_text.set_text("等待 tick 数据...")
            self.fig.canvas.draw_idle()
            return

        # 价格 & VWAP
        self.line_price.set_data(times, snap["prices"])
        self.line_vwap.set_data(times, snap["vwaps"])
        self.ax_price.relim()
        self.ax_price.autoscale_view()

        # Delta（正负分色填充）
        deltas = snap["deltas"]
        self.line_delta.set_data(times, deltas)
        if self.fill_delta_pos:
            self.fill_delta_pos.remove()
            self.fill_delta_pos = None
        if self.fill_delta_neg:
            self.fill_delta_neg.remove()
            self.fill_delta_neg = None
        self.fill_delta_pos = self.ax_delta.fill_between(
            times, deltas, 0, where=[d >= 0 for d in deltas],
            color="#ef5350", alpha=0.25, interpolate=True,
        )
        self.fill_delta_neg = self.ax_delta.fill_between(
            times, deltas, 0, where=[d < 0 for d in deltas],
            color="#66bb6a", alpha=0.25, interpolate=True,
        )
        self.ax_delta.relim()
        self.ax_delta.autoscale_view()

        # 评分
        self.line_score.set_data(times, snap["scores"])
        self.ax_score.relim()
        self.ax_score.autoscale_view()
        self.ax_score.set_ylim(0, 100)

        # 买卖量
        self.line_buy_vol.set_data(times, snap["buy_volumes"])
        self.line_sell_vol.set_data(times, snap["sell_volumes"])
        self.ax_volume.relim()
        self.ax_volume.autoscale_view()

        # 买占比
        ratios = snap["buy_ratios"]
        self.line_ratio.set_data(times, ratios)
        if self.fill_ratio:
            self.fill_ratio.remove()
        self.fill_ratio = self.ax_ratio.fill_between(
            times, ratios, 0.5, alpha=0.2, color="#ffca28",
        )
        self.ax_ratio.relim()
        self.ax_ratio.autoscale_view()
        self.ax_ratio.set_ylim(0, 1)

        for ax in [self.ax_price, self.ax_delta, self.ax_score, self.ax_volume, self.ax_ratio]:
            self._format_time_axis(ax, times)

        # 底部信息栏
        latest = snap["latest_price"]
        streak_b = snap["max_buy_streaks"][-1] if snap["max_buy_streaks"] else 0
        streak_s = snap["max_sell_streaks"][-1] if snap["max_sell_streaks"] else 0
        score = snap["scores"][-1] if snap["scores"] else "-"
        signal = snap["signal"]
        signal_txt = f"  |  ⚠ {signal}" if signal else ""

        big_txt = ""
        if snap["big_orders"]:
            last = snap["big_orders"][-1]
            big_txt = f"  |  最新大单: {last['side']} {last['volume']}@{last['price']}"

        self.fig.suptitle(
            f"{snap['code']}  最新价: {latest}  评分: {score}{signal_txt}  "
            f"吸收: {snap['absorption']}",
            color="#ffffff", fontsize=12, y=0.98,
        )
        self.info_text.set_text(
            f"连续Buy: {streak_b}  |  连续Sell: {streak_s}{big_txt}  "
            f"|  更新: {datetime.now().strftime('%H:%M:%S')}"
        )

        self.fig.canvas.draw_idle()
        self.fig.canvas.flush_events()


# =========================
# 数据采集线程
# =========================

def data_worker(analyzer: OrderFlowAnalyzer, history: MetricHistory, stop_event: threading.Event):
    seen = set()

    with TdxClient() as client:
        while not stop_event.is_set():
            try:
                live_page = client.get_trades(CODE, start=0, count=200)
                items = live_page.items

                for item in items:
                    uid = (item.time, item.price, item.volume, item.side)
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
                        "order_count": item.order_count,
                    }
                    analyzer.add_tick(tick)

                metrics = analyzer.compute_metrics()
                if metrics:
                    history.append(metrics)

                time.sleep(SLEEP_SECONDS)

            except Exception as e:
                print("数据采集异常:", e)
                time.sleep(2)


# =========================
# 主程序
# =========================

def main():
    history = MetricHistory()
    analyzer = OrderFlowAnalyzer()
    stop_event = threading.Event()

    worker = threading.Thread(
        target=data_worker,
        args=(analyzer, history, stop_event),
        daemon=True,
    )
    worker.start()

    dashboard = RealtimeDashboard(history)
    plt.ion()
    plt.show(block=False)

    print(f"订单流可视化已启动 [{CODE}]，关闭图表窗口或 Ctrl+C 退出。")

    try:
        while worker.is_alive():
            dashboard.update()
            plt.pause(PLOT_REFRESH_SECONDS)
    except KeyboardInterrupt:
        print("\n正在退出...")
    finally:
        stop_event.set()
        worker.join(timeout=3)
        plt.close("all")


if __name__ == "__main__":
    main()
