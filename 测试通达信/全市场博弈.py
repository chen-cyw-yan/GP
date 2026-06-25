# -*- coding: utf-8 -*-
"""
全市场订单流博弈实时榜：主买板 / 主卖板 / 买卖趋于0板
参考 OrderFlowAnalyzer.py 的逐笔主动买卖累计逻辑。
"""

from __future__ import annotations

import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from typing import Dict, List, Optional, Set, Tuple

import matplotlib.pyplot as plt
import pandas as pd
from matplotlib import font_manager
from sqlalchemy import create_engine

from eltdx import TdxClient

# 同目录导入
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from OrderFlowAnalyzer import OrderFlowAnalyzer, make_uid  # noqa: E402

# =========================
# 配置
# =========================

DB_URL = "mysql+pymysql://root:chen@127.0.0.1:3306/gp"

# 增量拉取逐笔条数（全量初始化完成后使用）
INCREMENTAL_TRADES_COUNT = 600
# 并发更新股票数
WORKERS = 10
# 每轮扫描批次大小（全市场分多轮扫完）
BATCH_SIZE = 200
# 榜单显示条数
BOARD_TOP_N = 25
# 累计成交量低于此值不进入榜单（股）
MIN_TOTAL_VOLUME = 300
# |delta| / 总成交量 < 该值 → 买卖趋于0板
NEUTRAL_DELTA_RATIO = 0.08
# 主买/主卖板：delta 占总成交量比例下限
MAIN_SIDE_DELTA_RATIO = 0.12
# 界面刷新间隔（秒）
UI_REFRESH_SEC = 2
# 后台扫描间隔（秒）
SCAN_SLEEP_SEC = 1
# 限制股票数量（0=不限制，调试用）
LIMIT_STOCKS = 0

DISPLAY_COLUMNS = [
    "股票代码",
    "股票名称",
    "累计主买",
    "累计主卖",
    "累计delta",
    "流入资金(万)",
    "日内涨幅",
]


def _setup_chinese_font():
    """尽量使用系统中文字体。"""
    candidates = ["Microsoft YaHei", "SimHei", "PingFang SC", "Noto Sans CJK SC"]
    for name in candidates:
        try:
            font_manager.findfont(name, fallback_to_default=False)
            plt.rcParams["font.sans-serif"] = [name, "DejaVu Sans"]
            plt.rcParams["axes.unicode_minus"] = False
            return
        except Exception:
            continue
    plt.rcParams["axes.unicode_minus"] = False


_setup_chinese_font()


# =========================
# 数据库
# =========================

def load_stock_universe(engine) -> pd.DataFrame:
    """读取最新交易日股票代码、名称、昨收（用于日内涨幅）。"""
    sql = """
    SELECT s.code, s.name, s.close AS prev_close
    FROM gp.stock s
    INNER JOIN (
        SELECT code, MAX(date) AS max_date
        FROM gp.stock
        GROUP BY code
    ) t ON s.code = t.code AND s.date = t.max_date
    WHERE s.name IS NOT NULL
      AND s.close IS NOT NULL
      AND s.close > 0
    ORDER BY s.code
    """
    df = pd.read_sql(sql, con=engine)
    if LIMIT_STOCKS > 0:
        df = df.head(LIMIT_STOCKS)
    return df


# =========================
# 单股状态
# =========================

class StockFlowTracker:
    """单只股票：逐笔去重 + OrderFlowAnalyzer 累计 + 资金流入。"""

    def __init__(self, code: str, name: str, prev_close: float):
        self.code = code
        self.name = name or ""
        self.prev_close = float(prev_close)
        self.analyzer = OrderFlowAnalyzer()
        self.seen: Set[Tuple] = set()
        self.last_price: Optional[float] = None
        self.updated_at: Optional[datetime] = None
        # 主动买卖成交金额（元）：price * volume
        self.total_buy_amount = 0.0
        self.total_sell_amount = 0.0

    def ingest_items(self, items) -> None:
        for item in items:
            uid = make_uid(item)
            if uid in self.seen:
                continue
            self.seen.add(uid)
            price = float(item.price)
            volume = int(item.volume)
            tick = {
                "time": item.time,
                "datetime": pd.to_datetime(item.time),
                "price": price,
                "volume": volume,
                "status": getattr(item, "status", None),
                "side": item.side,
                "order_count": getattr(item, "order_count", None),
            }
            self.analyzer.add_tick(tick)
            amount = price * volume
            if item.side == "buy":
                self.total_buy_amount += amount
            elif item.side == "sell":
                self.total_sell_amount += amount
            self.last_price = price
        if items:
            self.updated_at = datetime.now()

    def to_row(self) -> Optional[Dict]:
        total_buy = self.analyzer.total_buy_volume
        total_sell = self.analyzer.total_sell_volume
        total_vol = total_buy + total_sell
        if total_vol < MIN_TOTAL_VOLUME or self.last_price is None:
            return None

        total_delta = total_buy - total_sell
        delta_ratio = total_delta / total_vol if total_vol > 0 else 0.0
        net_inflow = self.total_buy_amount - self.total_sell_amount
        net_inflow_wan = net_inflow / 10000.0

        if self.prev_close > 0:
            intraday_pct = (self.last_price / self.prev_close - 1) * 100
        elif self.analyzer.start_price and self.analyzer.start_price > 0:
            intraday_pct = (
                self.last_price / self.analyzer.start_price - 1
            ) * 100
        else:
            intraday_pct = 0.0

        return {
            "code": self.code,
            "name": self.name,
            "total_buy": int(total_buy),
            "total_sell": int(total_sell),
            "total_delta": int(total_delta),
            "delta_ratio": round(delta_ratio, 4),
            "net_inflow": round(net_inflow, 2),
            "net_inflow_wan": round(net_inflow_wan, 2),
            "intraday_pct": round(intraday_pct, 2),
            "total_volume": int(total_vol),
            "updated_at": self.updated_at,
        }


# =========================
# 全市场扫描
# =========================

class MarketGameEngine:
    def __init__(self, stock_df: pd.DataFrame):
        self.trackers: Dict[str, StockFlowTracker] = {}
        for _, row in stock_df.iterrows():
            code = row["code"]
            self.trackers[code] = StockFlowTracker(
                code=code,
                name=str(row["name"]),
                prev_close=float(row["prev_close"]),
            )
        self.codes = list(self.trackers.keys())
        self._batch_idx = 0
        self._lock = threading.Lock()
        self._rows_cache: List[Dict] = []
        self._full_bootstrapped = False

    def _next_batch(self) -> List[str]:
        if not self.codes:
            return []
        n = len(self.codes)
        start = self._batch_idx * BATCH_SIZE
        if start >= n:
            self._batch_idx = 0
            start = 0
        end = min(start + BATCH_SIZE, n)
        batch = self.codes[start:end]
        self._batch_idx += 1
        return batch

    @staticmethod
    def _fetch_full(code: str) -> Tuple[str, list]:
        """全量拉取当日逐笔（启动初始化）。"""
        try:
            with TdxClient() as client:
                full_page = client.get_trades_all(code)
                return code, list(full_page.items)
        except Exception:
            return code, []

    @staticmethod
    def _fetch_incremental(code: str) -> Tuple[str, list]:
        """增量拉取最新逐笔（全量完成后使用）。"""
        try:
            with TdxClient() as client:
                page = client.get_trades(
                    code, start=0, count=INCREMENTAL_TRADES_COUNT
                )
                items = list(page.items)
                # get_trades 通常倒序，反转为时间正序便于去重累计
                items.reverse()
                return code, items
        except Exception:
            return code, []

    def _ingest_batch(self, batch: List[str], fetch_fn) -> None:
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            futures = {
                pool.submit(fetch_fn, code): code
                for code in batch
            }
            for fut in as_completed(futures):
                code, items = fut.result()
                if code in self.trackers and items:
                    self.trackers[code].ingest_items(items)

    def bootstrap_full(self) -> None:
        """启动时全量初始化全市场逐笔，再进入增量模式。"""
        if not self.codes:
            return

        print("正在全量初始化逐笔（get_trades_all）...")
        total = len(self.codes)
        done = 0

        for start in range(0, total, BATCH_SIZE):
            batch = self.codes[start : start + BATCH_SIZE]
            self._ingest_batch(batch, self._fetch_full)
            done += len(batch)
            print(f"全量初始化进度: {done}/{total}")

        self._full_bootstrapped = True
        rows = [tr.to_row() for tr in self.trackers.values() if tr.to_row()]
        with self._lock:
            self._rows_cache = rows
        print(f"全量初始化完成，有成交累计 {len(rows)} 只")

    def scan_round(self) -> None:
        if not self._full_bootstrapped:
            return

        batch = self._next_batch()
        if not batch:
            return

        self._ingest_batch(batch, self._fetch_incremental)

        rows = []
        for tr in self.trackers.values():
            row = tr.to_row()
            if row:
                rows.append(row)

        with self._lock:
            self._rows_cache = rows

    def get_rows(self) -> List[Dict]:
        with self._lock:
            return list(self._rows_cache)

    def run_background(self, stop_event: threading.Event) -> None:
        while not stop_event.is_set():
            try:
                self.scan_round()
            except Exception as e:
                print("扫描异常:", e)
            time.sleep(SCAN_SLEEP_SEC)


# =========================
# 三榜拆分
# =========================

def build_boards(rows: List[Dict]) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    if not rows:
        empty = pd.DataFrame(columns=DISPLAY_COLUMNS)
        return empty, empty, empty

    df = pd.DataFrame(rows)

    # 主买板：delta 为正且占比足够，按流入资金降序
    buy_df = df[
        (df["total_delta"] > 0)
        & (df["delta_ratio"] >= MAIN_SIDE_DELTA_RATIO)
    ].sort_values("net_inflow_wan", ascending=False).head(BOARD_TOP_N)

    # 主卖板：delta 为负且占比足够，按流入资金升序（流出最多）
    sell_df = df[
        (df["total_delta"] < 0)
        & (df["delta_ratio"] <= -MAIN_SIDE_DELTA_RATIO)
    ].sort_values("net_inflow_wan", ascending=True).head(BOARD_TOP_N)

    # 买卖趋于0：|delta|占比很小，按 |delta| 升序
    neutral_df = df[df["delta_ratio"].abs() <= NEUTRAL_DELTA_RATIO].copy()
    neutral_df["abs_delta"] = neutral_df["total_delta"].abs()
    neutral_df = neutral_df.sort_values("abs_delta", ascending=True).head(BOARD_TOP_N)

    return (
        _to_display(buy_df),
        _to_display(sell_df),
        _to_display(neutral_df),
    )


def _to_display(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=DISPLAY_COLUMNS)
    out = pd.DataFrame({
        "股票代码": df["code"],
        "股票名称": df["name"],
        "累计主买": df["total_buy"],
        "累计主卖": df["total_sell"],
        "累计delta": df["total_delta"],
        "流入资金(万)": df["net_inflow_wan"].map(lambda x: f"{x:.2f}"),
        "日内涨幅": df["intraday_pct"].map(lambda x: f"{x:.2f}%"),
    })
    return out


# =========================
# 三栏可视化
# =========================

class ThreeBoardDashboard:
    def __init__(self):
        self.fig, self.axes = plt.subplots(
            1, 3, figsize=(20, 9), facecolor="#0f1419"
        )
        self.fig.canvas.manager.set_window_title("全市场博弈 · 实时榜")
        titles = ["主买板", "买卖趋于0", "主卖板"]
        colors = ["#1b4332", "#2d3142", "#4a1515"]
        for ax, title, bg in zip(self.axes, titles, colors):
            ax.set_facecolor(bg)
            ax.axis("off")
            ax.set_title(
                title,
                fontsize=14,
                fontweight="bold",
                color="#f0f0f0",
                pad=12,
            )
        self.fig.subplots_adjust(left=0.02, right=0.98, top=0.92, bottom=0.04, wspace=0.06)
        self.status = self.fig.text(
            0.5, 0.01, "", ha="center", va="bottom",
            fontsize=10, color="#aaaaaa",
        )

    def _draw_table(self, ax, df: pd.DataFrame, header_color: str) -> None:
        ax.clear()
        ax.axis("off")
        title = ax.get_title()
        ax.set_title(title, fontsize=14, fontweight="bold", color="#f0f0f0", pad=12)

        if df.empty:
            ax.text(
                0.5, 0.5, "暂无数据\n（等待逐笔累计）",
                ha="center", va="center", fontsize=12, color="#888888",
                transform=ax.transAxes,
            )
            return

        cell_text = df.astype(str).values.tolist()
        table = ax.table(
            cellText=cell_text,
            colLabels=list(df.columns),
            loc="center",
            cellLoc="center",
        )
        table.auto_set_font_size(False)
        table.set_fontsize(8)
        table.scale(1.0, 1.25)

        for (row, col), cell in table.get_celld().items():
            if row == 0:
                cell.set_facecolor(header_color)
                cell.set_text_props(color="white", fontweight="bold")
            else:
                cell.set_facecolor("#1a1f2e" if row % 2 == 0 else "#232a3b")
                cell.set_text_props(color="#e8e8e8")
            cell.set_edgecolor("#333355")

    def update(
        self,
        buy_df: pd.DataFrame,
        neutral_df: pd.DataFrame,
        sell_df: pd.DataFrame,
        stock_count: int,
        active_count: int,
    ) -> None:
        self._draw_table(self.axes[0], buy_df, "#2d6a4f")
        self._draw_table(self.axes[1], neutral_df, "#4a4e69")
        self._draw_table(self.axes[2], sell_df, "#9b2226")
        self.status.set_text(
            f"监控 {stock_count} 只  |  有成交累计 {active_count} 只  |  "
            f"更新 {datetime.now().strftime('%H:%M:%S')}"
        )
        self.fig.canvas.draw_idle()
        self.fig.canvas.flush_events()


# =========================
# 主程序
# =========================

def main():
    engine = create_engine(DB_URL)
    print("正在加载股票列表...")
    stock_df = load_stock_universe(engine)
    print(f"共 {len(stock_df)} 只股票")

    if stock_df.empty:
        print("股票列表为空，退出")
        return

    game = MarketGameEngine(stock_df)
    game.bootstrap_full()

    stop_event = threading.Event()

    worker = threading.Thread(
        target=game.run_background,
        args=(stop_event,),
        daemon=True,
    )
    worker.start()

    dashboard = ThreeBoardDashboard()
    plt.ion()
    plt.show(block=False)
    print("全市场博弈榜已启动，关闭窗口或 Ctrl+C 退出。")

    try:
        while plt.fignum_exists(dashboard.fig.number):
            rows = game.get_rows()
            buy_df, neutral_df, sell_df = build_boards(rows)
            dashboard.update(
                buy_df,
                neutral_df,
                sell_df,
                stock_count=len(game.codes),
                active_count=len(rows),
            )
            time.sleep(UI_REFRESH_SEC)
    except KeyboardInterrupt:
        pass
    finally:
        stop_event.set()
        print("已停止")


if __name__ == "__main__":
    main()
