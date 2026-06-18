"""ICT 结构分析：Swing / BOS / CHOCH / FVG / Order Block。"""

from __future__ import annotations

import json
from typing import Any

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

SWING_WINDOW = 3
DEFAULT_BARS = 150


class ICTAnalyzer:
    """ICT 日 K 结构识别（逻辑与 prod_online/script/ict_stock_analyzer_plotly.py 一致）。"""

    def __init__(self, df: pd.DataFrame):
        self.df = df.reset_index(drop=True)

    def is_swing_high(self, i: int) -> bool:
        n = SWING_WINDOW
        if i < n or i >= len(self.df) - n:
            return False
        cur = self.df.high.iloc[i]
        return (
            cur > self.df.high.iloc[i - n : i].max()
            and cur > self.df.high.iloc[i + 1 : i + n + 1].max()
        )

    def is_swing_low(self, i: int) -> bool:
        n = SWING_WINDOW
        if i < n or i >= len(self.df) - n:
            return False
        cur = self.df.low.iloc[i]
        return (
            cur < self.df.low.iloc[i - n : i].min()
            and cur < self.df.low.iloc[i + 1 : i + n + 1].min()
        )

    def detect_swings(self) -> list[tuple[str, int]]:
        swings = []
        for i in range(len(self.df)):
            if self.is_swing_high(i):
                swings.append(("H", i))
            if self.is_swing_low(i):
                swings.append(("L", i))
        return sorted(swings, key=lambda x: x[1])

    def detect_bos_choch(self) -> tuple[list[tuple[int, str]], list[tuple[int, str]]]:
        swings = self.detect_swings()
        bos: list[tuple[int, str]] = []
        choch: list[tuple[int, str]] = []
        trend = None

        for pos in range(3, len(swings)):
            p1, p2, p3, p4 = swings[pos - 3 : pos + 1]

            if p1[0] == "L" and p2[0] == "H" and p3[0] == "L" and p4[0] == "H":
                trend = "UP"
            elif p1[0] == "H" and p2[0] == "L" and p3[0] == "H" and p4[0] == "L":
                trend = "DOWN"

            idx = p4[1]

            if trend == "UP":
                if self.df.close.iloc[idx] > self.df.high.iloc[p2[1]]:
                    bos.append((idx, "BOS_UP"))
                if self.df.close.iloc[idx] < self.df.low.iloc[p3[1]]:
                    choch.append((idx, "CHOCH_DOWN"))
            elif trend == "DOWN":
                if self.df.close.iloc[idx] < self.df.low.iloc[p2[1]]:
                    bos.append((idx, "BOS_DOWN"))
                if self.df.close.iloc[idx] > self.df.high.iloc[p3[1]]:
                    choch.append((idx, "CHOCH_UP"))

        return bos, choch

    def detect_fvg(self) -> list[tuple[str, int, float, float]]:
        fvgs: list[tuple[str, int, float, float]] = []

        for i in range(2, len(self.df)):
            k1 = self.df.iloc[i - 2]
            k3 = self.df.iloc[i]

            if k1.high < k3.low:
                low = float(k1.high)
                high = float(k3.low)
                filled = False
                for j in range(i + 1, len(self.df)):
                    if self.df.low.iloc[j] <= low:
                        filled = True
                        break
                if not filled:
                    fvgs.append(("BULL", i, low, high))

            if k1.low > k3.high:
                low = float(k3.high)
                high = float(k1.low)
                filled = False
                for j in range(i + 1, len(self.df)):
                    if self.df.high.iloc[j] >= high:
                        filled = True
                        break
                if not filled:
                    fvgs.append(("BEAR", i, low, high))

        return fvgs

    def detect_order_blocks(
        self, bos: list[tuple[int, str]]
    ) -> list[tuple[str, int, float, float]]:
        obs: list[tuple[str, int, float, float]] = []

        for idx, typ in bos:
            if typ == "BOS_UP":
                for j in range(idx - 1, max(0, idx - 10), -1):
                    if self.df.close.iloc[j] < self.df.open.iloc[j]:
                        obs.append(
                            (
                                "BULL_OB",
                                j,
                                float(self.df.low.iloc[j]),
                                float(self.df.high.iloc[j]),
                            )
                        )
                        break

            if typ == "BOS_DOWN":
                for j in range(idx - 1, max(0, idx - 10), -1):
                    if self.df.close.iloc[j] > self.df.open.iloc[j]:
                        obs.append(
                            (
                                "BEAR_OB",
                                j,
                                float(self.df.low.iloc[j]),
                                float(self.df.high.iloc[j]),
                            )
                        )
                        break

        return obs


def _prepare_stock_df(df: pd.DataFrame, code: str, bars: int) -> pd.DataFrame | None:
    plot_df = df.loc[df["code"] == code].copy()
    if plot_df.empty:
        return None
    plot_df = plot_df.sort_values("date").reset_index(drop=True)
    plot_df = plot_df.tail(int(bars)).reset_index(drop=True)
    if len(plot_df) < 5:
        return None
    return plot_df


def build_ict_plotly_figure(
    plot_df: pd.DataFrame,
    swings: list[tuple[str, int]],
    bos: list[tuple[int, str]],
    choch: list[tuple[int, str]],
    fvgs: list[tuple[str, int, float, float]],
    obs: list[tuple[str, int, float, float]],
    title: str,
) -> go.Figure:
    """生成 Plotly 图表对象。"""
    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        row_heights=[0.8, 0.2],
        vertical_spacing=0.02,
    )

    fig.add_trace(
        go.Candlestick(
            x=plot_df["date"],
            open=plot_df["open"],
            high=plot_df["high"],
            low=plot_df["low"],
            close=plot_df["close"],
            name="K线",
        ),
        row=1,
        col=1,
    )

    fig.add_trace(
        go.Bar(x=plot_df["date"], y=plot_df["volume"], name="成交量"),
        row=2,
        col=1,
    )

    last_date = plot_df["date"].iloc[-1]

    for t, idx in swings:
        if t == "H":
            y = float(plot_df.high.iloc[idx])
            text = "SH"
        else:
            y = float(plot_df.low.iloc[idx])
            text = "SL"
        fig.add_annotation(
            x=plot_df.date.iloc[idx],
            y=y,
            text=text,
            showarrow=True,
            font=dict(size=10, color="#e6edf3"),
        )

    for idx, typ in bos:
        fig.add_annotation(
            x=plot_df.date.iloc[idx],
            y=float(plot_df.close.iloc[idx]),
            text=typ,
            showarrow=True,
            font=dict(size=9, color="#58a6ff"),
        )

    for idx, typ in choch:
        fig.add_annotation(
            x=plot_df.date.iloc[idx],
            y=float(plot_df.close.iloc[idx]),
            text=typ,
            showarrow=True,
            font=dict(size=9, color="#f97316"),
        )

    for typ, idx, low, high in fvgs:
        color = (
            "rgba(0,255,0,0.15)" if typ == "BULL" else "rgba(255,0,0,0.15)"
        )
        fig.add_shape(
            type="rect",
            x0=plot_df.date.iloc[idx],
            x1=last_date,
            y0=low,
            y1=high,
            fillcolor=color,
            line_width=0,
            layer="below",
        )

    for typ, idx, low, high in obs:
        color = (
            "rgba(0,0,255,0.20)"
            if typ == "BULL_OB"
            else "rgba(255,165,0,0.20)"
        )
        fig.add_shape(
            type="rect",
            x0=plot_df.date.iloc[idx],
            x1=last_date,
            y0=low,
            y1=high,
            fillcolor=color,
            line_width=1,
        )

    fig.update_layout(
        template="plotly_dark",
        height=720,
        title=title,
        xaxis_rangeslider_visible=False,
        margin=dict(l=48, r=24, t=48, b=32),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
    )
    fig.update_xaxes(showgrid=True, gridcolor="#21262d")
    fig.update_yaxes(showgrid=True, gridcolor="#21262d")

    return fig


def build_ict_payload(
    df: pd.DataFrame,
    code: str,
    bars: int = DEFAULT_BARS,
) -> dict[str, Any]:
    """
    计算 ICT 结构并返回 Plotly JSON 与摘要统计。

    返回:
        含 code、name、summary、plotly 字段；失败时含 error。
    """
    plot_df = _prepare_stock_df(df, code.strip(), bars)
    if plot_df is None:
        return {"error": f"未找到股票 {code} 或 K 线不足"}

    name = str(plot_df.iloc[0].get("name", "") or code)
    analyzer = ICTAnalyzer(plot_df)

    swings = analyzer.detect_swings()
    bos, choch = analyzer.detect_bos_choch()
    fvgs = analyzer.detect_fvg()
    obs = analyzer.detect_order_blocks(bos)

    bull_fvg = sum(1 for t, *_ in fvgs if t == "BULL")
    bear_fvg = sum(1 for t, *_ in fvgs if t == "BEAR")
    bull_ob = sum(1 for t, *_ in obs if t == "BULL_OB")
    bear_ob = sum(1 for t, *_ in obs if t == "BEAR_OB")

    title = f"ICT 分析 · {name} ({code})"
    fig = build_ict_plotly_figure(plot_df, swings, bos, choch, fvgs, obs, title)

    return {
        "code": code,
        "name": name,
        "bars": len(plot_df),
        "summary": {
            "swing_high": sum(1 for t, _ in swings if t == "H"),
            "swing_low": sum(1 for t, _ in swings if t == "L"),
            "bos_count": len(bos),
            "choch_count": len(choch),
            "fvg_bull": bull_fvg,
            "fvg_bear": bear_fvg,
            "ob_bull": bull_ob,
            "ob_bear": bear_ob,
            "last_close": round(float(plot_df.close.iloc[-1]), 4),
            "last_date": plot_df["date"].iloc[-1].strftime("%Y-%m-%d"),
        },
        "plotly": json.loads(fig.to_json()),
    }
