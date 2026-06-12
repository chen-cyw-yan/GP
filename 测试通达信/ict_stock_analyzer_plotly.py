
"""
ICT Stock Analyzer (Plotly Version)
===================================

Features
---------
1. MySQL读取A股日K
2. Swing High / Low
3. BOS
4. CHOCH
5. 未回补FVG
6. Order Block
7. Plotly HTML输出

pip install pandas pymysql plotly

"""

import os
import pandas as pd
import pymysql
import plotly.graph_objects as go
from plotly.subplots import make_subplots

SWING_WINDOW = 3


class ICTAnalyzer:

    def __init__(self, df):
        self.df = df.reset_index(drop=True)

    def is_swing_high(self, i):
        n = SWING_WINDOW
        if i < n or i >= len(self.df) - n:
            return False
        cur = self.df.high.iloc[i]
        return (
            cur > self.df.high.iloc[i-n:i].max()
            and
            cur > self.df.high.iloc[i+1:i+n+1].max()
        )

    def is_swing_low(self, i):
        n = SWING_WINDOW
        if i < n or i >= len(self.df) - n:
            return False
        cur = self.df.low.iloc[i]
        return (
            cur < self.df.low.iloc[i-n:i].min()
            and
            cur < self.df.low.iloc[i+1:i+n+1].min()
        )

    def detect_swings(self):
        swings = []
        for i in range(len(self.df)):
            if self.is_swing_high(i):
                swings.append(("H", i))
            if self.is_swing_low(i):
                swings.append(("L", i))
        return sorted(swings, key=lambda x: x[1])

    def detect_bos_choch(self):

        swings = self.detect_swings()

        bos = []
        choch = []

        trend = None

        for pos in range(3, len(swings)):

            p1, p2, p3, p4 = swings[pos-3:pos+1]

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

    def detect_fvg(self):

        fvgs = []

        for i in range(2, len(self.df)):

            k1 = self.df.iloc[i-2]
            k3 = self.df.iloc[i]

            if k1.high < k3.low:

                low = k1.high
                high = k3.low

                filled = False

                for j in range(i+1, len(self.df)):
                    if self.df.low.iloc[j] <= low:
                        filled = True
                        break

                if not filled:
                    fvgs.append(
                        ("BULL", i, low, high)
                    )

            if k1.low > k3.high:

                low = k3.high
                high = k1.low

                filled = False

                for j in range(i+1, len(self.df)):
                    if self.df.high.iloc[j] >= high:
                        filled = True
                        break

                if not filled:
                    fvgs.append(
                        ("BEAR", i, low, high)
                    )

        return fvgs

    def detect_order_blocks(self, bos):

        obs = []

        for idx, typ in bos:

            if typ == "BOS_UP":

                for j in range(idx-1, max(0, idx-10), -1):

                    if self.df.close.iloc[j] < self.df.open.iloc[j]:

                        obs.append(
                            ("BULL_OB",
                             j,
                             self.df.low.iloc[j],
                             self.df.high.iloc[j])
                        )
                        break

            if typ == "BOS_DOWN":

                for j in range(idx-1, max(0, idx-10), -1):

                    if self.df.close.iloc[j] > self.df.open.iloc[j]:

                        obs.append(
                            ("BEAR_OB",
                             j,
                             self.df.low.iloc[j],
                             self.df.high.iloc[j])
                        )
                        break

        return obs


def load_stock(host,
               user,
               password,
               database,
               code):

    conn = pymysql.connect(
        host=host,
        user=user,
        password=password,
        database=database
    )

    sql = f"""
    select *
    from stock
    where code='{code}'
    order by date desc
    limit 150
    """

    df = pd.read_sql(sql, conn)
    df=df.sort_values(by="date")
    conn.close()

    return df


def render_plotly(df,
                  swings,
                  bos,
                  choch,
                  fvgs,
                  obs,
                  html_file):

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        row_heights=[0.8, 0.2],
        vertical_spacing=0.02
    )

    fig.add_trace(
        go.Candlestick(
            x=df["date"],
            open=df["open"],
            high=df["high"],
            low=df["low"],
            close=df["close"],
            name="K"
        ),
        row=1,
        col=1
    )

    fig.add_trace(
        go.Bar(
            x=df["date"],
            y=df["volume"],
            name="Volume"
        ),
        row=2,
        col=1
    )

    for t, idx in swings:

        if t == "H":
            y = df.high.iloc[idx]
            text = "SH"
        else:
            y = df.low.iloc[idx]
            text = "SL"

        fig.add_annotation(
            x=df.date.iloc[idx],
            y=y,
            text=text,
            showarrow=True
        )

    for idx, typ in bos:

        fig.add_annotation(
            x=df.date.iloc[idx],
            y=df.close.iloc[idx],
            text=typ,
            showarrow=True
        )

    for idx, typ in choch:

        fig.add_annotation(
            x=df.date.iloc[idx],
            y=df.close.iloc[idx],
            text=typ,
            showarrow=True
        )

    for typ, idx, low, high in fvgs:

        color = (
            "rgba(0,255,0,0.15)"
            if typ == "BULL"
            else
            "rgba(255,0,0,0.15)"
        )

        fig.add_shape(
            type="rect",
            x0=df.date.iloc[idx],
            x1=df.date.iloc[-1],
            y0=low,
            y1=high,
            fillcolor=color,
            line_width=0,
            layer="below"
        )

    for typ, idx, low, high in obs:

        color = (
            "rgba(0,0,255,0.20)"
            if typ == "BULL_OB"
            else
            "rgba(255,165,0,0.20)"
        )

        fig.add_shape(
            type="rect",
            x0=df.date.iloc[idx],
            x1=df.date.iloc[-1],
            y0=low,
            y1=high,
            fillcolor=color,
            line_width=1
        )

    fig.update_layout(
        template="plotly_dark",
        height=1200,
        title="ICT Stock Analyzer",
        xaxis_rangeslider_visible=False
    )

    fig.write_html(html_file)


def main():

    CODE = "sz002080"

    df = load_stock(
        host="localhost",
        user="root",
        password="chen",
        database="gp",
        code=CODE
    )

    analyzer = ICTAnalyzer(df)

    swings = analyzer.detect_swings()

    bos, choch = analyzer.detect_bos_choch()

    fvgs = analyzer.detect_fvg()

    obs = analyzer.detect_order_blocks(bos)

    os.makedirs("output", exist_ok=True)

    html_file = f"C:/Users/cyw/Desktop/jupyternotebook/git-python/GP/测试通达信/{CODE}_ict.html"

    render_plotly(
        df,
        swings,
        bos,
        choch,
        fvgs,
        obs,
        html_file
    )

    print(html_file)


if __name__ == "__main__":
    main()
