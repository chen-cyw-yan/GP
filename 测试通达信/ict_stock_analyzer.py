
# ict_stock_analyzer.py
# Python 3.10+
# pip install pandas pymysql pyecharts==2.0.3

import os
import pandas as pd
import pymysql

from pyecharts import options as opts
from pyecharts.charts import Kline, Bar, Grid


SWING_WINDOW = 3


class ICTAnalyzer:

    def __init__(self, df):
        self.df = df.reset_index(drop=True)

    def is_swing_high(self, i):
        n = SWING_WINDOW
        if i < n or i >= len(self.df) - n:
            return False
        return (
            self.df.high.iloc[i] > self.df.high.iloc[i-n:i].max()
            and
            self.df.high.iloc[i] > self.df.high.iloc[i+1:i+n+1].max()
        )

    def is_swing_low(self, i):
        n = SWING_WINDOW
        if i < n or i >= len(self.df) - n:
            return False
        return (
            self.df.low.iloc[i] < self.df.low.iloc[i-n:i].min()
            and
            self.df.low.iloc[i] < self.df.low.iloc[i+1:i+n+1].min()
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

        for i in range(3, len(swings)):
            a, b, c, d = swings[i-3:i+1]

            if a[0] == "L" and b[0] == "H" and c[0] == "L" and d[0] == "H":
                trend = "UP"

            elif a[0] == "H" and b[0] == "L" and c[0] == "H" and d[0] == "L":
                trend = "DOWN"

            idx = d[1]

            if trend == "UP":
                if self.df.close.iloc[idx] > self.df.high.iloc[b[1]]:
                    bos.append((idx, "BOS_UP"))

                if self.df.close.iloc[idx] < self.df.low.iloc[c[1]]:
                    choch.append((idx, "CHOCH_DOWN"))

            elif trend == "DOWN":
                if self.df.close.iloc[idx] < self.df.low.iloc[b[1]]:
                    bos.append((idx, "BOS_DOWN"))

                if self.df.close.iloc[idx] > self.df.high.iloc[c[1]]:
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
                for j in range(i + 1, len(self.df)):
                    if self.df.low.iloc[j] <= low:
                        filled = True
                        break

                if not filled:
                    fvgs.append(
                        ("BULL", i-2, i, low, high)
                    )

            if k1.low > k3.high:
                low = k3.high
                high = k1.low

                filled = False
                for j in range(i + 1, len(self.df)):
                    if self.df.high.iloc[j] >= high:
                        filled = True
                        break

                if not filled:
                    fvgs.append(
                        ("BEAR", i-2, i, low, high)
                    )

        return fvgs

    def detect_order_blocks(self, bos):
        obs = []

        for idx, bos_type in bos:

            if bos_type == "BOS_UP":
                for j in range(max(0, idx-10), idx):
                    if self.df.close.iloc[j] < self.df.open.iloc[j]:
                        obs.append(
                            ("BULL_OB", j,
                             self.df.low.iloc[j],
                             self.df.high.iloc[j])
                        )

            if bos_type == "BOS_DOWN":
                for j in range(max(0, idx-10), idx):
                    if self.df.close.iloc[j] > self.df.open.iloc[j]:
                        obs.append(
                            ("BEAR_OB", j,
                             self.df.low.iloc[j],
                             self.df.high.iloc[j])
                        )

        return obs


def load_stock(
        host,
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
    SELECT *
    FROM stock
    WHERE code='{code}'
    ORDER BY date
    """

    df = pd.read_sql(sql, conn)
    conn.close()
    print(df)
    return df


def render_html(df, bos, choch, fvgs, obs, output_file):

    x = df["date"].astype(str).tolist()

    k = (
        Kline()
        .add_xaxis(x)
        .add_yaxis(
            "K线",
            df[["open", "close", "low", "high"]].values.tolist()
        )
        .set_global_opts(
            title_opts=opts.TitleOpts(
                title="ICT Analyzer"
            ),
            datazoom_opts=[
                opts.DataZoomOpts(type_="inside"),
                opts.DataZoomOpts()
            ]
        )
    )

    volume = (
        Bar()
        .add_xaxis(x)
        .add_yaxis(
            "Volume",
            df["volume"].tolist(),
            label_opts=opts.LabelOpts(is_show=False)
        )
    )

    grid = Grid()

    grid.add(
        k,
        grid_opts=opts.GridOpts(
            pos_left="5%",
            pos_right="5%",
            height="65%"
        )
    )

    grid.add(
        volume,
        grid_opts=opts.GridOpts(
            pos_top="75%",
            height="15%"
        )
    )

    grid.render(output_file)


if __name__ == "__main__":

    CODE = "sh603203"

    df = load_stock(
        host="localhost",
        user="root",
        password="chen",
        database="gp",
        code=CODE
    )

    analyzer = ICTAnalyzer(df)

    bos, choch = analyzer.detect_bos_choch()

    fvgs = analyzer.detect_fvg()

    obs = analyzer.detect_order_blocks(bos)

    os.makedirs("output", exist_ok=True)
    print( bos,
        choch,
        fvgs,
        obs)
    render_html(
        df,
        bos,
        choch,
        fvgs,
        obs,
        f"C:/Users/cyw/Desktop/jupyternotebook/git-python/GP/测试通达信/{CODE}_ict.html"
    )

    print("Done")
