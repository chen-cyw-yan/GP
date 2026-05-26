import time
import traceback

import pandas as pd
import numpy as np

from sqlalchemy import create_engine

from eltdx import TdxClient


# =========================
# 配置
# =========================

TRADE_DATE = "2026-05-25"

HOST = "127.0.0.1"
PORT = 3306
USER = "root"
PASSWORD = "chen"
DATABASE = "gp"

OUTPUT_FILE = r"C:\Users\cyw\Desktop\jupyternotebook\git-python\GP\测试通达信\charts\订单流背离扫描.xlsx"

# =========================
# 数据库
# =========================

engine = create_engine(
    f"mysql+pymysql://{USER}:{PASSWORD}@{HOST}:{PORT}/{DATABASE}"
)

# =========================
# 读取股票列表
# =========================

sql = f"""
SELECT DISTINCT
    code,
    name
FROM stock
WHERE date = (
    SELECT MAX(date)
    FROM stock
)
"""

stock_df = pd.read_sql(sql, engine)

print(f"股票数量: {len(stock_df)}")

# =========================
# 结果
# =========================

results = []

# =========================
# 开始扫描
# =========================

with TdxClient() as client:

    for idx, row in stock_df.iterrows():

        code = row["code"]
        name = row["name"]

        try:

            print(
                f"[{idx+1}/{len(stock_df)}] "
                f"{code} {name}"
            )

            # =========================
            # 获取逐笔
            # =========================

            trades = client.get_trades_all(
                code,
                TRADE_DATE
            )

            items = trades.items

            # 无数据
            if not items:
                continue

            # =========================
            # 转DataFrame
            # =========================

            ls = []

            for item in items:

                ls.append([

                    item.time,

                    item.price,

                    item.volume,

                    item.side
                ])

            df = pd.DataFrame(

                ls,

                columns=[
                    "time",
                    "price",
                    "volume",
                    "side"
                ]
            )

            # =========================
            # 过滤异常
            # =========================

            if len(df) < 10:
                continue

            # =========================
            # 主动买卖
            # =========================

            buy_volume = df[
                df["side"] == "buy"
            ]["volume"].sum()

            sell_volume = df[
                df["side"] == "sell"
            ]["volume"].sum()

            total_volume = (
                buy_volume
                + sell_volume
            )

            if total_volume <= 0:
                continue

            # =========================
            # Delta
            # =========================

            delta = (
                buy_volume
                - sell_volume
            )

            delta_ratio = (
                delta / total_volume
            )

            # =========================
            # OHLC
            # =========================

            open_price = df.iloc[0]["price"]

            close_price = df.iloc[-1]["price"]

            high_price = df["price"].max()

            low_price = df["price"].min()

            # =========================
            # 涨跌幅
            # =========================

            price_change = (
                close_price
                - open_price
            ) / open_price

            # =========================
            # 背离
            # =========================

            divergence = (
                np.sign(delta_ratio)
                != np.sign(price_change)
            )

            # =========================
            # 背离强度
            # =========================

            divergence_score = abs(
                delta_ratio
                - price_change
            )

            # =========================
            # 分类
            # =========================

            if (
                delta_ratio > 0
                and price_change < 0
            ):

                signal = "下跌主买"

            elif (
                delta_ratio < 0
                and price_change > 0
            ):

                signal = "上涨主卖"

            elif (
                delta_ratio > 0
                and price_change > 0
            ):

                signal = "共振上涨"

            else:

                signal = "共振下跌"

            # =========================
            # VWAP
            # =========================

            df["amount"] = (
                df["price"]
                * df["volume"]
            )

            vwap = (
                df["amount"].sum()
                / df["volume"].sum()
            )

            # =========================
            # 大单统计
            # =========================

            big_df = df[
                df["volume"] >= 100
            ]

            big_buy = big_df[
                big_df["side"] == "buy"
            ]["volume"].sum()

            big_sell = big_df[
                big_df["side"] == "sell"
            ]["volume"].sum()

            big_delta = (
                big_buy
                - big_sell
            )

            # =========================
            # 保存结果
            # =========================

            results.append({

                "code": code,
                "name": name,

                "open": open_price,
                "close": close_price,

                "high": high_price,
                "low": low_price,

                "price_change": round(
                    price_change * 100,
                    2
                ),

                "buy_volume": buy_volume,
                "sell_volume": sell_volume,

                "delta": delta,

                "delta_ratio": round(
                    delta_ratio,
                    4
                ),

                "divergence_score": round(
                    divergence_score,
                    4
                ),

                "signal": signal,

                "vwap": round(vwap, 3),

                "big_delta": big_delta,

                "trade_count": len(df)
            })

            time.sleep(0.02)

        except Exception as e:

            print(
                f"异常 {code}: {e}"
            )

            traceback.print_exc()

# =========================
# 结果DataFrame
# =========================

result_df = pd.DataFrame(results)

# =========================
# 只保留背离
# =========================

result_df = result_df[

    (
        (result_df["delta_ratio"] > 0)
        &
        (result_df["price_change"] < 0)
    )

    |

    (
        (result_df["delta_ratio"] < 0)
        &
        (result_df["price_change"] > 0)
    )
]

# =========================
# 排序
# =========================

result_df = result_df.sort_values(

    "divergence_score",

    ascending=False
)

# =========================
# 输出
# =========================

print("\n" + "=" * 100)

print("订单流背离Top50")

print("=" * 100)

print(

    result_df[[
        "code",
        "name",

        "price_change",

        "delta_ratio",

        "divergence_score",

        "signal",

        "big_delta"
    ]]

    .head(50)

    .to_string(index=False)
)

# =========================
# 保存Excel
# =========================

result_df.to_excel(

    OUTPUT_FILE,

    index=False
)

print("\n保存完成:")
print(OUTPUT_FILE)