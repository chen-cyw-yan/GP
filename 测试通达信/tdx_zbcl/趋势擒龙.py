# -*- coding: utf-8 -*-

import pandas as pd
import numpy as np
from sqlalchemy import create_engine

# ==========================
# 数据库配置
# ==========================
MYSQL_URL = "mysql+pymysql://root:chen@127.0.0.1:3306/gp"

engine = create_engine(MYSQL_URL)

# ==========================
# BARSLASTCOUNT
# ==========================
def barslastcount(cond):

    cnt = 0
    result = []

    for x in cond:

        if bool(x):
            cnt += 1
        else:
            cnt = 0

        result.append(cnt)

    return pd.Series(result, index=cond.index)


# ==========================
# BARSLAST
# ==========================
def barslast(cond):

    last_true = -1

    result = []

    for i, v in enumerate(cond):

        if bool(v):

            last_true = i
            result.append(0)

        else:

            if last_true == -1:
                result.append(np.nan)
            else:
                result.append(i - last_true)

    return pd.Series(result, index=cond.index)


# ==========================
# 单股计算
# ==========================
def calc_signal(df):

    df = df.sort_values("date").copy()

    # 必须提前创建
    df["趋势擒龙"] = False

    if len(df) < 20:
        return df

    # -----------------------
    # MA
    # -----------------------

    df["MA5"] = df["close"].rolling(5).mean()

    df["MA10"] = df["close"].rolling(10).mean()

    df["MA13"] = df["close"].rolling(13).mean()

    # -----------------------
    # A1
    # C > REF(C,4)
    # -----------------------

    df["A1"] = (
        df["close"]
        >
        df["close"].shift(4)
    )

    # -----------------------
    # BARSLASTCOUNT
    # -----------------------

    df["A1_CNT"] = barslastcount(df["A1"])

    # -----------------------
    # A2
    # -----------------------

    df["A2"] = df["A1_CNT"] == 9

    # -----------------------
    # A3
    # -----------------------

    df["A3"] = barslast(df["A2"])

    # =======================
    # 趋势擒龙
    # =======================

    signal = []

    for i in range(len(df)):

        if i < 15:

            signal.append(False)
            continue

        a3 = df.iloc[i]["A3"]

        if pd.isna(a3):

            signal.append(False)
            continue

        a3 = int(a3)

        c = df.iloc[i]["close"]

        h = df.iloc[i]["high"]

        ma10 = df.iloc[i]["MA10"]

        xgy = False

        try:

            # ------------------
            # 条件1
            # ------------------

            if (
                    1 <= a3 <= 3
                    and c > ma10
                    and h > df.iloc[i - a3]["high"]
                    and df.iloc[i - a3]["close"]
                    <
                    df.iloc[i - a3]["open"]
            ):
                xgy = True

            # ------------------
            # 条件2
            # ------------------

            elif (
                    2 <= a3 <= 4
                    and c > ma10
                    and h > df.iloc[i - a3]["high"]
                    and df.iloc[i - a3 + 1]["close"]
                    <
                    df.iloc[i - a3 + 1]["open"]
            ):
                xgy = True

            # ------------------
            # 条件3
            # ------------------

            elif (
                    3 <= a3 <= 4
                    and c > ma10
                    and h > df.iloc[i - a3]["high"]
                    and df.iloc[i - a3 + 2]["close"]
                    <
                    df.iloc[i - a3 + 2]["open"]
            ):
                xgy = True

            # ------------------
            # 条件4
            # ------------------

            elif (
                    a3 == 5
                    and
                    h >= df["high"].iloc[i - 4:i + 1].max()
                    and
                    c > ma10
            ):
                xgy = True

            # ------------------
            # 最终条件
            # ------------------

            if (
                    xgy
                    and
                    c >= df.iloc[i - 1]["close"]
            ):
                signal.append(True)

            else:

                signal.append(False)

        except:

            signal.append(False)

    df["趋势擒龙"] = signal

    return df


# ==========================
# 读取数据
# ==========================

sql = """
SELECT
    code,
    name,
    date,
    open,
    high,
    low,
    close,
    volume,
    amount
FROM stock
ORDER BY code,date
"""

print("开始读取数据...")

all_df = pd.read_sql(sql, engine)

print(
    f"读取完成，共{len(all_df):,}条记录"
)

# ==========================
# 全市场扫描
# ==========================

result = []

codes = all_df["code"].unique()

print(f"股票数量：{len(codes)}")

for idx, code in enumerate(codes):

    if idx % 500 == 0:

        print(
            f"扫描进度 {idx}/{len(codes)}"
        )

    stock_df = all_df[
        all_df["code"] == code
        ].copy()

    stock_df = calc_signal(stock_df)

    last_row = stock_df.iloc[-1]

    if bool(last_row["趋势擒龙"]):

        result.append({

            "code": last_row["code"],

            "name": last_row["name"],

            "date": last_row["date"],

            "close": round(
                last_row["close"], 2
            ),

            "MA10": round(
                last_row["MA10"], 2
            ),

            "A3": int(
                last_row["A3"]
            ),

            "amount": last_row["amount"]

        })

# ==========================
# 输出
# ==========================

res = pd.DataFrame(result)

if len(res) == 0:

    print("今日无趋势擒龙信号")

else:

    res = res.sort_values(
        "amount",
        ascending=False
    )

    print("\n========== 结果 ==========\n")

    print(res)

    res.to_csv(
        "趋势擒龙结果.csv",
        index=False,
        encoding="utf-8-sig"
    )

    print(
        f"\n发现 {len(res)} 只股票"
    )

    print(
        "结果已保存到：趋势擒龙结果.csv"
    )