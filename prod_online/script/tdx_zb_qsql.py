# -*- coding: utf-8 -*-
import sys
import os

sys.path.append(
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), "../../")
    )
)

import tqdm
import pandas as pd
import numpy as np
from sqlalchemy import create_engine
from prod_online.config.feishu_utils import FeishuUtils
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
    #=========================
    # 相对强度
    #=========================

    df["RS"] = (df["close"] / df["index_close"])*1000000

    df["RS_MA52"] = df["RS"].rolling(52).mean()

    df["资金动能"] = (df["RS"] / df["RS_MA52"] - 1) * 10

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
# 飞书写入
# ==========================
FEISHU_APP_TOKEN = "VFjWwh7EAifRtJkSjqvcnjtrnkf"
FEISHU_TABLE_ID = "tblYHgU0agUKqa1a"

SQL_ALL_STOCK = """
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
FROM gp.stock
where `date` >=date_sub(now(),interval 120 day) 
ORDER BY code, date
"""
SQL_INDEX = """
SELECT
    date,
    close AS index_close
FROM gp.stock_index_d
WHERE code='sh000001'
AND date>=date_sub(now(),interval 120 day)
ORDER BY date
"""

def push_results_to_feishu(res: pd.DataFrame) -> None:
    """逐行写入飞书多维表格。"""
    fs_client = FeishuUtils(
        "cli_a9256b2aef7a5cd4",
        "t22QBXS6MVqsXC41GoCDvbxin0tpXyL3",
    )
    ok_count = 0
    for _, row in res.iterrows():
        date_val = row['date']
        if isinstance(date_val, str):
            # 如果是字符串，先转 datetime
            date_obj = pd.to_datetime(date_val)
        else:
            date_obj = date_val
        
        date_obj = pd.to_datetime(date_val)
        timestamp_ms = int(date_obj.timestamp() * 1000)

        dt = {
            "code": str(row["code"]) if pd.notna(row["code"]) else "",
            "name": str(row["name"]) if pd.notna(row["name"]) else "",
            "date": timestamp_ms,
            "close": pd.to_numeric(row["close"], errors="coerce"),
            "MA10": pd.to_numeric(row["MA10"], errors="coerce"),
            "A3": pd.to_numeric(row["A3"], errors="coerce"),
            "资金动能": round(row["资金动能"],2),
            # "amount": pd.to_numeric(row["amount"], errors="coerce"),
        }
        # for key in ("close", "MA10", "A3", "amount"):
        #     if pd.isna(dt[key]):
        #         dt[key] = 0

        if fs_client.insert_table_record(
            app_token=FEISHU_APP_TOKEN,
            table_id=FEISHU_TABLE_ID,
            line=dt,
        ):
            ok_count += 1
    print(f"飞书写入完成: {ok_count}/{len(res)}")


def main():
    print("开始读取数据...")
    all_df = pd.read_sql(SQL_ALL_STOCK, engine)

    index_df = pd.read_sql(SQL_INDEX, engine)

    all_df = all_df.merge(index_df, on="date", how="left")
    print(f"读取完成，共 {len(all_df):,} 条记录")

    result = []
    codes = all_df["code"].unique()
    print(f"股票数量：{len(codes)}")

    for idx, code in tqdm.tqdm(enumerate(codes),total=len(codes),desc="计算信号"):
        # if idx % 500 == 0:
        #     print(f"扫描进度 {idx}/{len(codes)}")

        stock_df = all_df[all_df["code"] == code].copy()
        stock_df = calc_signal(stock_df)
        last_row = stock_df.iloc[-1]
        # print(last_row)
        if (
            bool(last_row["趋势擒龙"])
            and
            pd.notna(last_row["资金动能"])
            and
            last_row["资金动能"] > 0.5
        ):
            result.append({
                "code": last_row["code"],
                "name": last_row["name"],
                "date": last_row["date"],
                "close": round(last_row["close"], 2),
                "MA10": round(last_row["MA10"], 2),
                "A3": int(last_row["A3"]),
                '资金动能':last_row["资金动能"],
                "amount": last_row["amount"],
            })

    res = pd.DataFrame(result)
    if res.empty:
        print("今日无趋势擒龙信号")
        return

    res = res.sort_values("amount", ascending=False)
    print("\n========== 结果 ==========\n")
    print(res)
    push_results_to_feishu(res)
    print(f"\n发现 {len(res)} 只股票")
    print("结果已保存到飞书文档")


if __name__ == "__main__":
    main()