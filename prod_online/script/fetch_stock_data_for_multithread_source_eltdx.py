#!/usr/bin/env python
# -*- coding: utf-8 -*-
# @Time : 2026/2/24 10:16
# @Author : chenyanwen
# @email:1183445504@qq.com
import time
import sys
import os
import math

sys.path.append(
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), "../../")
    )
)
import akshare as ak
import pandas as pd
import numpy as np
import tqdm
import random
from eltdx import TdxClient
from concurrent.futures import ThreadPoolExecutor, as_completed
from sqlalchemy import create_engine
from datetime import datetime
from dateutil.relativedelta import relativedelta
import pymysql
import logging
import prod_online.config.utils as utils
# ==============================
# 日志配置
# ==============================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# ==============================
# 日期范围
# ==============================
today = datetime.today().replace(hour=0, minute=0, second=0, microsecond=0)
one_year_ago = today - relativedelta(years=1)

start_date = one_year_ago.strftime("%Y%m%d")
end_date = today.strftime("%Y%m%d")

logger.info(f"当前日期：{end_date}")
logger.info(f"近一年起始日期：{start_date}")
client=TdxClient()
# ==============================
# 数据库连接
# ==============================
engine = create_engine("mysql+pymysql://root:chen@127.0.0.1:3306/gp")

conn = pymysql.connect(
    host='127.0.0.1',
    user='root',
    password='chen',
    database='gp',
    autocommit=False
)

cursor = conn.cursor()
def toSql(sql: str, rows: list):
    try:
        cursor.executemany(sql, rows)
        conn.commit()
    except Exception as e:
        conn.rollback()
        logger.error(f"数据库写入失败: {e}")
        raise


# ==============================
# 获取实时股票列表
# ==============================
def get_today_data():
    df = ak.stock_zh_a_spot()

    df["代码"] = df["代码"].astype(str)
    df["名称"] = df["名称"].astype(str)

    # 排除科创板
    df = df.loc[~df["代码"].str.startswith(("bj", "sh688", "sh689", "sz688", "sz689"))]

    # 排除ST
    df = df.loc[~df["名称"].str.contains("ST")]

    return df


# ==============================
# 单只股票数据获取（线程执行）
# ==============================
def fetch_stock_data(row, count=242,retry=3):
    symbol = row['full_code']
    name = row['name']
    circulating_shares=row['circulating_shares']
    outstanding_share=row['total_shares']
    print(circulating_shares,outstanding_share)
    # exit()
    qfq = client.get_kline("day",symbol,count=count,adjust="qfq")
    items=qfq.bars
    ls=[]
    for item in items:
        date=item.time.strftime("%Y-%m-%d")
        open=item.open
        high=item.high
        low=item.low
        close=item.close
        volume=item.volume_raw
        amount=item.amount_raw
        code=symbol
        name=name
        one={
            "date":date,
            "open":open,
            "high":high,
            "low":low,
            "close":close,
            "volume":volume,
            "amount":amount,
            "outstanding_share":circulating_shares,
            "turnover":round(amount/outstanding_share,2),
            "code":code,
            "name":name
        }
        ls.append(one)
    return pd.DataFrame(ls)

def get_all_circulating_shares(dfls):
    cnt=dfls.shape[0]
    cts=500
    fetch_cnt=math.ceil(cnt/cts)
    df_ls=[]
    for i in tqdm.tqdm(range(fetch_cnt), desc="获取流通股数", unit="stock"):
        start=i*cts
        end=(i+1)*cts
        df=dfls[start:end]
        codes=df['代码'].tolist()
        table = client.helpers.stock_profile_table(codes)
        for row in table.rows:
            dt={'full_code':row.full_code, 
                'name':row.name, 
                'last_price':row.last_price, 
                'change_pct':row.change_pct, 
                'amount':row.amount,
                'circulating_shares':row.circulating_shares,
                'total_shares':row.total_shares
            }
            df_ls.append(dt)
    return pd.DataFrame(df_ls)


   

# ==============================
# 主程序
# ==============================
def main():
    today_dt = datetime.today().replace(hour=0, minute=0, second=0, microsecond=0)
    today_str = today_dt.strftime("%Y-%m-%d")
    # today_str ='2026-03-06'
    logger.info(f"当前任务日期: {today_str}")

    today_data_df = get_today_data()

    cirdf=get_all_circulating_shares(today_data_df)
    # print(cirdf.head())
    # exit()
    df_ls=[]
    for index,row in tqdm.tqdm(cirdf.iterrows(),desc="日线数据", unit="stock"):
        df=fetch_stock_data(row)
        df_ls.append(df)
    big_df = pd.concat(df_ls, ignore_index=True)
    print(big_df.tail())
    sql = f"""
    REPLACE INTO gp.stock(`{'`,`'.join(big_df.columns)}`)
    VALUES ({','.join(['%s' for _ in range(big_df.shape[1])])})
    """
    toSql(sql=sql, rows=big_df.values.tolist())

    logger.info("全部入库完成")

    cursor.close()
    conn.close()

if __name__ == '__main__':
    main()