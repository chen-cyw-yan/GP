import time
import json
import threading

from sqlalchemy import create_engine

from queue import Queue
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

from eltdx import TdxClient

from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
# =========================
# 数据库配置
# =========================
DB_URL = "mysql+pymysql://root:chen@127.0.0.1:3306/gp"
ENGINE = create_engine(DB_URL)

# =====================================
# Kafka配置
# =====================================

TOPIC_NAME = "stock_trick"

SCHEMA_REGISTRY_URL = "http://localhost:8082"

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

# =====================================
# Avro Schema
# =====================================

TICK_AVRO_SCHEMA = {
    "type": "record",
    "name": "StockTick_Use",
    "namespace": "com.quant.ticks",
    "fields": [
        {"name": "uid", "type": "string"},
        {"name": "code", "type": "string"},
        {"name": "name", "type": "string"},
        {"name": "datetime", "type": "long"},
        {"name": "price", "type": "double"},
        {"name": "volume", "type": "long"},
        {"name": "status", "type": ["null", "string"], "default": None},
        {"name": "side", "type": ["null", "string"], "default": None},
        {"name": "order_count", "type": "int"}
    ]
}

# =====================================
# Kafka初始化
# =====================================

schema_registry_client = SchemaRegistryClient(
    {"url": SCHEMA_REGISTRY_URL}
)

avro_serializer = AvroSerializer(
    schema_registry_client,
    json.dumps(TICK_AVRO_SCHEMA),
    lambda obj, ctx: obj
)

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "client.id": "stock-tick-producer"
})

# =====================================
# 全局队列
# =====================================

tick_queue = Queue(maxsize=5000000)

# =====================================
# Kafka发送线程
# =====================================

def kafka_sender():

    total = 0

    while True:

        try:

            tick = tick_queue.get()

            serialized_value = avro_serializer(
                tick,
                SerializationContext(
                    TOPIC_NAME,
                    MessageField.VALUE
                )
            )

            producer.produce(
                TOPIC_NAME,
                value=serialized_value
            )

            producer.poll(0)

            total += 1

            if total % 1000 == 0:
                print(f"已发送 {total} 条")

        except Exception as e:
            print("Kafka发送异常:", e)


# =====================================
# uid生成
# =====================================

def make_uid(item, code):

    return (
        f"{code}_"
        f"{item.time}_"
        f"{item.price}_"
        f"{item.volume}_"
        f"{getattr(item,'side','')}_"
        f"{getattr(item,'order_count',0)}"
    )


# =====================================
# 构造tick
# =====================================

def build_tick(item, code, name):

    return {
        "uid": make_uid(item, code),

        "code": code,

        "name": name,

        "datetime": int(
            pd.to_datetime(
                item.time
            ).timestamp() * 1000
        ),

        "price": float(item.price),

        "volume": int(item.volume),

        "status": (
            str(getattr(item, "status", ""))
            if getattr(item, "status", None) is not None
            else None
        ),

        "side": (
            str(getattr(item, "side", ""))
            if getattr(item, "side", None) is not None
            else None
        ),

        "order_count": int(
            getattr(item, "order_count", 0)
        )
    }


# =====================================
# 单线程监控一组股票
# =====================================

def realtime_worker(stock_list):

    client = TdxClient()

    seen = set()

    while True:

        try:

            for code, name in stock_list:

                try:

                    page = client.get_trades(
                        code,
                        start=0,
                        count=100
                    )

                    items = list(page.items)

                    items.reverse()

                    for item in items:

                        uid = make_uid(
                            item,
                            code
                        )
                        # time.sleep(1)
                        if uid in seen:
                            continue

                        seen.add(uid)

                        tick = build_tick(
                            item,
                            code,
                            name
                        )

                        tick_queue.put(
                            tick,
                            timeout=1
                        )

                except Exception as e:
                    print(code, e)

        except Exception as e:
            print("线程异常", e)

        time.sleep(1)


# =====================================
# 股票切片
# =====================================

def split_stocks(df, worker_count):

    stocks = list(
        zip(
            df["code"],
            df["name"]
        )
    )

    groups = [
        [] for _ in range(worker_count)
    ]

    for i, stock in enumerate(stocks):

        groups[
            i % worker_count
        ].append(stock)

    return groups

def read_stock_list():
    sql="""select stock_code as code,max(stock_name) as name from gp.stock_abnormal_monitor_analysis group by stock_code"""
    df=pd.read_sql(sql,ENGINE)
    return df
# =====================================
# 启动
# =====================================

def start_realtime(df):

    threading.Thread(
        target=kafka_sender,
        daemon=True
    ).start()

    worker_count = 5

    groups = split_stocks(
        df,
        worker_count
    )

    pool = ThreadPoolExecutor(
        max_workers=worker_count
    )

    for group in groups:

        pool.submit(
            realtime_worker,
            group
        )

    print(
        f"启动完成 "
        f"{worker_count}个采集线程"
    )
    
    while True:
        time.sleep(60)

def main():
    df=read_stock_list()
    start_realtime(df)
if __name__ == '__main__':
    main()