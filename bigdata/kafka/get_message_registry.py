import json
from confluent_kafka import Consumer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

# =========================
# Kafka & Schema Registry配置
# =========================
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8082"
TOPIC_NAME = "stock_trick"

# =========================
# Schema Registry Client
# =========================
schema_registry_client = SchemaRegistryClient(
    {"url": SCHEMA_REGISTRY_URL}
)

# =========================
# Avro Deserializer（关键）
# =========================
avro_deserializer = AvroDeserializer(
    schema_registry_client
)

# =========================
# Kafka Consumer配置
# =========================
consumer_conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": "tick-consumer-group",
    "auto.offset.reset": "earliest"
}

consumer = Consumer(consumer_conf)
consumer.subscribe([TOPIC_NAME])

# =========================
# 消费循环
# =========================
def consume():
    print("开始消费 Kafka 数据...")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print(f"消费错误: {msg.error()}")
                continue

            # =========================
            # Avro反序列化（关键步骤）
            # =========================
            data = avro_deserializer(
                msg.value(),
                SerializationContext(msg.topic(), MessageField.VALUE)
            )

            print("收到数据：")
            print(json.dumps(data, ensure_ascii=False, indent=2))

    except KeyboardInterrupt:
        print("停止消费")

    finally:
        consumer.close()


if __name__ == "__main__":
    consume()