"""Одна партиция в каждом топике; синхронное подтверждение доставки/offset."""
import json
from common import BOOTSTRAP, validate


def producer():
    from confluent_kafka import Producer
    return Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
                     "enable.idempotence": True, "message.timeout.ms": 60000})


def consumer(group):
    from confluent_kafka import Consumer
    return Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group,
                     "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "enable.auto.offset.store": False, "max.poll.interval.ms": 3600000,
                     "allow.auto.create.topics": False})


def send(p, topic, kind, payload):
    validate(kind, payload)
    result = []
    p.produce(topic, key=str(payload["vacancy_id"]).encode(),
              value=json.dumps(payload, ensure_ascii=False).encode(),
              on_delivery=lambda error, msg: result.append((error, msg)))
    if p.flush(65) or len(result) != 1 or result[0][0] is not None:
        raise RuntimeError(f"Не подтверждена доставка в {topic}: {result}")
    return result[0][1].offset()


def decode(msg, kind):
    if msg.error():
        raise RuntimeError(str(msg.error()))
    data = json.loads(msg.value())
    validate(kind, data)
    if msg.key() != str(data["vacancy_id"]).encode():
        raise RuntimeError("Ключ Kafka не совпадает с vacancy_id")
    return data


def commit(c, msg):
    offsets = c.commit(message=msg, asynchronous=False)
    if not offsets or any(tp.error is not None for tp in offsets):
        raise RuntimeError(f"Ошибка commit offset: {offsets}")


def watermark(topic):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "lab7-inspector",
                  "enable.auto.commit": False})
    try:
        return c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10, cached=False)
    finally:
        c.close()
