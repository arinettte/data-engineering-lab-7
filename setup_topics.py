"""Два топика, одна партиция, RF=1 для одноузлового учебного брокера."""
from confluent_kafka.admin import AdminClient, NewTopic
from common import BOOTSTRAP, V_TOPIC, A_TOPIC, emit


def main():
    a = AdminClient({"bootstrap.servers": BOOTSTRAP})
    md = a.list_topics(timeout=15)
    missing = [NewTopic(n, num_partitions=1, replication_factor=1,
                        config={"cleanup.policy": "delete", "retention.ms": "604800000"})
               for n in (V_TOPIC, A_TOPIC) if n not in md.topics]
    if missing:
        for n, f in a.create_topics(missing).items():
            f.result(30)
            print("Created:", n)
    md = a.list_topics(timeout=15)
    for n in (V_TOPIC,A_TOPIC):
        if n not in md.topics or len(md.topics[n].partitions)!=1:
            raise RuntimeError(f"Топик {n} отсутствует или число партиций != 1")
        emit(event="topic", name=n, partitions=1)


if __name__ == "__main__":
    main()
