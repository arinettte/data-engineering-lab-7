"""Producer отправляет подготовленные вакансии по одной, в порядке выборки."""
from common import V_TOPIC, emit, now, load_input, ensure_dirs
from kafka_io import producer, send, watermark


def main():
    ensure_dirs()
    rows = load_input()
    if watermark(V_TOPIC) != (0, 0):
        raise RuntimeError("Топик не пуст; не отправляем выборку повторно. Новый LAB7_RUN для нового эксперимента.")
    p = producer()
    for i, row in enumerate(rows, 1):
        offset = send(p, V_TOPIC, "vacancies", {**row, "sent_at": now()})
        if offset != i - 1:
            raise RuntimeError("Неожиданный offset: топик не пуст или появился другой Producer")
        emit(event="sent", rank=i, vacancy_id=row["vacancy_id"], offset=offset)
    emit(event="producer_done", sent=len(rows), topic=V_TOPIC)


if __name__ == "__main__":
    main()
