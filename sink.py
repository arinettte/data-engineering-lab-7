"""Один sink: Iceberg append, проверка ключа, commit только после записи."""
import time
from common import (ANSWER_TABLE, ANSWER_FIELDS, A_TOPIC, SINK_GROUP, WORK, catalog, dump_json,
                    emit, ensure_dirs, ids)
from kafka_io import consumer, decode, commit


def get_table(cat):
    import pyarrow as pa
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, StringType
    arrow = pa.schema([(f, pa.int64() if f == "vacancy_id" else pa.string()) for f in ANSWER_FIELDS])
    schema = Schema(*[NestedField(field_id=i, name=f,
                                  field_type=LongType() if f == "vacancy_id" else StringType(),
                                  required=False) for i, f in enumerate(ANSWER_FIELDS, 1)])
    if cat.table_exists(ANSWER_TABLE):
        t = cat.load_table(ANSWER_TABLE)
    else:
        t = cat.create_table(ANSWER_TABLE, schema, properties={"format-version": "2",
                            "write.parquet.compression-codec": "zstd"})
    return t, arrow


def main():
    import pyarrow as pa
    ensure_dirs()
    expected = ids()
    cat = catalog()
    table, schema = get_table(cat)
    rows = table.scan().to_arrow().to_pylist() if table.current_snapshot() is not None else []
    saved = {r["vacancy_id"]: r for r in rows}
    if len(saved) != len(rows) or not set(saved) <= expected:
        raise RuntimeError("Существующая таблица содержит дубликаты или чужие ID")
    repeats = 0
    emit(event="sink_start", table=ANSWER_TABLE, location=table.location(), existing=len(saved), group=SINK_GROUP)
    def progress():
        dump_json(WORK/"sink_progress.json", {"rows": len(saved), "duplicates_skipped": repeats})
    progress()
    c = consumer(SINK_GROUP)
    c.subscribe([A_TOPIC])
    done_since = None
    try:
        while True:
            msg = c.poll(1)
            if msg is None:
                if (WORK/"model_done.json").exists():
                    done_since = done_since or time.monotonic()
                    if time.monotonic() - done_since >= 5 and len(saved) == len(expected):
                        break
                    if time.monotonic() - done_since >= 30:
                        raise RuntimeError("После завершения модели не хватает ответов")
                continue
            done_since = None
            row = decode(msg, "answers")
            vid = row["vacancy_id"]
            if vid not in expected:
                raise RuntimeError(f"Чужой vacancy_id={vid}")
            if vid in saved:
                repeats += 1
                emit(event="duplicate_skipped", vacancy_id=vid, offset=msg.offset(),
                     different_answer=any(row[k] != saved[vid][k] for k in ("grade", "work_format", "model")))
            else:
                # Один writer, проверка по уже прочитанным durable строкам. При рестарте
                # множество восстанавливается из Iceberg, поэтому replay безопасен.
                table.append(pa.Table.from_pylist([row], schema=schema))
                saved[vid] = row
                emit(event="iceberg_append", vacancy_id=vid, offset=msg.offset(), rows=len(saved))
            commit(c, msg)
            progress()
    finally:
        c.close()
    emit(event="sink_done", rows=len(saved), duplicates_skipped=repeats)


if __name__ == "__main__":
    main()
