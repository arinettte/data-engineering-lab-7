"""Этап 5: только из Iceberg. Проверка ID, схемы, экспорт ответов."""
from collections import Counter
from common import ANSWER_TABLE, ANSWER_FIELDS, RESULTS, catalog, dump_json, emit, ids, read_json, validate, write_csv


def main():
    expected = ids()
    table = catalog().load_table(ANSWER_TABLE)
    rows = table.scan().to_arrow().to_pylist()
    counts = Counter(r["vacancy_id"] for r in rows)
    missing = sorted(expected-set(counts))
    unexpected = sorted(set(counts)-expected)
    duplicates = {str(k): v for k,v in counts.items() if v > 1}
    invalid = []
    for row in rows:
        try:
            validate("answers", row)
        except Exception as e:
            invalid.append({"vacancy_id": row.get("vacancy_id"), "error": str(e)})
    summary = {"table": str(table.name()), "location": table.location(), "snapshot_id": table.current_snapshot().snapshot_id,
               "expected": len(expected), "rows": len(rows), "distinct_ids": len(counts),
               "missing": missing, "unexpected": unexpected, "duplicates": duplicates, "invalid": invalid,
               "columns": [f.name for f in table.schema().fields],
               "grade_counts": dict(Counter(r["grade"] for r in rows)),
               "work_format_counts": dict(Counter(r["work_format"] for r in rows))}
    good = (len(rows)==len(expected) and not missing and not unexpected and not duplicates and not invalid
            and summary["columns"]==ANSWER_FIELDS)
    summary["ok"] = good
    dump_json(RESULTS/"verification.json", summary)
    emit(event="verification", **summary)
    if not good:
        raise RuntimeError("Проверка не пройдена; диагностический JSON сохранён")
    write_csv(RESULTS/"answers.csv", ANSWER_FIELDS, sorted(rows,key=lambda x:x["vacancy_id"]))
    print("Экспорт из Iceberg:", RESULTS/"answers.csv")


if __name__ == "__main__":
    main()
