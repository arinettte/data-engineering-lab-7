"""Этап 1: выборка из Iceberg Silver. Ничего не пишет в исходные таблицы."""
import argparse
import hashlib
import json
import re
from datetime import date
from common import INPUT, MANIFEST, RESULTS, SOURCE_TABLE, catalog, dump_json, emit, ensure_dirs, write_csv


def select_latest(rows, limit):
    ordered = sorted(rows, key=lambda r: (r["published_at"] or date.min, r["vacancy_id"]), reverse=True)
    used, out = set(), []
    for r in ordered:
        if r["description"] in used:
            continue
        used.add(r["description"])
        out.append(r)
        if len(out) == limit:
            break
    if len(out) != limit:
        raise ValueError("Недостаточно уникальных описаний")
    if len({r["vacancy_id"] for r in out}) != limit:
        raise ValueError("В выборке повторяется vacancy_id; проверь Silver, не изменяя правило отбора")
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--count", type=int, default=150)
    a = p.parse_args()
    if a.count < 150:
        p.error("минимум 150")
    ensure_dirs()
    if INPUT.exists() or MANIFEST.exists():
        raise SystemExit("Выборка уже существует. Для нового запуска используй LAB7_RUN.")
    table = catalog().load_table(SOURCE_TABLE)
    rows = table.scan(selected_fields=("vacancy_id", "name", "description", "published_at", "role")).to_arrow().to_pylist()
    if any(r["role"] != "Программист, разработчик" or not r["vacancy_id"] or not re.search(r"(?i)(?<![A-Za-z0-9_])(?:go|golang)(?![A-Za-z0-9_])", r["name"] or "") for r in rows):
        raise RuntimeError("Некорректный сегмент/ID в Silver")
    out = select_latest(rows, a.count)
    prepared = []
    manifest = []
    for i, r in enumerate(out, 1):
        if not isinstance(r["description"], str) or not isinstance(r["name"], str):
            raise RuntimeError(f"NULL в name/description у {r['vacancy_id']}; требуется проверка")
        text = r["description"]
        prepared.append({k: r[k] for k in ("vacancy_id", "name", "description")})
        manifest.append({"rank": i, "vacancy_id": r["vacancy_id"],
                         "published_at": r["published_at"].isoformat(), "description_chars": len(text),
                         "description_sha256": hashlib.sha256(text.encode()).hexdigest()})
    INPUT.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in prepared), encoding="utf-8")
    write_csv(MANIFEST, list(manifest[0]), manifest)
    dump_json(RESULTS / "selection_summary.json", {"source": str(table.name()), "location": table.location(),
        "snapshot_id": table.current_snapshot().snapshot_id, "silver_rows": len(rows),
        "selected": len(out), "distinct_ids": len({r["vacancy_id"] for r in out}),
        "distinct_descriptions": len({r["description"] for r in out}),
        "first": manifest[0], "last": manifest[-1]})
    emit(event="prepared", silver_rows=len(rows), selected=len(out), unique_descriptions=len(out),
         newest=str(out[0]["published_at"]), oldest=str(out[-1]["published_at"]))
    print("Манифест:", MANIFEST)
    for r in manifest[:5]:
        print(r)


if __name__ == "__main__":
    main()
