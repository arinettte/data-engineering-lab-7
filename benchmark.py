"""До потока: 20 самых длинных из подготовленных 150, full vs chunks."""
from common import MODEL, RESULTS, dump_json, emit, ensure_dirs, load_input, write_csv
from model import CHUNK_CHARS, OVERLAP, classify


def main():
    ensure_dirs()
    path = RESULTS / "benchmark.csv"
    if path.exists():
        raise SystemExit("benchmark.csv уже существует. Сохрани предыдущий эксперимент или выбери новый LAB7_RUN.")
    rows = sorted(load_input(), key=lambda r: (len(r["description"]), r["vacancy_id"]), reverse=True)[:20]
    # Прогрев вне замеров.
    classify({"name": "Go-разработчик", "description": "Удалённая работа"}, "full", ("work_format",))
    stats, details = [], []
    for i, v in enumerate(rows, 1):
        data = {"vacancy_id": v["vacancy_id"], "description_chars": len(v["description"])}
        rec = dict(data)
        # Чередование порядка снижает систематический эффект прогрева/порядка.
        for mode in (("full", "chunks") if i % 2 else ("chunks", "full")):
            try:
                result = classify(v, mode, ("work_format",))
                rec.update({mode+"_format": result["work_format"], mode+"_seconds": round(result["seconds"], 6),
                            mode+"_calls": result["chunks"], mode+"_error": ""})
                data[mode] = result
            except Exception as e:
                rec.update({mode+"_format": "", mode+"_seconds": "", mode+"_calls": "", mode+"_error": str(e)})
                data[mode] = {"error": str(e)}
        both = not rec["full_error"] and not rec["chunks_error"]
        rec["changed"] = rec["full_format"] != rec["chunks_format"] if both else ""
        rec["time_ratio"] = round(rec["chunks_seconds"]/rec["full_seconds"], 4) if both and rec["full_seconds"] else ""
        stats.append(rec)
        details.append(data)
        print(f"{i}/20 id={v['vacancy_id']} chars={len(v['description'])} full={rec['full_format']} chunks={rec['chunks_format']} ratio={rec['time_ratio']} errors={rec['full_error'] or rec['chunks_error']}", flush=True)
        # Данные пишутся после каждой пары; при сбое сохраняется диагностика.
        keys = ["vacancy_id","description_chars","full_format","full_seconds","full_calls","full_error",
                "chunks_format","chunks_seconds","chunks_calls","chunks_error","changed","time_ratio"]
        write_csv(path, keys, stats)
        dump_json(RESULTS/"benchmark_details.json", details)
    valid = [r for r in stats if r["changed"] != ""]
    full = sum(r["full_seconds"] for r in valid)
    chunk = sum(r["chunks_seconds"] for r in valid)
    summary = {"model": MODEL, "selection": "20 longest descriptions in selected batch", "n": len(stats),
               "paired_success": len(valid), "changed": sum(r["changed"] for r in valid),
               "full_errors": sum(bool(r["full_error"]) for r in stats),
               "chunks_errors": sum(bool(r["chunks_error"]) for r in stats),
               "mean_full_seconds": full/len(valid) if valid else None,
               "mean_chunks_seconds": chunk/len(valid) if valid else None,
               "time_ratio": chunk/full if full else None,
               "chunk_chars": CHUNK_CHARS, "overlap_chars": OVERLAP}
    dump_json(RESULTS/"benchmark_summary.json", summary)
    emit(event="benchmark_done", **summary)
    if len(valid) != 20:
        print("Не все пары успешно обработаны; проверь ошибки и поясни ограничения контекста. Решение не принималось автоматически.")


if __name__ == "__main__":
    main()
