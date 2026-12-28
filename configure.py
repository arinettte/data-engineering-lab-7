"""Фиксируем выбор нарезки после просмотра результатов benchmark."""
import argparse
from common import MODEL, RESULTS, dump_json, read_json, emit
from model import CHUNK_CHARS, OVERLAP


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=("full", "chunks"), required=True)
    p.add_argument("--reason", required=True)
    a = p.parse_args()
    if not a.reason.strip() or "ЗАМЕНИТЬ" in a.reason:
        p.error("Нужно фактическое обоснование по результатам benchmark")
    summary = read_json(RESULTS/"benchmark_summary.json")
    if summary["n"] != 20 or summary["model"] != MODEL:
        raise RuntimeError("Нужен предварительный эксперимент на 20 вакансиях той же моделью")
    if (summary["chunks_errors"] and a.mode == "chunks") or (summary["full_errors"] and a.mode == "full"):
        raise RuntimeError("Выбранный режим дал ошибки, проверь benchmark")
    data = {"model": MODEL, "mode": a.mode, "reason": a.reason, "chunk_chars": CHUNK_CHARS, "overlap_chars": OVERLAP}
    dump_json(RESULTS/"decision_policy.json", data)
    emit(event="policy", **data)


if __name__ == "__main__":
    main()
