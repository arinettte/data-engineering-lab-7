"""Входная consumer group, вызов модели, ответ, только затем commit offset."""
import argparse
import time
from common import (A_TOPIC, DECISION_GROUP, MODEL, RESULTS, WORK, V_TOPIC, now,
                    dump_json, emit, ensure_dirs, load_input, read_json)
from kafka_io import consumer, producer, send, decode, commit
from model import classify, CHUNK_CHARS, OVERLAP


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--pause-after", type=int, default=0,
                   help="Пауза после подтверждённого offset для внешнего SIGKILL")
    p.add_argument("--expect-offset", type=int, default=None)
    a = p.parse_args()
    ensure_dirs()
    expected = load_input()
    policy = read_json(RESULTS/"decision_policy.json")
    if policy["model"] != MODEL or policy["chunk_chars"] != CHUNK_CHARS or policy["overlap_chars"] != OVERLAP:
        raise RuntimeError("Параметры отличаются от проверенных в benchmark")
    c, out = consumer(DECISION_GROUP), producer()
    c.subscribe([V_TOPIC])
    emit(event="decision_start", group=DECISION_GROUP, mode=policy["mode"], model=MODEL)
    first = True
    processed = 0
    last = time.monotonic()
    try:
        while True:
            msg = c.poll(1)
            if msg is None:
                if time.monotonic() - last > 120:
                    raise TimeoutError("Нет входных сообщений 120 с")
                continue
            row = decode(msg, "vacancies")
            offset = msg.offset()
            if not 0 <= offset < len(expected) or expected[offset]["vacancy_id"] != row["vacancy_id"]:
                raise RuntimeError("Вход не соответствует манифесту")
            if first:
                emit(event="first_received", offset=offset, vacancy_id=row["vacancy_id"])
                dump_json(WORK/("resume.json" if a.expect_offset is not None else "first.json"),
                          {"offset": offset, "vacancy_id": row["vacancy_id"], "at": now()})
                if a.expect_offset is not None and offset != a.expect_offset:
                    raise RuntimeError(f"Ожидался offset {a.expect_offset}, получен {offset}")
                first = False
            result = classify(row, policy["mode"])
            answer = {"vacancy_id": row["vacancy_id"], "grade": result["grade"],
                      "work_format": result["work_format"], "model": MODEL, "answered_at": now()}
            answer_offset = send(out, A_TOPIC, "answers", answer)
            # При сбое между send и commit возможна повторная доставка; sink идемпотентен.
            commit(c, msg)
            processed += 1
            next_offset = offset + 1
            emit(event="processed", vacancy_id=row["vacancy_id"], input_offset=offset,
                 committed_next_offset=next_offset, answer_offset=answer_offset,
                 grade=answer["grade"], work_format=answer["work_format"],
                 calls=result["chunks"], inference_seconds=round(result["seconds"], 6))
            if a.pause_after and next_offset == a.pause_after:
                dump_json(WORK/"checkpoint.json", {"committed_next_offset": next_offset, "processed": processed, "at": now()})
                emit(event="checkpoint_ready", next_offset=next_offset, instruction="external SIGKILL")
                while True:
                    time.sleep(1)
            if next_offset == len(expected):
                emit(event="decision_done", processed_this_process=processed, committed_next_offset=next_offset)
                return
            last = time.monotonic()
    finally:
        c.close()


if __name__ == "__main__":
    main()
