"""Этап 4: одна воспроизводимая попытка с принудительной остановкой.
Все журналы — реальные stdout/stderr дочерних процессов. Никаких сбросов offset.
"""
import argparse
import csv
import subprocess
import sys
import time
from common import (A_TOPIC, ANSWER_TABLE, DECISION_GROUP, KAFKA_CONTAINER, OUTPUTS,
                    RESULTS, ROOT, SINK_GROUP, V_TOPIC, WORK, catalog, dump_json, emit,
                    ensure_dirs, load_input, now, read_json)
from kafka_io import watermark

INTERVAL = 5


def group_stats(group, topic):
    cmd = ["docker", "exec", KAFKA_CONTAINER, "/opt/kafka/bin/kafka-consumer-groups.sh",
           "--bootstrap-server", "localhost:9092", "--describe", "--group", group]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=35)
    text = r.stdout + r.stderr
    with (OUTPUTS/"consumer_groups.txt").open("a", encoding="utf-8") as f:
        f.write(f"\n{now()} $ {' '.join(cmd)}\n{text}\n")
    for line in r.stdout.splitlines():
        fields = line.split()
        if len(fields) >= 6 and fields[0] == group and fields[1] == topic and fields[2] == "0":
            try:
                return int(fields[3]), int(fields[4]), int(fields[5])
            except ValueError:
                pass
    return None, None, None


def sample(phase, n, t0):
    offset, end, lag = group_stats(DECISION_GROUP, V_TOPIC)
    sink_rows = None
    if (WORK/"sink_progress.json").exists():
        sink_rows = read_json(WORK/"sink_progress.json")["rows"]
    row = {"observed_at": now(), "elapsed_seconds": round(time.monotonic()-t0, 3),
           "phase": phase, "decision_offset": offset, "vacancies_end": end,
           "decision_lag": lag, "iceberg_rows": sink_rows,
           "end_to_end_backlog": n-sink_rows if sink_rows is not None else None}
    path = RESULTS/"metrics.csv"
    exists = path.exists()
    with path.open("a", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if not exists:
            w.writeheader()
        w.writerow(row)
    emit(event="metrics", **row)
    return row


def start(script, logname, *args):
    path = OUTPUTS/logname
    if path.exists():
        raise RuntimeError(f"Журнал уже существует: {path}")
    with path.open("w", encoding="utf-8") as log:
        proc = subprocess.Popen([sys.executable, "-u", str(ROOT/script), *map(str, args)],
                                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    emit(event="process_started", script=script, pid=proc.pid, log=path.name)
    return proc


def assert_alive(proc, label):
    if proc.poll() is not None:
        raise RuntimeError(f"{label} завершился преждевременно: {proc.returncode}. Проверь журнал.")


def wait_ok(proc, label, timeout=None):
    code = proc.wait(timeout=timeout)
    if code != 0:
        raise RuntimeError(f"{label} завершился с кодом {code}. Проверь журнал.")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--pause-seconds", type=int, default=120)
    p.add_argument("--checkpoint", type=int, default=75)
    a = p.parse_args()
    if a.pause_seconds < 1:
        p.error("pause-seconds >= 1; для сдачи 120")
    ensure_dirs()
    rows = load_input()
    n = len(rows)
    if not 0 < a.checkpoint < n:
        p.error("checkpoint должен быть внутри выборки")
    read_json(RESULTS/"decision_policy.json")
    if catalog().table_exists(ANSWER_TABLE) or (RESULTS/"metrics.csv").exists() or any((WORK/x).exists() for x in
            ("checkpoint.json", "model_done.json", "sink_progress.json", "resume.json", "first.json")):
        raise RuntimeError("Запуск уже начат; не очищаем данные/offset. Для новой попытки новый LAB7_RUN.")
    for topic in (V_TOPIC,A_TOPIC):
        if watermark(topic) != (0, 0):
            raise RuntimeError(f"Топик {topic} не пуст: новый LAB7_RUN")
    procs = []
    try:
        # Producer отправляет весь батч: сразу виден backlog. Sink ждёт ответы.
        sink = start("sink.py", "sink.txt"); procs.append(sink)
        producer = start("producer.py", "producer.txt"); procs.append(producer)
        wait_ok(producer, "Producer", timeout=300)
        assert_alive(sink, "Sink")
        if watermark(V_TOPIC) != (0, n):
            raise RuntimeError("Число сообщений в Kafka не равно выборке")
        emit(event="producer_verified", queued=n, topic=V_TOPIC)
        t0 = time.monotonic()
        initial = start("decision_service.py","decision_before.txt","--pause-after",a.checkpoint)
        procs.append(initial)
        while not (WORK/"checkpoint.json").exists():
            assert_alive(initial, "Decision Service")
            assert_alive(sink, "Sink")
            sample("before_stop", n, t0)
            time.sleep(INTERVAL)
        check = read_json(WORK/"checkpoint.json")
        if check["committed_next_offset"] != a.checkpoint:
            raise RuntimeError("Неверный checkpoint")
        # SIGKILL именно процесса модели, не Kafka/Ollama/Sink.
        before = sample("checkpoint", n, t0)
        if before["decision_offset"] != a.checkpoint or before["decision_lag"] != n-a.checkpoint:
            raise RuntimeError("CLI Kafka не подтвердил checkpoint")
        killed_at = time.monotonic()
        initial.kill()
        rc = initial.wait(timeout=10)
        if rc != -9:
            raise RuntimeError(f"Ожидался SIGKILL (-9), получен {rc}")
        emit(event="forced_stop", pid=initial.pid, returncode=rc, committed_offset=a.checkpoint)
        # Запланированная пауза с регулярными измерениями.
        while time.monotonic()-killed_at < a.pause_seconds:
            assert_alive(sink, "Sink")
            paused = sample("stopped", n, t0)
            if paused["decision_offset"] is not None and (paused["decision_offset"] != a.checkpoint or paused["decision_lag"] != n-a.checkpoint):
                raise RuntimeError("Offset/LAG изменились в отсутствие Decision Service")
            remain = a.pause_seconds - (time.monotonic()-killed_at)
            if remain > 0:
                time.sleep(min(INTERVAL, remain))
        downtime = time.monotonic()-killed_at
        resumed = start("decision_service.py", "decision_after.txt", "--expect-offset", a.checkpoint)
        procs.append(resumed)
        emit(event="restart", same_group=DECISION_GROUP, pause_seconds=round(downtime,3), expected_offset=a.checkpoint)
        while resumed.poll() is None:
            assert_alive(sink, "Sink")
            sample("after_restart", n, t0)
            time.sleep(INTERVAL)
        wait_ok(resumed, "Decision Service после рестарта")
        model_elapsed = time.monotonic()-t0
        resume = read_json(WORK/"resume.json")
        if resume["offset"] != a.checkpoint:
            raise RuntimeError("Рестарт не подтвердил нужный offset")
        dump_json(WORK/"model_done.json", {"at": now()})
        wait_ok(sink, "Sink", timeout=120)
        final = sample("completed", n, t0)
        elapsed = time.monotonic()-t0
        so, se, sl = group_stats(SINK_GROUP, A_TOPIC)
        if final["decision_lag"] != 0 or final["decision_offset"] != n or final["iceberg_rows"] != n or sl != 0:
            raise RuntimeError("Поток завершился не полностью")
        active = model_elapsed - downtime
        summary = {"sent": n, "checkpoint": a.checkpoint, "killed_returncode": rc,
            "resumed_offset": resume["offset"], "resumed_vacancy_id": resume["vacancy_id"],
            "first_before_offset": read_json(WORK/"first.json")["offset"],
            "pause_seconds": round(downtime,3), "decision_elapsed_seconds": round(model_elapsed,3),
            "active_seconds_excluding_pause": round(active,3),
            "active_vacancies_per_minute": round(n*60/active,3),
            "end_to_end_seconds_from_decision_start": round(elapsed,3),
            "overall_vacancies_per_minute": round(n*60/elapsed,3),
            "initial_lag_before_decision": n, "lag_at_stop": before["decision_lag"],
            "final_decision_lag": final["decision_lag"], "final_sink_lag": sl,
            "sink_offset": so, "answers_end": se, "iceberg_rows": n}
        dump_json(RESULTS/"pipeline_summary.json", summary)
        emit(event="pipeline_done", **summary)
    finally:
        for proc in reversed(procs):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


if __name__ == "__main__":
    main()
