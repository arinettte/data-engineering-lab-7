"""Общие настройки, валидация сообщений, пути и каталог ДЗ 6."""
import csv
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RUN = os.environ.get("LAB7_RUN", "default")
if not re.fullmatch(r"[a-z][a-z0-9_]{0,39}", RUN):
    raise ValueError("LAB7_RUN: строчная латинская буква, далее a-z/0-9/_ (до 40)")
SUFFIX = "" if RUN == "default" else "_" + RUN
V_TOPIC, A_TOPIC = "vacancies" + SUFFIX, "answers" + SUFFIX
DECISION_GROUP, SINK_GROUP = "lab7-decision" + SUFFIX, "lab7-sink" + SUFFIX
ANSWER_TABLE = "lake.lab7_answers" + SUFFIX
SOURCE_TABLE = "lake.silver"
LAB6_STATE = Path(os.environ.get("LAB6_STATE", "~/projects/data-engineering-lab-6/work/local/default")).expanduser().resolve()
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
KAFKA_CONTAINER = os.environ.get("KAFKA_CONTAINER", "lab7-kafka")
MODEL = os.environ.get("LAB7_MODEL", "laya:322m-multilingual-bf16")
ENDPOINT = os.environ.get("OLLAMA_URL", "http://127.0.0.1:11434").rstrip("/") + "/v1/systemone"
RESULTS, OUTPUTS, WORK = (ROOT / p / RUN for p in ("results", "outputs", "work"))
INPUT = WORK / "vacancies.jsonl"
MANIFEST = RESULTS / "selection.csv"
ANSWER_FIELDS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]
GRADE = ("junior", "middle", "senior", "lead")
FORMATS = ("офис", "гибрид", "удалённо", "не указано")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def ensure_dirs():
    for p in (RESULTS, OUTPUTS, WORK):
        p.mkdir(parents=True, exist_ok=True)


def dump_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_csv(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def emit(**fields):
    print(json.dumps({"at": now(), **fields}, ensure_ascii=False), flush=True)


def load_input():
    rows = [json.loads(x) for x in INPUT.read_text(encoding="utf-8").splitlines() if x]
    if len(rows) < 150 or len({r["vacancy_id"] for r in rows}) != len(rows):
        raise RuntimeError("Некорректная подготовленная выборка")
    return rows


def ids():
    return {r["vacancy_id"] for r in load_input()}


def validate(kind, payload):
    from jsonschema import Draft202012Validator, FormatChecker
    schema = read_json(ROOT / "schemas" / (kind + ".json"))
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(payload)
    field = "sent_at" if kind == "vacancies" else "answered_at"
    raw = payload[field]
    if "T" not in raw or datetime.fromisoformat(raw.replace("Z", "+00:00")).tzinfo is None:
        raise ValueError(f"{field}: требуется ISO 8601 с часовым поясом")


def catalog():
    from pyiceberg.catalog import load_catalog
    db = LAB6_STATE / "catalog.db"
    if not db.is_file():
        raise FileNotFoundError(f"Не найден каталог ДЗ 6: {db}")
    return load_catalog(
        "lab6", type="sql", uri=f"sqlite:///{db}",
        warehouse=(LAB6_STATE / "warehouse").as_uri(),
        **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"}
    )
