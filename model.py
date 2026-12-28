"""Decision API Laya. Чанки, вероятности, детерминированное объединение."""
import json
import math
import time
import urllib.request
from common import ENDPOINT, FORMATS, GRADE, MODEL

CHUNK_CHARS = 2400
OVERLAP = 300
QUESTIONS = {
    "grade": {"type": "choice", "instructions": "Определи грейд целевой вакансии, не грейд коллег. Учитывай название и требования к кандидату.",
              "criteria": {"junior": "Начальный уровень, стажёр, мало опыта",
                           "middle": "Самостоятельный разработчик среднего уровня",
                           "senior": "Старший опытный разработчик, сложные технические задачи",
                           "lead": "Тимлид, технический лидер, руководство командой"}},
    "work_format": {"type": "choice", "instructions": "Определи формат работы именно этой вакансии. Не считай упоминание офиса или удаленной работы явным предложением без подтверждения. Если нет информации, выбери не указано.",
                    "criteria": {"офис": "Постоянная работа в офисе, без удалённого варианта",
                                 "гибрид": "Сочетание офиса и удалённой работы, гибридный график",
                                 "удалённо": "Дистанционная работа, разрешена полностью удалённая работа",
                                 "не указано": "Формат не указан или невозможно определить"}}
}


def split_text(text, size=CHUNK_CHARS, overlap=OVERLAP):
    if size <= overlap or overlap < 0:
        raise ValueError("Размер чанка должен превышать перекрытие")
    if not text:
        return [""]
    chunks, start = [], 0
    while start < len(text):
        end = min(start + size, len(text))
        if end < len(text):
            # Предпочитаем границу слова, если это не делает чанк слишком коротким.
            boundary = max(text.rfind(" ", start + size // 2, end),
                           text.rfind("\n", start + size // 2, end))
            if boundary > start + overlap:
                end = boundary + 1
        chunks.append(text[start:end])
        if end == len(text):
            break
        start = end - overlap
    return chunks


def request_decision(name, description, questions=("grade", "work_format")):
    state = f"Название вакансии: {name}\nОписание вакансии:\n{description}"
    body = {"model": MODEL, "state": state, "questions": {q: QUESTIONS[q] for q in questions}}
    t0 = time.monotonic()
    req = urllib.request.Request(ENDPOINT, data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=240) as r:
        response = json.load(r)
    duration = time.monotonic() - t0
    ans = response["answers"]
    for q in questions:
        allowed = GRADE if q == "grade" else FORMATS
        if ans[q]["choice"] not in allowed or set(ans[q]["probabilities"]) != set(allowed):
            raise ValueError(f"Недопустимый ответ API для {q}: {ans[q]}")
        for v in ans[q]["probabilities"].values():
            if not isinstance(v, (float, int)) or not math.isfinite(v) or not 0 <= v <= 1:
                raise ValueError(f"Недопустимая вероятность для {q}")
    return {"answers": {q: ans[q] for q in questions}, "seconds": duration,
            "input_tokens": response.get("usage", {}).get("input_tokens")}


def merge_answers(parts, questions=("grade", "work_format")):
    out = {}
    if "grade" in questions:
        scores = {g: sum(p["answers"]["grade"]["probabilities"][g] for p in parts) / len(parts) for g in GRADE}
        out["grade"] = max(GRADE, key=scores.get)
    if "work_format" in questions:
        chosen = {p["answers"]["work_format"]["choice"] for p in parts}
        # Гибрид при конфликте с удалённой работой, затем удалённо, офис, неизвестно.
        out["work_format"] = next(x for x in ("гибрид", "удалённо", "офис", "не указано") if x in chosen)
    return out


def classify(vacancy, mode, questions=("grade", "work_format"), infer=request_decision):
    if mode not in ("full", "chunks"):
        raise ValueError("mode: full или chunks")
    texts = [vacancy["description"]] if mode == "full" else split_text(vacancy["description"])
    t0 = time.monotonic()
    parts = [infer(vacancy["name"], t, questions) for t in texts]
    return {**merge_answers(parts, questions), "seconds": time.monotonic()-t0,
            "chunks": len(parts), "details": parts}
