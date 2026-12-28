# Лабораторная работа 7. Потоковая обработка больших данных

Курс «Инженерия данных», ИТМО. Вариант из [ДЗ 3](https://github.com/arinettte/data-engineering-lab-3) — «Программист, разработчик на Go». Потоковая классификация вакансий из Silver [ДЗ 6](https://github.com/arinettte/data-engineering-lab-6) с помощью Kafka, Ollama и Apache Iceberg.

- [Отчёт по лабораторной работе](report/report_lab7.pdf) 
- [Выгрузка ответов модели](results/default/answers.csv)

## Архитектура

```text
                                           Ollama Laya
                                                ↕
Iceberg Silver → Producer → Kafka vacancies → Decision Service
                                                ↓
                                         Kafka answers
                                                ↓
                                              Sink
                                                ↓
                                       Iceberg lab7_answers
```

Kafka работает в одном Docker-контейнере, модель — отдельно в Ollama на CPU. Ответы записываются в таблицу `lake.lab7_answers` в том же локальном SQLite-каталоге и warehouse, что и таблицы ДЗ 6.

Схемы сообщений: [vacancies](schemas/vacancies.json), [answers](schemas/answers.json). Сервис модели и приёмник подтверждают offset после успешной отправки ответа и записи в Iceberg соответственно. Приёмник исключает повторную запись по `vacancy_id`.

## Окружение

Ubuntu (WSL 2), Python 3.10, Docker, Kafka 4.1.2 (KRaft), PyIceberg 0.12.0, Ollama 0.40.8, Laya 322M Multilingual BF16.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

Необходим существующий локальный каталог ДЗ 6: `~/projects/data-engineering-lab-6/work/local/default/`. Другой путь можно указать через `LAB6_STATE`. Имя каталога — `lab6`. Модель загружается командой:

```bash
ollama pull laya:322m-multilingual-bf16
```

Если сервер Ollama не запущен, выполнить `ollama serve` в отдельном терминале. Kafka использует порт 9092, Ollama — 11434.

## Порядок запуска

Все команды выполняются из корня проекта в Bash.

```bash
bash scripts/run.sh prepare
bash scripts/start_kafka.sh
bash scripts/run.sh setup_topics
bash scripts/run.sh benchmark
```

При подготовке выборки вакансии сортируются по дате публикации и ID по убыванию, удаляются повторы по точному совпадению описания, затем берутся первые 150 записей. В эксперименте сравнивается классификация формата работы по полному тексту и чанкам на 20 самых длинных описаниях выборки.

После изучения результатов benchmark фиксируется решение о нарезке. Для проведённого эксперимента:

```bash
bash scripts/run.sh configure --mode chunks --reason "Изменились 6 из 20 ответов; ручная проверка показала 4 улучшения или допустимых ответа, время выросло на 5,12%."
bash scripts/run.sh pipeline
bash scripts/run.sh verify
```

Pipeline автоматически собирает метрики, принудительно останавливает сервис модели после commit offset 75, ждёт 120 секунд и запускает его в той же группе потребителей. Чанки — 2400 символов с перекрытием 300. Финальная проверка сверяет ID с исходной выборкой и выгружает ответы из Iceberg.

Построение графика динамики лага и количества записей в Iceberg:

```bash
python plot_metrics.py
```

График сохраняется в `results/default/lag.png`.

Для нового эксперимента установить новый `LAB7_RUN` (например, `export LAB7_RUN=retry1`) до этапа prepare. Не сбрасывать offset, не удалять таблицы и не перезаписывать журналы завершённого запуска.

## Результаты

| Показатель | Значение |
|---|---|
| Выбрано вакансий / уникальных описаний | 150 / 150 |
| Эксперимент на длинных текстах | 6 из 20 ответов изменились |
| Среднее время: полный текст / чанки | 1,9744 / 2,0755 с (+5,12%) |
| Остановка / возобновление | offset 75 / 75, пауза 120,002 с |
| Скорость без паузы / с паузой | 27,99 / 20,063 вакансии/мин |
| Лаг группы модели | 150 → 75 → 0 |
| Записано / уникальных ID | 150 / 150 |
| Пропуски / дубликаты | 0 / 0 |

Подробности эксперимента, ручная проверка изменившихся ответов, график лага и скриншоты приведены в отчёте.

## Файлы

| Файл или каталог | Назначение |
|---|---|
| `prepare.py` | Подготовка выборки |
| `model.py`, `benchmark.py`, `configure.py` | Инференс, эксперимент и выбор режима |
| `producer.py`, `decision_service.py`, `sink.py` | Сервисы конвейера |
| `common.py`, `kafka_io.py`, `setup_topics.py` | Конфигурация, каталог и Kafka |
| `pipeline.py`, `verify.py` | Запуск, метрики, тест остановки и проверка |
| `schemas/`, `tests/`, `scripts/` | Схемы, тесты и скрипты запуска |
| `plot_metrics.py` | Визуализация метрик |
| `outputs/default/` | Журналы фактических запусков |
| `results/default/` | Выборка, эксперимент, метрики и ответы |
| `results/screenshots/`, `report/` | Скриншоты и отчёт |

В Git не включаются `work/`, исходные описания вакансий, таблицы Iceberg, SQLite, виртуальное окружение и архивы.
