import csv
import json
from pathlib import Path

import matplotlib.pyplot as plt

path = Path("results/default")

with (path / "metrics.csv").open(encoding="utf-8") as f:
    metrics = list(csv.DictReader(f))

with (path / "pipeline_summary.json").open(encoding="utf-8") as f:
    summary = json.load(f)

# Время, лаг Kafka и количество записей в Iceberg
t = [0] + [float(r["elapsed_seconds"]) for r in metrics]
lag = [summary["initial_lag_before_decision"]] + [
    int(r["decision_lag"]) for r in metrics
]
rows = [0] + [int(r["iceberg_rows"]) for r in metrics]

# Начало и конец остановки сервиса
stop = next(
    float(r["elapsed_seconds"])
    for r in metrics
    if r["phase"] == "checkpoint"
)
restart = stop + summary["pause_seconds"]

# Построение графика
fig, ax = plt.subplots(figsize=(9, 3.2))

ax.plot(t, lag, color="#245b8d", linewidth=2,
        label="Лаг группы lab7-decision")

ax.plot(t, rows, color="#388052", linewidth=2,
        label="Строки в Iceberg")

ax.axvspan(stop, restart, color="#e6b966", alpha=0.25,
           label="Остановка сервиса")

ax.set_xlabel("Время с запуска Decision Service, с")
ax.set_ylabel("Количество")
ax.set_xlim(left=0)
ax.set_ylim(0, 155)
ax.set_yticks(range(0, 151, 25))
ax.grid(alpha=0.23)

ax.legend(loc="upper center", ncol=3,
          fontsize=9, bbox_to_anchor=(0.5, 1.17))

fig.tight_layout()

output = path / "lag.png"
fig.savefig(output, dpi=200, bbox_inches="tight")
plt.close(fig)

print(f"Количество замеров: {len(metrics)}")
print(f"График сохранён: {output}")
