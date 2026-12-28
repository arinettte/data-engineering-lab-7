#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
stage="${1:-}"
shift || true
case "$stage" in prepare|benchmark|configure|setup_topics|pipeline|verify) ;; *) echo "Usage: bash scripts/run.sh {prepare|benchmark|configure|setup_topics|pipeline|verify} [args]"; exit 2;; esac
run="${LAB7_RUN:-default}"
[[ "$run" =~ ^[a-z][a-z0-9_]{0,39}$ ]] || exit 2
mkdir -p "outputs/$run"
log="outputs/$run/$stage.txt"
if [[ -e "$log" ]]; then
  echo "Журнал $log уже существует; сохрани его перед повтором или выбери новый LAB7_RUN." >&2; exit 1
fi
python -u "$stage.py" "$@" 2>&1 | tee "$log"
