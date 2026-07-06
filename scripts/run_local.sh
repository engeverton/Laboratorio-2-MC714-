#!/usr/bin/env bash
# Executa um dos algoritmos SEM Docker, com N processos Python em localhost.
# Util para desenvolvimento rapido e para maquinas sem Docker.
#
# Uso:
#   ./scripts/run_local.sh lamport [n_nos]
#   ./scripts/run_local.sh ricart  [n_nos]
#   ./scripts/run_local.sh bully   [n_nos]   # o no de maior id morre aos 8s
#
# Ctrl+C encerra todos os processos (trap + kill do process group).

set -euo pipefail

ALGO="${1:?informe: lamport | ricart | bully}"
N="${2:-3}"
BASE_PORT=15500
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

case "$ALGO" in
  lamport) MODULE="lamport.node" ;;
  ricart)  MODULE="ricart_agrawala.node" ;;
  bully)   MODULE="bully.node"; N="${2:-5}" ;;
  *) echo "algoritmo desconhecido: $ALGO"; exit 1 ;;
esac

PEERS=""
for i in $(seq 1 "$N"); do
  PEERS+="${PEERS:+,}${i}:127.0.0.1:$((BASE_PORT + i))"
done

PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null || true; }
trap cleanup EXIT INT TERM

for i in $(seq 1 "$N"); do
  ENV=(NODE_ID="$i" PEERS="$PEERS" PYTHONPATH="$ROOT/src")
  # No Bully, o no de maior id se auto-derruba aos 8s para demonstrar a
  # deteccao de falha + nova eleicao sem intervencao manual.
  if [[ "$ALGO" == "bully" && "$i" == "$N" ]]; then
    ENV+=(DIE_AFTER=8 RUN_FOR=25)
  elif [[ "$ALGO" == "bully" ]]; then
    ENV+=(RUN_FOR=25)
  fi
  env "${ENV[@]}" python3 -u -m "$MODULE" &
  PIDS+=($!)
done

wait
