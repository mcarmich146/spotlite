#!/bin/zsh
# Launch on loopback. Ctrl-C stops the server.
set -e
cd "${0:A:h}"
ROOT="$PWD"
PYTHON="${SPOTLITE_PYTHON:-$ROOT/.venv/bin/python}"
if [[ ! -x "$PYTHON" ]]; then
  echo "Create .venv and install the lab: python3.12 -m venv .venv && .venv/bin/python -m pip install -e '.[lab]'"
  exit 1
fi
if [[ "${1:-}" == "--configure" ]]; then
  exec "$PYTHON" -m spotlite.lab.credentials
fi
LAB_ROOT="${SPOTLITE_LAB_ROOT:-$ROOT/runtime/synthetic-lab}"
if [[ -z "${SPOTLITE_LAB_ROOT:-}" && -f "$ROOT/runtime/lab/manifest.json" ]]; then
  LAB_ROOT="$ROOT/runtime/lab"
fi
if [[ "${1:-}" == "--find-l1c-demo" ]]; then
  LAB_ROOT="${SPOTLITE_LAB_ROOT:-$ROOT/runtime/lab}"
elif [[ ! -e "$LAB_ROOT" ]]; then
  echo "Staging entirely generated demo data (no external projects or credentials)..."
  "$PYTHON" -m spotlite.lab.synthetic --output "$LAB_ROOT"
fi
PORT="${SPOTLITE_LAB_PORT:-8797}"
typeset -a args
args=(--root "$LAB_ROOT" --port "$PORT")
if [[ -n "${SPOTLITE_ENV_FILE:-}" ]]; then
  args+=(--env-file "$SPOTLITE_ENV_FILE")
elif [[ -f "$ROOT/.env" ]]; then
  args+=(--env-file "$ROOT/.env")
fi
LANDING=""
if [[ "${1:-}" == "--find-l1c-demo" ]]; then
  LANDING="#l1c"
  args+=(--find-l1c-demo)
  echo "Searching for qualifying L1C strips or resuming existing checks. This cannot submit an order."
fi
echo "Spotlite Lab: http://127.0.0.1:$PORT/$LANDING"
echo "Private loopback service; Control-C stops it."
# Launch browser on the user's Mac only after the service starts listening.
(
  for i in {1..40}; do
    if curl -fsS --max-time 1 "http://127.0.0.1:$PORT/" >/dev/null 2>&1; then
      entry="$LAB_ROOT/l1c/open-$PORT.html"
      if [[ -f "$entry" && ! -L "$entry" ]]; then
        open "$entry"
      else
        open "http://127.0.0.1:$PORT/$LANDING"
      fi
      break
    fi
    sleep 0.5
  done
) &
exec "$PYTHON" -m spotlite.lab.server "${args[@]}"
