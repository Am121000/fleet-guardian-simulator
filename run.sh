#!/usr/bin/env bash
# Fleet Guardian data simulator launcher.
#   ./run.sh            run (reads .env if present; default OUTPUT=http -> http://localhost:8000)
#   ./run.sh stdout     print messages to the terminal (debug), e.g. ./run.sh stdout --ticks 5
#   ./run.sh test       run the test suite
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

if [ ! -x "$ROOT/.venv/bin/python" ]; then
  echo "Creating virtualenv..."
  python3 -m venv "$ROOT/.venv"
fi
PY="$ROOT/.venv/bin/python"

# Install/refresh dependencies when the requirements change (or the last install failed).
STAMP="$ROOT/.venv/.requirements.sha"
WANT="$("$PY" -c 'import hashlib,sys; print(hashlib.sha1(b"".join(open(f,"rb").read() for f in sys.argv[1:])).hexdigest())' "$ROOT/requirements.txt" "$ROOT/requirements-dev.txt")"
if [ ! -f "$STAMP" ] || [ "$(cat "$STAMP")" != "$WANT" ]; then
  echo "Installing dependencies (Ctrl-C and re-run is safe)..."
  "$PY" -m pip install --disable-pip-version-check --default-timeout 60 --retries 8 -r "$ROOT/requirements-dev.txt"
  echo "$WANT" > "$STAMP"
fi

MODE="${1:-run}"
case "$MODE" in
  test)
    exec "$PY" -m pytest -q tests
    ;;
  stdout)
    shift
    if [ -f "$ROOT/.env" ]; then set -a; . "$ROOT/.env"; set +a; fi
    export OUTPUT=stdout
    exec "$PY" main.py "$@"
    ;;
  run)
    if [ -f "$ROOT/.env" ]; then set -a; . "$ROOT/.env"; set +a; fi
    exec "$PY" main.py
    ;;
  *)
    echo "Usage: $0 [run|stdout|test]" >&2
    exit 2
    ;;
esac
