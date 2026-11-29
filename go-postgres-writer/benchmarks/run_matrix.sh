#!/bin/bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
python_bin=${PYTHON_BIN:-python3}
output=${1:?Pass a new output directory outside the disposable Docker volume}
mkdir -p "$output"
while read -r trial streams trigger server; do
  file="$output/r$trial-$streams-$trigger-$server.json"
  if [[ -e "$file" ]]; then
    echo "Output exists: $file. Use a fresh directory." >&2
    exit 1
  fi
  "$python_bin" compare.py run --server "$server" --streams "$streams" \
    --trigger "$trigger" --require-overlap --output "$file" </dev/null
done <<'CASES'
1 2 off python
1 2 off go
1 2 on go
1 2 on python
1 4 off go
1 4 off python
1 4 on python
1 4 on go
2 4 on go
2 4 on python
2 4 off python
2 4 off go
2 2 on python
2 2 on go
2 2 off go
2 2 off python
CASES
