#!/usr/bin/env bash
# Check that the revision tables (section 10) of the Chinese and English
# invariants documents describe the same history:
#   - the same number of rows,
#   - the same date and PR on every row, in the same order,
#   - dates in reverse chronological order (newest first) in each file.
#
# Usage: scripts/check-docs-parity.sh [ZH_FILE [EN_FILE]]
set -euo pipefail

zh="${1:-docs/invariants.md}"
en="${2:-docs/en/invariants.md}"

# Print "<date> <pr>" for each row of the table under the "## 10." heading.
rows() {
  awk '
    /^## / { in_section = ($0 ~ /^## 10\./) ; next }
    in_section && /^\| [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] \|/ {
      split($0, cell, " \\| ")
      date = cell[1]; sub(/^\| /, "", date)
      print date, cell[2]
    }
  ' "$1"
}

status=0
zh_rows="$(rows "$zh")"
en_rows="$(rows "$en")"

if [ -z "$zh_rows" ] || [ -z "$en_rows" ]; then
  echo "error: no revision table rows found (zh: '$zh', en: '$en')" >&2
  exit 1
fi

zh_count="$(printf '%s\n' "$zh_rows" | wc -l | tr -d ' ')"
en_count="$(printf '%s\n' "$en_rows" | wc -l | tr -d ' ')"
if [ "$zh_count" != "$en_count" ]; then
  echo "error: revision tables differ in row count: $zh ($zh_count) vs $en ($en_count)" >&2
  status=1
fi

if ! diff <(printf '%s\n' "$zh_rows") <(printf '%s\n' "$en_rows") >/dev/null; then
  echo "error: revision tables differ in date or PR (left: $zh, right: $en):" >&2
  diff <(printf '%s\n' "$zh_rows") <(printf '%s\n' "$en_rows") >&2 || true
  status=1
fi

for pair in "$zh:$zh_rows" "$en:$en_rows"; do
  file="${pair%%:*}"
  data="${pair#*:}"
  if ! printf '%s\n' "$data" | awk -v file="$file" '
    NR > 1 && $1 > prev {
      printf "error: %s: row %d (%s) is newer than the row above it (%s); the table must be newest first\n", file, NR, $1, prev > "/dev/stderr"
      bad = 1
    }
    { prev = $1 }
    END { exit bad }
  '; then
    status=1
  fi
done

if [ "$status" -eq 0 ]; then
  echo "ok: revision tables match ($zh_count rows) and are in reverse chronological order"
fi
exit "$status"
