#!/usr/bin/env bash
# Check that the Chinese and English product documents stay in step.
#
# 1. Revision tables: the tables under the "## 10." heading of the two
#    invariants documents describe the same history:
#      - the same number of rows,
#      - the same date and PR on every row, in the same order,
#      - dates in reverse chronological order (newest first) in each file.
# 2. Structure: for each document pair (operations guide, invariants,
#    architecture, deployment guide, TODO, README) the two files have the same
#    number of headings and the same number of fenced code blocks. Lines inside
#    a fenced block are never counted as headings.
# 3. Ticket ids: no product document contains an internal ticket id such as
#    SB-12. Readers cannot look those up. Describe the behaviour in words, or
#    point at the GitHub PR (#NNN). The invariant ids the documents define
#    themselves (S6, D6, H2, ...) are fine.
#
# Usage: scripts/check-docs-parity.sh [ZH_INVARIANTS [EN_INVARIANTS]]
#   With no arguments the pairs under $DOCS_ROOT (default: the current
#   directory) are checked. Giving ZH_INVARIANTS and EN_INVARIANTS replaces the
#   invariants pair that the revision-table check reads; the structure and
#   ticket checks still run on the other pairs.
set -euo pipefail
root="${DOCS_ROOT:-.}"
zh="${1:-$root/docs/invariants.md}"
en="${2:-$root/docs/en/invariants.md}"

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

# Print "<headings> <fences>" for a Markdown file. A fence opens with ``` or
# ~~~ (three or more, up to any indent) and closes with the same character at
# least as long. Headings are ATX headings (# to ######) outside fences.
structure() {
  awk '
    {
      line = $0
      stripped = line
      sub(/^[ \t]+/, "", stripped)
      if (match(stripped, /^(```+|~~~+)/)) {
        run_len = RLENGTH
        ch = substr(stripped, 1, 1)
        if (!open) { open = 1; fence_ch = ch; fence_len = run_len; fences++; next }
        rest = substr(stripped, run_len + 1)
        if (ch == fence_ch && run_len >= fence_len && rest ~ /^[ \t]*$/) { open = 0 }
        next
      }
      if (open) next
      heading = line
      sub(/^ ? ? ?/, "", heading)
      if (match(heading, /^#+/) && RLENGTH <= 6) {
        after = substr(heading, RLENGTH + 1, 1)
        if (after == "" || after == " " || after == "\t") headings++
      }
    }
    END {
      if (open) exit 2
      print headings + 0, fences + 0
    }
  ' "$1"
}

status=0

# ---- 1. revision tables ----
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

# ---- 2. headings and fenced code blocks per document pair ----
# "<zh file>|<en file>" relative to the root. The README pair is README.zh.md
# (Chinese) and README.md (English).
pairs=(
  "docs/operations-guide.md|docs/en/operations-guide.md"
  "docs/invariants.md|docs/en/invariants.md"
  "docs/pg-ha-architecture.md|docs/en/pg-ha-architecture.md"
  "docs/deployment-guide.md|docs/en/deployment-guide.md"
  "docs/TODO.md|docs/en/TODO.md"
  "README.zh.md|README.md"
)
# The invariants pair honours the explicit arguments.
structure_status=0
for pair in "${pairs[@]}"; do
  zh_doc="$root/${pair%%|*}"
  en_doc="$root/${pair##*|}"
  if [ "${pair%%|*}" = "docs/invariants.md" ]; then
    zh_doc="$zh"
    en_doc="$en"
  fi
  for f in "$zh_doc" "$en_doc"; do
    if [ ! -f "$f" ]; then
      echo "error: missing document: $f" >&2
      structure_status=1
    fi
  done
  [ -f "$zh_doc" ] && [ -f "$en_doc" ] || continue
  if ! zh_shape="$(structure "$zh_doc")"; then
    echo "error: $zh_doc has an unclosed code fence" >&2
    structure_status=1
    continue
  fi
  if ! en_shape="$(structure "$en_doc")"; then
    echo "error: $en_doc has an unclosed code fence" >&2
    structure_status=1
    continue
  fi
  if [ "$zh_shape" != "$en_shape" ]; then
    echo "error: structure differs (headings fences): $zh_doc ($zh_shape) vs $en_doc ($en_shape)" >&2
    structure_status=1
  fi
done
if [ "$structure_status" -eq 0 ]; then
  echo "ok: every document pair has the same number of headings and fenced code blocks"
else
  status=1
fi

# ---- 3. internal ticket ids ----
ticket_status=0
for pair in "${pairs[@]}"; do
  for f in "$root/${pair%%|*}" "$root/${pair##*|}"; do
    [ -f "$f" ] || continue
    if grep -nE 'SB-[0-9]+' "$f" >/dev/null; then
      grep -nE 'SB-[0-9]+' "$f" | cut -c1-160 | sed "s|^|error: internal ticket id in $f:|" >&2
      ticket_status=1
    fi
  done
done
if [ "$ticket_status" -eq 0 ]; then
  echo "ok: no internal ticket ids (SB-NN) in the product documents"
else
  echo "error: replace SB-NN with a plain description of the behaviour, or with the PR number" >&2
  status=1
fi
exit "$status"
