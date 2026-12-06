#!/usr/bin/env bash
# Publish finished UTC days to a Hugging Face dataset, one commit per day.
#
#   1. `purplefox pull` mirrors the server into $DATA/<table>/<YYYY-MM-DD>/<HH>.parquet (incremental; hours are by
#      round start for market tables, so a day is final once its last round has closed, ~00:00:15 next day).
#   2. Each finished table-day not yet in $DATA/published.txt is uploaded to data/<table>/<day>/ in the dataset repo.
#      published.txt holds `<table>/<day>` lines; a bare `<day>` line (older format) covers the original five tables,
#      so a table added later (fills) is still published for those days.
#   3. Once uploaded, the local table-day folders are deleted (the pull manifest remembers them, so they are not
#      refetched).
#
# Needs `purplefox` and `hf` (pip install huggingface_hub) on PATH.
# Env: HF_REPO (required), HF_TOKEN (required unless DRY_RUN=1), PURPLEFOX_HOST / PURPLEFOX_TOKEN (for pull),
#      DATA (default ./hf-data), TABLES (default markets,book_snapshots,book_changes,trades,connections,fills),
#      DRY_RUN=1 to pull and list what would be uploaded without uploading or deleting anything,
#      CARD (default: dataset/README.md next to this script's repo, or /usr/share/purplefox/README.md) dataset card
#      (the 15m stack uses README-15m.md),
#      BATCH (default 6) hourly files per upload commit for book_* tables,
#      DAILY_AT=HH:MM (UTC) to keep running and publish once a day at that time (for a long-lived container).
set -euo pipefail

if [[ -n ${DAILY_AT:-} ]]; then
  while :; do
    now=$(date -u +%s)
    next=$(date -u -d "today $DAILY_AT" +%s)
    ((next > now)) || next=$(date -u -d "tomorrow $DAILY_AT" +%s)
    echo "next run $(date -u -d "@$next" +%FT%TZ)"
    sleep $((next - now))
    DAILY_AT= "$0" || echo "run failed (exit $?); retrying at the next run"
  done
fi

: "${HF_REPO:?set HF_REPO, e.g. estradax/polymarket-5m-updown}"
DATA=${DATA:-./hf-data}
TABLES=${TABLES:-markets,book_snapshots,book_changes,trades,connections,fills}
DRY_RUN=${DRY_RUN:-0}
[[ $DRY_RUN == 1 ]] || : "${HF_TOKEN:?set HF_TOKEN}"

mkdir -p "$DATA"
published="$DATA/published.txt"
touch "$published"

card=${CARD:-}
if [[ -z $card ]]; then
  for c in "$(dirname "$0")/../dataset/README.md" /usr/share/purplefox/README.md; do [[ -f $c ]] && card=$c && break; done
fi
if [[ -n $card && $DRY_RUN != 1 ]]; then
  hf upload "$HF_REPO" "$card" README.md --repo-type dataset --commit-message "docs: dataset card" >/dev/null
fi

purplefox pull --out "$DATA" --tables "$TABLES"

# A day is finished once its last round (23:55) has closed and been flushed: wait until 00:10 UTC next day.
cutoff=$(date -u -d '-10 min' +%F 2>/dev/null || date -u -v-10M +%F)

IFS=, read -ra tables <<<"$TABLES"
days=$(for t in "${tables[@]}"; do [[ -d $DATA/$t ]] && ls "$DATA/$t"; done | grep -E '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' | sort -u)

# Tables a bare `<day>` line in published.txt stands for (published before per-table tracking).
legacy=" markets book_snapshots book_changes trades connections "
done_already() { grep -qx "$1/$2" "$published" || { [[ $legacy == *" $1 "* ]] && grep -qx "$2" "$published"; }; }

for day in $days; do
  [[ $day < $cutoff ]] || continue
  todo=()
  for t in "${tables[@]}"; do
    [[ -d $DATA/$t/$day ]] || continue
    if done_already "$t" "$day"; then rm -rf "${DATA:?}/$t/$day"; else todo+=("$t"); fi
  done
  ((${#todo[@]})) || continue
  echo "$day: ${todo[*]}"
  [[ $DRY_RUN == 1 ]] && continue
  # Upload in batches of $BATCH hourly files per table: `hf upload` memory grows with the bytes in one call (a whole
  # day of book_changes, ~2 GB, OOMs a 256 MiB container). Re-uploading a batch that is already there is a no-op,
  # so a failed day is simply retried in full on the next run. Paths relative to $DATA match the repo's data/.
  for t in "${todo[@]}"; do
    hours=()
    while IFS= read -r f; do hours+=("$f"); done < <(cd "$DATA" && ls "$t/$day"/*.parquet)
    n=${#hours[@]}
    b=$n
    [[ $t == book_* ]] && b=${BATCH:-6} # the small tables go up in one commit
    for ((i = 0; i < n; i += b)); do
      inc=()
      for f in "${hours[@]:i:b}"; do inc+=(--include "$f"); done
      hf upload "$HF_REPO" "$DATA" data --repo-type dataset "${inc[@]}" \
        --commit-message "data: $day $t ($((i / b + 1))/$(((n + b - 1) / b)))" >/dev/null
    done
    echo "  $t: $n files"
    echo "$t/$day" >>"$published"
    rm -rf "${DATA:?}/$t/$day"
  done
done
