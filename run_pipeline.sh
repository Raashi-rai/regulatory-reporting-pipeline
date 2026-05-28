#!/usr/bin/env bash
# Convenience wrapper: generate data (if missing) then run the full pipeline.
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -f data/raw/transactions_feed.jsonl ]; then
  echo "No source data found - generating ..."
  python3 src/ingestion/generate_source_data.py
fi

cd src
python3 -m pipeline "$@"
