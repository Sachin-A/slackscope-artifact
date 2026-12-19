#!/bin/bash
set -euo pipefail
H=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
OUT=${1:-$H/out}
URL=${ALIBABA_TRACE_URL:-http://alitrip.oss-cn-zhangjiakou.aliyuncs.com/TraceData/MSCallGraph}
FIRST=${FIRST:-140}; LAST=${LAST:-144}
mkdir -p "$OUT"
if [ -n "${LOCAL_TARBALLS:-}" ]; then
  SRC=$LOCAL_TARBALLS
else
  SRC=${DOWNLOAD_DIR:-$OUT/download}; mkdir -p "$SRC"
  for ((i = FIRST; i <= LAST; i++)); do
    f=MSCallGraph_$i.tar.gz
    if [ -f "$SRC/$f" ] && gzip -t "$SRC/$f" 2>/dev/null; then echo "have $f"; continue; fi
    echo "downloading $URL/$f"
    if command -v curl >/dev/null; then curl -fL --retry 5 -C - -o "$SRC/$f.part" "$URL/$f"
    else wget -c -t 5 -O "$SRC/$f.part" "$URL/$f"; fi
    mv "$SRC/$f.part" "$SRC/$f"
  done
fi
python3 "$H/build_subset.py" --manifest "$H/subset_manifest.json" --tarballs "$SRC" --out "$OUT"
[ -n "${LOCAL_TARBALLS:-}" ] || echo "tarballs kept in $SRC"
