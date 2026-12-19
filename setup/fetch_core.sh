#!/bin/bash
set -euo pipefail
export GIT_TERMINAL_PROMPT=0
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
URL=${SLACKSCOPE_SYSTEM_URL:-https://github.com/Sachin-A/slackscope.git}
SYS=${SLACKSCOPE_SYSTEM:-$R/slackscope}
case $SYS in /*) ;; *) SYS=$PWD/$SYS;; esac
if [ -d "$SYS/.git" ]; then
  if git -C "$SYS" symbolic-ref -q HEAD >/dev/null; then
    git -C "$SYS" pull -q --ff-only || { echo "fetch failed: $URL" >&2; exit 2; }
  fi
elif [ -e "$SYS" ] && [ -n "$(ls -A "$SYS" 2>/dev/null)" ]; then
  echo "fetch failed: $SYS" >&2; exit 2
else
  git clone -q "$URL" "$SYS" || { echo "fetch failed: $URL" >&2; exit 2; }
fi
[ -d "$SYS/src/core/node_agent" ] || { echo "fetch failed: $SYS/src/core/node_agent" >&2; exit 2; }
echo "$SYS $(git -C "$SYS" rev-parse --short HEAD)"
SLACKSCOPE_SYSTEM=$SYS "$R/harness/run_tests.sh"
