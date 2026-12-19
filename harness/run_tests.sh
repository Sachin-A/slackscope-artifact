#!/bin/bash
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd); cd "$R"; fail=0; HAVE_SYSTEM=1
SYS=${SLACKSCOPE_SYSTEM:-$R/slackscope}
if [ -d "$SYS/exps" ]; then export SLACKSCOPE_SYSTEM=$(cd "$SYS" && pwd) PYTHONPATH="$R:$(cd "$SYS" && pwd)${PYTHONPATH:+:$PYTHONPATH}"
else HAVE_SYSTEM=0; export SLACKSCOPE_SYSTEM=$SYS; echo "fetch failed: $SYS/exps" >&2; fi
for f in $(git ls-files 2>/dev/null | grep "/test_[^/]*\.py$" || find . -path ./slackscope -prune -o -name "test_*.py" -print | sed 's#^\./##'); do
  if [ $HAVE_SYSTEM = 1 ] && python3 -c "import pytest" 2>/dev/null; then r=$(python3 -m pytest -q -p no:cacheprovider "$f" 2>&1) || fail=1; r=$(tail -1 <<< "$r")
  else r=$(python3 -B harness/run_pytests.py . "$f" 2>&1 | tail -1); case "$r" in *"failed 0"*) ;; *) fail=1;; esac; fi
  echo "$f: $r"
done
exit $fail
