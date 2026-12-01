#!/usr/bin/env bash
# Runs one harness command inside the loadgen pod and waits for it, without holding a
# `kubectl exec` session open for hours (a dropped connection would not stop the command,
# and the step would not know how it ended). Prints the log as it grows.
#
#   deploy/eks/in-pod.sh <name> <command...>     e.g. in-pod.sh sweep bench/k8s-bench.sh sweep "1 2 4 8"
#
# The command's output and exit code land in /data/results/<name>.log and .exit. If the pod
# restarts while the command runs (the command is then gone), the step fails instead of
# waiting forever.
set -uo pipefail
NAME=${1:?name}; shift
POD=${LOADGEN_POD:-loadgen-0}
KX=(kubectl -n "${TOOLS_NS:-exsim-tools}" exec "$POD" --)
R=/data/results
CMD=$(printf '%q ' "$@")

started() { "${KX[@]}" cut -d' ' -f22 /proc/1/stat 2>/dev/null; } # PID 1's start time: changes if the container restarts
BOOT=$(started)
"${KX[@]}" sh -c "mkdir -p $R; rm -f $R/$NAME.exit $R/$NAME.pid; \
  nohup sh -c '$CMD > $R/$NAME.log 2>&1; echo \$? > $R/$NAME.exit' > /dev/null 2>&1 & echo \$! > $R/$NAME.pid" \
  || { echo "$NAME: could not start the command in $POD"; exit 1; }

shown=0
show_new() {
  local lines
  lines=$("${KX[@]}" sh -c "wc -l < $R/$NAME.log" 2>/dev/null) || return 0
  if [ "$lines" -gt "$shown" ]; then
    "${KX[@]}" sh -c "sed -n '$((shown + 1)),${lines}p' $R/$NAME.log" 2>/dev/null && shown=$lines
  fi
}
while true; do
  sleep 30
  show_new
  if code=$("${KX[@]}" cat "$R/$NAME.exit" 2>/dev/null); then break; fi
  now=$(started)
  if [ -n "$now" ] && [ "$now" != "$BOOT" ]; then
    echo "$NAME: the loadgen pod restarted while it ran (out of memory?); the command is gone"
    kubectl -n "${TOOLS_NS:-exsim-tools}" get pod "$POD" -o jsonpath='{.status.containerStatuses[0].lastState}'; echo
    exit 1
  fi
  if [ -n "$now" ] && ! "${KX[@]}" sh -c "[ ! -s $R/$NAME.pid ] || kill -0 \$(cat $R/$NAME.pid)" 2>/dev/null \
    && ! "${KX[@]}" test -f "$R/$NAME.exit" 2>/dev/null; then
    echo "$NAME: the command died without an exit code"; exit 1
  fi
done
show_new
echo "$NAME exited with $code"
exit "$code"
